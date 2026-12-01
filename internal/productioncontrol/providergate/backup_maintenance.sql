-- Freeze changes to ownership while the verified owner keeps processing its queue.
DO $owner$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n
        JOIN pg_roles r ON r.oid=n.nspowner AND r.rolsuper AND r.rolname=session_user AND r.rolname=current_user
        JOIN pg_class m ON m.oid='public.fugue_meta'::regclass AND m.relowner=r.oid
        JOIN pg_class q ON q.oid='public.fugue_storage_maintenance_jobs'::regclass AND q.relowner=r.oid
        WHERE n.nspname='fugue_backup_execution'
    ) THEN
        RAISE EXCEPTION 'backup maintenance freeze needs the queue, metadata and schema administrator';
    END IF;
END
$owner$;

CREATE TABLE IF NOT EXISTS fugue_backup_execution.native_maintenance_freeze_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    cluster_id text NOT NULL CHECK (cluster_id ~ '^[a-z0-9][a-z0-9_-]{0,95}$'),
    system_id text NOT NULL CHECK (system_id ~ '^[1-9][0-9]{0,19}$'),
    database_name name NOT NULL,
    queue_owner text NOT NULL CHECK (queue_owner IN ('api','worker')),
    owner_at timestamptz,
    shadow_digest text NOT NULL CHECK (shadow_digest ~ '^sha256:[a-f0-9]{64}$'),
    frozen_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
ALTER TABLE fugue_backup_execution.native_maintenance_freeze_v1
    ADD COLUMN IF NOT EXISTS queue_owner text NOT NULL DEFAULT 'api' CHECK (queue_owner IN ('api','worker'));
REVOKE ALL ON fugue_backup_execution.native_maintenance_freeze_v1 FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_backup_execution.reject_maintenance_freeze_rewrite_v1()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $body$
BEGIN
    RAISE EXCEPTION 'backup maintenance freeze history is append only' USING ERRCODE='55000';
END
$body$;
REVOKE ALL ON FUNCTION fugue_backup_execution.reject_maintenance_freeze_rewrite_v1() FROM PUBLIC;
CREATE OR REPLACE TRIGGER native_maintenance_freeze_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON fugue_backup_execution.native_maintenance_freeze_v1
    FOR EACH STATEMENT EXECUTE FUNCTION fugue_backup_execution.reject_maintenance_freeze_rewrite_v1();
ALTER TABLE fugue_backup_execution.native_maintenance_freeze_v1 ENABLE ALWAYS TRIGGER native_maintenance_freeze_append_only;

CREATE OR REPLACE FUNCTION fugue_backup_execution.guard_maintenance_handoff_v1()
RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $body$
DECLARE
    protected_keys constant text[] := ARRAY['backup-maintenance-writer/v1','backup-maintenance-handoff/job/v1'];
    guarded boolean;
BEGIN
    IF TG_OP='UPDATE' AND OLD IS NOT DISTINCT FROM NEW THEN
        RETURN NEW;
    END IF;
    CASE TG_OP
        WHEN 'INSERT' THEN guarded := NEW.key=ANY(protected_keys);
        WHEN 'DELETE' THEN guarded := OLD.key=ANY(protected_keys);
        WHEN 'UPDATE' THEN guarded := OLD.key=ANY(protected_keys) OR NEW.key=ANY(protected_keys);
        ELSE guarded := true;
    END CASE;
    IF guarded THEN
        -- The legacy transfer holds the same lock before touching either
        -- marker. A direct mutation cannot wait on the lock while holding a row.
        IF current_setting('transaction_isolation')<>'read committed'
           OR NOT pg_try_advisory_xact_lock(hashtextextended('backup-maintenance-writer/v1',0)) THEN
            RAISE EXCEPTION 'backup maintenance ownership boundary is busy or stale' USING ERRCODE='40001';
        END IF;
        IF EXISTS (SELECT FROM fugue_backup_execution.native_maintenance_freeze_v1) THEN
            RAISE EXCEPTION 'backup maintenance handoff is frozen' USING ERRCODE='42501';
        END IF;
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    IF TG_OP='TRUNCATE' THEN RETURN NULL; END IF;
    RETURN NEW;
END
$body$;
REVOKE ALL ON FUNCTION fugue_backup_execution.guard_maintenance_handoff_v1() FROM PUBLIC;
CREATE OR REPLACE TRIGGER native_maintenance_handoff_rows
    BEFORE INSERT OR UPDATE OR DELETE ON public.fugue_meta
    FOR EACH ROW EXECUTE FUNCTION fugue_backup_execution.guard_maintenance_handoff_v1();
CREATE OR REPLACE TRIGGER native_maintenance_handoff_truncate
    BEFORE TRUNCATE ON public.fugue_meta
    FOR EACH STATEMENT EXECUTE FUNCTION fugue_backup_execution.guard_maintenance_handoff_v1();
ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER native_maintenance_handoff_rows;
ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER native_maintenance_handoff_truncate;

DROP FUNCTION IF EXISTS fugue_backup_execution.freeze_maintenance_handoff_v1(text,text,name,timestamptz,text);
CREATE OR REPLACE FUNCTION fugue_backup_execution.freeze_maintenance_handoff_v1(
    cluster text, system_identifier text, database_id name, expected_owner text, expected_owner_at timestamptz, shadow text
) RETURNS timestamptz LANGUAGE plpgsql SET search_path=pg_catalog,pg_temp AS $body$
DECLARE
    frozen timestamptz;
BEGIN
    IF current_setting('transaction_isolation')<>'read committed' OR pg_is_in_recovery()
       OR current_database() IS DISTINCT FROM database_id
       OR (SELECT control.system_identifier::text FROM pg_control_system() control) IS DISTINCT FROM system_identifier THEN
        RAISE EXCEPTION 'backup maintenance freeze needs the pinned primary database' USING ERRCODE='40001';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('fugue-storage-maintenance-v1',0))
       OR NOT pg_try_advisory_xact_lock(hashtextextended('backup-maintenance-writer/v1',0))
       OR NOT pg_try_advisory_xact_lock_shared(hashtextextended('backup-execution/owner/v1',0)) THEN
        RAISE EXCEPTION 'backup maintenance ownership locks are busy' USING ERRCODE='40001';
    END IF;
    IF expected_owner IS NULL OR expected_owner NOT IN ('api','worker')
       OR fugue_backup_execution.maintenance_owner_v1() IS DISTINCT FROM expected_owner
       OR fugue_backup_execution.owner_v1() IS DISTINCT FROM 'worker'
       OR COALESCE((SELECT value FROM public.fugue_meta WHERE key='storage-maintenance-writer/v1'),'api')<>'api'
       OR (SELECT updated_at FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1') IS DISTINCT FROM expected_owner_at THEN
        RAISE EXCEPTION 'backup maintenance owners differ from the reviewed predecessor' USING ERRCODE='40001';
    END IF;
    SELECT f.frozen_at INTO frozen FROM fugue_backup_execution.native_maintenance_freeze_v1 f
    WHERE (f.cluster_id,f.system_id,f.database_name,f.queue_owner,f.shadow_digest)
          =(cluster,system_identifier,database_id,expected_owner,shadow)
      AND f.owner_at IS NOT DISTINCT FROM expected_owner_at;
    IF frozen IS NOT NULL THEN
        RETURN frozen;
    END IF;
    IF EXISTS (SELECT FROM fugue_backup_execution.native_maintenance_freeze_v1) THEN
        RAISE EXCEPTION 'backup maintenance is frozen at a different predecessor' USING ERRCODE='40001';
    END IF;
    IF expected_owner='api' AND EXISTS (SELECT FROM public.fugue_meta WHERE key='backup-maintenance-handoff/job/v1') THEN
        RAISE EXCEPTION 'API ownership conflicts with the handoff marker' USING ERRCODE='40001';
    END IF;
    IF expected_owner='worker' THEN
        -- The legacy transfer may already be complete. Only adopt the epoch
        -- backed by its real, read-only and successful retention preview.
        IF expected_owner_at IS NULL OR NOT EXISTS (
            SELECT FROM public.fugue_meta marker
            JOIN public.fugue_storage_maintenance_jobs job ON job.id=marker.value
            WHERE marker.key='backup-maintenance-handoff/job/v1' AND marker.updated_at=expected_owner_at
              AND job.kind='retention' AND job.scope_id='' AND job.status='succeeded' AND job.updated_at>=expected_owner_at
              AND job.body->>'id'=job.id AND job.body->>'kind'=job.kind AND job.body->>'status'=job.status
              AND job.body->'execute'='false'::jsonb AND job.body#>'{result,preview}'='true'::jsonb
              AND CASE WHEN jsonb_typeof(job.body->'attempts')='number'
                       THEN (job.body->>'attempts')::numeric>=1 ELSE false END
              AND CASE WHEN jsonb_typeof(job.body->'created_at')='string'
                       THEN (job.body->>'created_at')::timestamptz=expected_owner_at ELSE false END
        ) THEN
            RAISE EXCEPTION 'worker ownership needs its completed read-only handoff preview' USING ERRCODE='40001';
        END IF;
    END IF;
    INSERT INTO fugue_backup_execution.native_maintenance_freeze_v1(cluster_id,system_id,database_name,queue_owner,owner_at,shadow_digest)
      VALUES (cluster,system_identifier,database_id,expected_owner,expected_owner_at,shadow)
      RETURNING frozen_at INTO frozen;
    RETURN frozen;
END
$body$;
REVOKE ALL ON FUNCTION fugue_backup_execution.freeze_maintenance_handoff_v1(text,text,name,text,timestamptz,text) FROM PUBLIC;

CREATE OR REPLACE VIEW fugue_backup_execution.maintenance_freeze_observation_v1
WITH (security_barrier=true) AS
SELECT f.cluster_id, f.system_id, f.database_name, f.queue_owner, f.owner_at,
       f.shadow_digest, f.frozen_at, statement_timestamp() AS observed_at
FROM fugue_backup_execution.native_maintenance_freeze_v1 f
WHERE f.queue_owner=COALESCE((SELECT value FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1'),'api')
  AND (SELECT value FROM public.fugue_meta WHERE key='backup-execution/owner/v1')='worker'
  AND COALESCE((SELECT value FROM public.fugue_meta WHERE key='storage-maintenance-writer/v1'),'api')='api'
  AND f.owner_at IS NOT DISTINCT FROM
      (SELECT updated_at FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1')
  AND NOT EXISTS (
    SELECT FROM (VALUES
      ('public.fugue_meta'::regclass,
       'native_maintenance_handoff_rows',
       'fugue_backup_execution.guard_maintenance_handoff_v1()'::regprocedure, 31),
      ('public.fugue_meta'::regclass,
       'native_maintenance_handoff_truncate',
       'fugue_backup_execution.guard_maintenance_handoff_v1()'::regprocedure, 34),
      ('fugue_backup_execution.native_maintenance_freeze_v1'::regclass,
       'native_maintenance_freeze_append_only',
       'fugue_backup_execution.reject_maintenance_freeze_rewrite_v1()'::regprocedure, 58)
    ) expected(relation, trigger_name, handler, event_mask)
    WHERE NOT EXISTS (
      SELECT FROM pg_catalog.pg_trigger t
      WHERE t.tgrelid=expected.relation AND t.tgname=expected.trigger_name
        AND t.tgfoid=expected.handler AND t.tgtype=expected.event_mask AND t.tgenabled='A'
        AND t.tgqual IS NULL AND t.tgattr=''::int2vector
    )
  );
REVOKE ALL ON fugue_backup_execution.maintenance_freeze_observation_v1 FROM PUBLIC;
