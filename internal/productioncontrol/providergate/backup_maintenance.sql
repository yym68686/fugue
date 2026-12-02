-- Stage private freeze objects. The signed execution attaches the shared
-- metadata guards, freezes ownership and writes the receipt in one transaction.
DO $owner$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n
        JOIN pg_roles r ON r.oid=n.nspowner AND r.rolsuper AND r.rolname=session_user AND r.rolname=current_user
        JOIN pg_class m ON m.oid='public.fugue_meta'::regclass AND m.relowner=r.oid
        -- Guard the protected metadata, not the shared queue's ownership.
        JOIN pg_class q ON q.oid='public.fugue_storage_maintenance_jobs'::regclass
            AND q.relkind IN ('r','p') AND NOT q.relrowsecurity
        WHERE n.nspname='fugue_backup_execution'
    ) THEN
        RAISE EXCEPTION 'backup maintenance freeze needs the metadata and schema administrator and a plain queue table';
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
    SELECT f.frozen_at INTO frozen FROM fugue_backup_execution.native_maintenance_freeze_v1 f
    WHERE (f.cluster_id,f.system_id,f.database_name,f.queue_owner,f.shadow_digest)
          =(cluster,system_identifier,database_id,expected_owner,shadow)
      AND f.owner_at IS NOT DISTINCT FROM expected_owner_at;
    IF frozen IS NULL AND EXISTS (SELECT FROM fugue_backup_execution.native_maintenance_freeze_v1) THEN
        RAISE EXCEPTION 'backup maintenance is frozen at a different predecessor' USING ERRCODE='40001';
    END IF;
    IF frozen IS NULL THEN
        -- Drain incompatible transactions before checking the markers. The
        -- same lock closes the gap between that check and attaching the fence.
        -- Never wait for it underneath the ownership advisory locks.
        BEGIN
            LOCK TABLE ONLY public.fugue_meta IN ACCESS EXCLUSIVE MODE NOWAIT;
        EXCEPTION WHEN lock_not_available THEN
            RAISE EXCEPTION 'backup maintenance metadata is busy' USING ERRCODE='40001';
        END;
    END IF;
    IF expected_owner IS NULL OR expected_owner NOT IN ('api','worker')
       OR fugue_backup_execution.maintenance_owner_v1() IS DISTINCT FROM expected_owner
       OR fugue_backup_execution.owner_v1() IS DISTINCT FROM 'worker'
       OR COALESCE((SELECT value FROM public.fugue_meta WHERE key='storage-maintenance-writer/v1'),'api')<>'api'
       OR (SELECT updated_at FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1') IS DISTINCT FROM expected_owner_at THEN
        RAISE EXCEPTION 'backup maintenance owners differ from the reviewed predecessor' USING ERRCODE='40001';
    END IF;
    IF frozen IS NOT NULL THEN
        RETURN frozen;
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
    IF EXISTS (SELECT FROM pg_trigger WHERE tgrelid='public.fugue_meta'::regclass
        AND tgname IN ('native_maintenance_handoff_rows','native_maintenance_handoff_truncate')) THEN
        RAISE EXCEPTION 'backup maintenance metadata already has an unrecorded fence' USING ERRCODE='40001';
    END IF;
    CREATE TRIGGER native_maintenance_handoff_rows
        BEFORE INSERT OR UPDATE OR DELETE ON public.fugue_meta
        FOR EACH ROW EXECUTE FUNCTION fugue_backup_execution.guard_maintenance_handoff_v1();
    CREATE TRIGGER native_maintenance_handoff_truncate
        BEFORE TRUNCATE ON public.fugue_meta
        FOR EACH STATEMENT EXECUTE FUNCTION fugue_backup_execution.guard_maintenance_handoff_v1();
    ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER native_maintenance_handoff_rows;
    ALTER TABLE public.fugue_meta ENABLE ALWAYS TRIGGER native_maintenance_handoff_truncate;
    INSERT INTO fugue_backup_execution.native_maintenance_freeze_v1(cluster_id,system_id,database_name,queue_owner,owner_at,shadow_digest)
      VALUES (cluster,system_identifier,database_id,expected_owner,expected_owner_at,shadow)
      RETURNING frozen_at INTO frozen;
    RETURN frozen;
END
$body$;
REVOKE ALL ON FUNCTION fugue_backup_execution.freeze_maintenance_handoff_v1(text,text,name,text,timestamptz,text) FROM PUBLIC;

CREATE TABLE IF NOT EXISTS fugue_backup_execution.native_maintenance_freeze_receipt_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton)
        REFERENCES fugue_backup_execution.native_maintenance_freeze_v1(singleton),
    intent_digest text NOT NULL CHECK (intent_digest ~ '^sha256:[a-f0-9]{64}$'),
    approval_digest text NOT NULL CHECK (approval_digest ~ '^sha256:[a-f0-9]{64}$'),
    actor text NOT NULL CHECK (actor ~ '^[a-z0-9][a-z0-9_-]{0,95}$'),
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON fugue_backup_execution.native_maintenance_freeze_receipt_v1 FROM PUBLIC;
CREATE OR REPLACE TRIGGER native_maintenance_freeze_receipt_append_only
    BEFORE UPDATE OR DELETE OR TRUNCATE ON fugue_backup_execution.native_maintenance_freeze_receipt_v1
    FOR EACH STATEMENT EXECUTE FUNCTION fugue_backup_execution.reject_maintenance_freeze_rewrite_v1();
ALTER TABLE fugue_backup_execution.native_maintenance_freeze_receipt_v1 ENABLE ALWAYS TRIGGER native_maintenance_freeze_receipt_append_only;

-- Only the dedicated dispatcher that verifies Ed25519 may execute this
-- function. Its role needs journal SELECT and must have no approval INSERT.
CREATE OR REPLACE FUNCTION fugue_backup_execution.apply_approved_maintenance_freeze_v1(
    reviewed_intent text, reviewed_approval text, dispatcher text
) RETURNS boolean LANGUAGE plpgsql SECURITY DEFINER SET search_path=pg_catalog,pg_temp AS $body$
DECLARE
    cluster text;
    plan jsonb;
    approval jsonb;
    existing fugue_backup_execution.native_maintenance_freeze_receipt_v1%ROWTYPE;
    worker_since timestamptz;
BEGIN
    IF EXISTS (
        SELECT FROM pg_roles r
        WHERE pg_has_role(session_user,r.oid,'MEMBER') AND (
            r.rolsuper OR r.rolcreaterole OR r.rolreplication OR r.rolbypassrls
            OR has_schema_privilege(r.oid,'fugue_control','CREATE')
            OR has_schema_privilege(r.oid,'fugue_backup_execution','CREATE')
            OR EXISTS (
                SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                WHERE (n.nspname='fugue_control' AND c.relname IN ('intents','approvals','audit')
                    OR n.nspname='fugue_backup_execution' AND c.relname IN
                        ('native_maintenance_freeze_v1','native_maintenance_freeze_receipt_v1')
                    OR n.nspname='public' AND c.relname IN ('fugue_meta','fugue_storage_maintenance_jobs'))
                  AND (pg_has_role(r.oid,c.relowner,'MEMBER') OR has_any_column_privilege(r.oid,c.oid,'INSERT,UPDATE')
                       OR has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER'))
            )
        )
    ) THEN
        RAISE EXCEPTION 'backup maintenance dispatcher must be read only on the authorization journal' USING ERRCODE='42501';
    END IF;
    IF NOT pg_try_advisory_xact_lock(hashtextextended('backup-maintenance-writer/v1',0)) THEN
        RAISE EXCEPTION 'backup maintenance ownership lock is busy' USING ERRCODE='40001';
    END IF;
    SELECT * INTO existing FROM fugue_backup_execution.native_maintenance_freeze_receipt_v1;
    IF FOUND THEN
        IF (existing.intent_digest,existing.approval_digest) IS DISTINCT FROM (reviewed_intent,reviewed_approval)
           OR NOT EXISTS (SELECT FROM fugue_backup_execution.maintenance_freeze_observation_v1
                          WHERE intent_digest=reviewed_intent AND approval_digest=reviewed_approval) THEN
            RAISE EXCEPTION 'existing backup maintenance freeze differs from the reviewed decision' USING ERRCODE='40001';
        END IF;
        RETURN false;
    END IF;
    IF EXISTS (SELECT FROM fugue_backup_execution.native_maintenance_freeze_v1) THEN
        RAISE EXCEPTION 'existing backup maintenance freeze has no approved receipt' USING ERRCODE='40001';
    END IF;
    SELECT i.cluster_id,convert_from(i.payload,'UTF8')::jsonb,convert_from(a.envelope,'UTF8')::jsonb
        INTO cluster,plan,approval
        FROM fugue_control.intents i JOIN fugue_control.approvals a ON a.intent_digest=i.digest
        WHERE i.digest=reviewed_intent AND a.digest=reviewed_approval
          AND i.resource_id='maintenance/backup-maintenance-queue'
          AND convert_from(i.envelope,'UTF8')::jsonb->>'operation'='maintenance';
    IF NOT FOUND OR approval->>'intentDigest' IS DISTINCT FROM reviewed_intent
       OR dispatcher IS NULL OR dispatcher !~ '^[a-z0-9][a-z0-9_-]{0,95}$' THEN
        RAISE EXCEPTION 'backup maintenance has no matching journal approval' USING ERRCODE='42501';
    END IF;
    worker_since := (plan->>'workerSince')::timestamptz;
    PERFORM fugue_backup_execution.freeze_maintenance_handoff_v1(
        cluster,plan->>'systemId',(plan->>'database')::name,'worker',worker_since,plan->>'shadowDigest');
    IF NOT EXISTS (
        SELECT FROM fugue_backup_execution.maintenance_observation_v1 o
        WHERE o.owner='worker' AND o.execution_owner='worker' AND o.worker_queue_capable AND o.owner_at=worker_since
          AND (o.last_retention->>'createdAt')::timestamptz > worker_since
          AND (o.last_retention->>'finishedAt')::timestamptz BETWEEN
              (o.last_retention->>'createdAt')::timestamptz AND o.observed_at
    ) THEN
        RAISE EXCEPTION 'backup maintenance Worker no longer matches the verified queue' USING ERRCODE='40001';
    END IF;
    IF NOT COALESCE(clock_timestamp() >= to_timestamp((approval->>'issuedAtUnix')::bigint)
        AND clock_timestamp() < to_timestamp((approval->>'expiresAtUnix')::bigint),false) THEN
        RAISE EXCEPTION 'backup maintenance approval is outside its validity window' USING ERRCODE='42501';
    END IF;
    INSERT INTO fugue_backup_execution.native_maintenance_freeze_receipt_v1(intent_digest,approval_digest,actor)
        VALUES (reviewed_intent,reviewed_approval,dispatcher);
    INSERT INTO fugue_control.audit(kind,subject_digest,intent_digest,actor)
        VALUES ('maintenance.backup_frozen',reviewed_approval,reviewed_intent,dispatcher);
    IF NOT EXISTS (SELECT FROM fugue_backup_execution.maintenance_freeze_observation_v1
                   WHERE intent_digest=reviewed_intent AND approval_digest=reviewed_approval) THEN
        RAISE EXCEPTION 'backup maintenance freeze guards did not verify' USING ERRCODE='40001';
    END IF;
    RETURN true;
END
$body$;
REVOKE ALL ON FUNCTION fugue_backup_execution.apply_approved_maintenance_freeze_v1(text,text,text) FROM PUBLIC;

CREATE OR REPLACE VIEW fugue_backup_execution.maintenance_freeze_observation_v1
WITH (security_barrier=true) AS
SELECT f.cluster_id, f.system_id, f.database_name, f.queue_owner, f.owner_at,
       f.shadow_digest, f.frozen_at, statement_timestamp() AS observed_at, r.intent_digest, r.approval_digest
FROM fugue_backup_execution.native_maintenance_freeze_v1 f
LEFT JOIN fugue_backup_execution.native_maintenance_freeze_receipt_v1 r USING (singleton)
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
       'fugue_backup_execution.reject_maintenance_freeze_rewrite_v1()'::regprocedure, 58),
      ('fugue_backup_execution.native_maintenance_freeze_receipt_v1'::regclass,
       'native_maintenance_freeze_receipt_append_only',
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
