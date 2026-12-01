-- Expose counts and ownership, without access to request or result payloads.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

DO $ownership$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n
        JOIN pg_class m ON m.oid = 'public.fugue_meta'::regclass AND m.relowner = n.nspowner
        JOIN pg_class j ON j.oid = 'public.fugue_storage_maintenance_jobs'::regclass AND j.relowner = n.nspowner
        JOIN pg_roles r ON r.oid = n.nspowner AND r.rolsuper
        WHERE n.nspname = 'fugue_backup_execution' AND r.rolname = current_user
    ) THEN
        RAISE EXCEPTION 'backup maintenance observation requires the queue, metadata and schema administrator';
    END IF;
END
$ownership$;

CREATE OR REPLACE VIEW fugue_backup_execution.maintenance_observation_v1
WITH (security_barrier = true) AS
SELECT COALESCE(owner.value,'api') AS owner, owner.updated_at AS owner_at,
       COALESCE(executor.value,'api') AS execution_owner,
       statement_timestamp() AS observed_at,
       queue.queued, queue.running, queue.retrying,
       EXISTS (
           SELECT FROM pg_roles w
           WHERE w.rolname = 'fugue_backup_execution_worker' AND w.rolcanlogin
             AND has_schema_privilege(w.oid,'fugue_backup_execution','USAGE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_owner_v1()'),'EXECUTE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_queue_v1()'),'EXECUTE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_schedule_v1(text,text)'),'EXECUTE')
             AND has_function_privilege(w.oid,to_regprocedure('fugue_backup_execution.maintenance_save_v1(text,timestamptz,text,integer,timestamptz,text,jsonb)'),'EXECUTE')
       ) AS worker_queue_capable
FROM (
    SELECT count(*) FILTER (WHERE status='queued') AS queued,
           count(*) FILTER (WHERE status='running') AS running,
           count(*) FILTER (WHERE status='retrying') AS retrying
    FROM public.fugue_storage_maintenance_jobs
    WHERE kind IN ('retention','longhorn-reconcile','backup-cleanup')
      AND status IN ('queued','running','retrying')
) queue
LEFT JOIN public.fugue_meta owner ON owner.key='backup-maintenance-writer/v1'
LEFT JOIN public.fugue_meta executor ON executor.key='backup-execution/owner/v1';

REVOKE ALL ON fugue_backup_execution.maintenance_observation_v1 FROM PUBLIC;
COMMIT;
