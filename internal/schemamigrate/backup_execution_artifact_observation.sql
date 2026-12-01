-- Optional read-only completion proof. Install separately from queue observation;
-- this file does not grant the observer access or change Worker ownership/grants.
BEGIN;
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

DO $ownership$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner
        WHERE n.nspname = 'fugue_backup_execution' AND r.rolsuper AND r.rolname = current_user
          AND 3 = (
              SELECT count(*) FROM pg_class c WHERE c.relowner = r.oid AND c.oid IN (
                  'public.fugue_meta'::regclass, 'public.fugue_backup_runs'::regclass,
                  'public.fugue_backup_artifacts'::regclass
              )
          )
    ) THEN
        RAISE EXCEPTION 'backup artifact observation requires the source table and schema administrator';
    END IF;
END
$ownership$;

CREATE OR REPLACE FUNCTION fugue_backup_execution.worker_postgres_artifact_v1(
    pod_name text, pod_uid text, container_started_at timestamptz
)
RETURNS TABLE(finished_at timestamptz, artifact_count integer, bytes_written bigint)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
SET row_security = off
AS $observation$
    SELECT r.finished_at, r.artifact_count, r.bytes_written
    FROM public.fugue_backup_runs r
    JOIN public.fugue_meta owner ON owner.key = 'backup-execution/owner/v1' AND owner.value = 'worker'
    JOIN public.fugue_meta scan ON scan.key = 'backup-execution/scan/v1' AND scan.value = pod_uid
    WHERE pod_name COLLATE "C" ~ '^[a-z0-9]([a-z0-9-]{0,251}[a-z0-9])?$'
      AND pod_uid COLLATE "C" ~ '^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$'
      AND scan.updated_at >= owner.updated_at AND scan.updated_at > container_started_at
      AND scan.updated_at BETWEEN statement_timestamp() - interval '2 minutes' AND statement_timestamp()
      AND r.status = 'succeeded' AND r.trigger IN ('scheduled', 'retry')
      AND r.target_type = 'app-database'
      AND coalesce(nullif(r.target_json->>'engine',''), 'logical-pgdump') = 'logical-pgdump'
      AND starts_with(r.lease_owner, 'fugue-backup-execution-worker/' || pod_name || '_')
      AND r.started_at >= owner.updated_at AND r.started_at > container_started_at
      AND r.finished_at >= r.started_at
      AND r.finished_at BETWEEN statement_timestamp() - interval '6 hours' AND statement_timestamp()
      AND r.artifact_count > 0 AND r.bytes_written > 0
      AND EXISTS (
          SELECT FROM public.fugue_backup_artifacts a
          WHERE a.run_id = r.id AND a.status = 'active' AND a.size_bytes > 0 AND a.kind = 'app-pg-dump'
            AND a.physical_deleted_at IS NULL
      )
    ORDER BY r.finished_at DESC, r.id DESC
    LIMIT 1;
$observation$;

REVOKE ALL ON FUNCTION fugue_backup_execution.worker_postgres_artifact_v1(text,text,timestamptz) FROM PUBLIC;
COMMIT;
