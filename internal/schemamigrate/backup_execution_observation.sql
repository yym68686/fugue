-- Install in a transaction as the schema and metadata administrator.
-- The projection leaves ownership, claims and Worker grants as they are.
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';

DO $ownership$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n
        JOIN pg_class m ON m.oid = 'public.fugue_meta'::regclass AND m.relowner = n.nspowner
        JOIN pg_roles r ON r.oid = n.nspowner AND r.rolsuper AND r.rolname = session_user
        WHERE n.nspname = 'fugue_backup_execution' AND r.rolname = current_user
    ) THEN
        RAISE EXCEPTION 'backup execution observation requires the metadata and schema administrator';
    END IF;
END
$ownership$;

CREATE OR REPLACE VIEW fugue_backup_execution.worker_observation_v1
WITH (security_barrier = true) AS
SELECT CASE WHEN o.key IS NULL THEN 'api' ELSE o.value END AS owner, o.updated_at AS owner_at,
       s.value AS scan_pod_uid, s.updated_at AS scan_at,
       statement_timestamp() AS observed_at,
       EXISTS (
           SELECT FROM pg_roles w
           WHERE w.rolname = 'fugue_backup_execution_worker' AND w.rolcanlogin
             AND has_schema_privilege(w.oid, 'fugue_backup_execution', 'USAGE')
             AND has_function_privilege(w.oid, 'fugue_backup_execution.record_scan_v1(text)', 'EXECUTE')
       ) AS worker_scan_capable
FROM (SELECT 1) seed
LEFT JOIN public.fugue_meta o ON o.key = 'backup-execution/owner/v1'
LEFT JOIN public.fugue_meta s ON s.key = 'backup-execution/scan/v1';

REVOKE ALL ON fugue_backup_execution.worker_observation_v1 FROM PUBLIC;
