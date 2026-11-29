-- Install after the ownership handoff and the queue drain trigger. This SQL
-- publishes a read-only view and leaves queue admission unchanged.
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL search_path = pg_catalog;

DO $owner$
BEGIN
    IF NOT EXISTS (
        SELECT FROM pg_namespace n
        JOIN pg_roles r ON r.oid=n.nspowner
        JOIN pg_class q ON q.oid='public.fugue_app_database_import_jobs'::regclass AND q.relowner=r.oid
        JOIN pg_class m ON m.oid='public.fugue_meta'::regclass AND m.relowner=r.oid
        JOIN pg_class g ON g.oid='fugue_app_db_import_fence.rollout_drain_v1'::regclass AND g.relowner=r.oid
        WHERE n.nspname='fugue_app_db_import_fence' AND r.rolsuper AND r.rolname=current_user
    ) THEN
        RAISE EXCEPTION 'import rollout observation requires the owner of the transferred execution boundary';
    END IF;
END
$owner$;

CREATE OR REPLACE VIEW fugue_app_db_import_fence.rollout_observation_v1
WITH (security_barrier = true) AS
SELECT m.value AS writer, EXTRACT(EPOCH FROM m.updated_at)::bigint AS transfer_unix,
       NOT pg_has_role(d.datdba, q.relowner, 'MEMBER')
           AND NOT has_any_column_privilege(d.datdba, q.oid, 'UPDATE')
           AND NOT has_table_privilege(d.datdba, q.oid, 'DELETE,TRUNCATE,TRIGGER')
           AND NOT has_table_privilege(d.datdba, metadata.oid, 'TRUNCATE,TRIGGER')
           AND has_table_privilege(d.datdba, q.oid, 'SELECT')
           AND has_table_privilege(d.datdba, q.oid, 'INSERT')
           AND 2 = (
               SELECT count(*) FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
               WHERE t.tgenabled='A' AND p.proowner=q.relowner AND NOT p.prosecdef
                 AND NOT t.tgisinternal AND t.tgqual IS NULL AND t.tgnargs=0 AND (
                    (t.tgrelid=q.oid AND t.tgname='fugue_app_db_import_writer_v1' AND t.tgtype=23
                       AND p.oid=to_regprocedure('fugue_app_db_import_fence.guard_job_writes_v1()'))
                    OR (t.tgrelid=metadata.oid AND t.tgname='fugue_app_db_import_meta_v1' AND t.tgtype=31
                       AND p.oid=to_regprocedure('fugue_app_db_import_fence.guard_metadata_v1()')))
           ) AS writer_fenced,
       EXISTS (
           SELECT FROM pg_trigger t JOIN pg_proc p ON p.oid=t.tgfoid
           WHERE t.tgrelid=q.oid AND t.tgname='fugue_app_db_import_rollout_drain_v1'
             AND t.tgtype=19 AND t.tgenabled='A' AND NOT t.tgisinternal AND t.tgnargs=0
             AND p.proowner=q.relowner AND p.prosecdef
             AND p.oid=to_regprocedure('fugue_app_db_import_fence.guard_rollout_drain_v1()')
             AND pg_get_triggerdef(t.oid) =
                 'CREATE TRIGGER fugue_app_db_import_rollout_drain_v1 BEFORE UPDATE OF status ON public.fugue_app_database_import_jobs FOR EACH ROW WHEN (((old.status = ''pending''::text) AND (new.status = ''running''::text))) EXECUTE FUNCTION fugue_app_db_import_fence.guard_rollout_drain_v1()'
       ) AS drain_fenced,
       drain.release_id,
       drain.expires_at,
       statement_timestamp() AS observed_at,
       EXISTS (SELECT FROM public.fugue_app_database_import_jobs WHERE status='running') AS has_running
FROM pg_database d
JOIN pg_class q ON q.oid='public.fugue_app_database_import_jobs'::regclass
JOIN pg_class metadata ON metadata.oid='public.fugue_meta'::regclass AND metadata.relowner=q.relowner
JOIN pg_class g ON g.oid='fugue_app_db_import_fence.rollout_drain_v1'::regclass AND g.relowner=q.relowner
JOIN pg_roles owner ON owner.oid=q.relowner AND owner.rolsuper
JOIN public.fugue_meta m ON m.key='app-database-import/v1/writer'
LEFT JOIN fugue_app_db_import_fence.rollout_drain_v1 drain ON drain.singleton
WHERE d.datname=current_database();

REVOKE ALL ON fugue_app_db_import_fence.rollout_observation_v1 FROM PUBLIC;
COMMIT;
