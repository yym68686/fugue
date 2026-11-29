BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL statement_timeout = '8s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL search_path = pg_catalog;

DO $admission$
BEGIN
    IF fugue_app_db_import_worker.owner_v1() <> 'worker' OR NOT EXISTS (
        SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner
        WHERE n.nspname = 'fugue_app_db_import_fence' AND r.rolsuper AND r.rolname = current_user
    ) THEN
        RAISE EXCEPTION 'database import drain requires the transferred execution boundary';
    END IF;
END
$admission$;

CREATE TABLE IF NOT EXISTS fugue_app_db_import_fence.rollout_drain_v1 (
    singleton boolean PRIMARY KEY CHECK (singleton),
    release_id text NOT NULL CHECK (release_id ~ '^[1-9][0-9]{0,19}:[1-9][0-9]{0,5}$'),
    expires_at timestamptz NOT NULL
);
REVOKE ALL ON fugue_app_db_import_fence.rollout_drain_v1 FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_app_db_import_fence.guard_rollout_drain_v1()
RETURNS trigger
LANGUAGE plpgsql VOLATILE SECURITY DEFINER SET search_path = pg_catalog
AS $drain$
BEGIN
    IF TG_WHEN <> 'BEFORE' OR TG_LEVEL <> 'ROW' OR TG_OP <> 'UPDATE'
       OR TG_RELID <> 'public.fugue_app_database_import_jobs'::regclass THEN
        RAISE EXCEPTION 'database import drain attached outside its queue';
    END IF;
    IF EXISTS (SELECT FROM fugue_app_db_import_fence.rollout_drain_v1 WHERE expires_at > clock_timestamp()) THEN
        -- Roll back the entire claim, including its attempt metadata.
        RAISE EXCEPTION 'database import claims paused for worker replacement' USING ERRCODE = '55P03';
    END IF;
    RETURN NEW;
END
$drain$;
REVOKE ALL ON FUNCTION fugue_app_db_import_fence.guard_rollout_drain_v1() FROM PUBLIC;

CREATE OR REPLACE TRIGGER fugue_app_db_import_rollout_drain_v1
BEFORE UPDATE OF status ON public.fugue_app_database_import_jobs
FOR EACH ROW WHEN (OLD.status = 'pending' AND NEW.status = 'running')
EXECUTE FUNCTION fugue_app_db_import_fence.guard_rollout_drain_v1();
ALTER TABLE public.fugue_app_database_import_jobs ENABLE ALWAYS TRIGGER fugue_app_db_import_rollout_drain_v1;
COMMIT;
