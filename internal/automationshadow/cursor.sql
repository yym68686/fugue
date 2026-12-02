-- Capability installation only. Transfer of ownership must use the
-- exclusive automation-shadow/owner/v1 lock and a separate declaration.
CREATE SCHEMA IF NOT EXISTS fugue_automation_shadow;
REVOKE ALL ON SCHEMA fugue_automation_shadow FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.read_owner_v1()
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT COALESCE((SELECT CASE value WHEN 'api' THEN 'api' WHEN 'worker' THEN 'worker' ELSE 'invalid' END
                     FROM public.fugue_meta WHERE key = 'automation-shadow/owner/v1'), 'api')
$body$;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.read_cursor_v1()
RETURNS text
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT value FROM public.fugue_meta
    WHERE key = 'observation/v1/c583e5e4140dfba72af50e621c2394220eaf51a04bb916a82d80c5d49e2e67c3'
$body$;

-- Internal helper: every worker mutation must use the elected session and
-- coordinate with the same ownership transfer lock as the compatible API.
CREATE OR REPLACE FUNCTION fugue_automation_shadow.worker_write_allowed_v1()
RETURNS boolean
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $body$
DECLARE
    owner_key CONSTANT text := 'automation-shadow/owner/v1';
    scheduler_lock CONSTANT bigint := hashtextextended('automation-shadow-control-loop', 0);
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed'
       OR NOT EXISTS (
           SELECT FROM pg_catalog.pg_locks AS l
           WHERE l.locktype = 'advisory' AND l.pid = pg_backend_pid() AND l.granted
             AND l.mode = 'ExclusiveLock' AND l.objsubid = 1
             AND l.classid::bigint = (scheduler_lock >> 32 & 4294967295)
             AND l.objid::bigint = (scheduler_lock & 4294967295)
       )
       OR NOT pg_try_advisory_xact_lock_shared(hashtextextended(owner_key, 0)) THEN
        RETURN false;
    END IF;
    RETURN (SELECT value FROM public.fugue_meta WHERE key = owner_key) IS NOT DISTINCT FROM 'worker';
END
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.worker_write_allowed_v1() FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.compare_and_swap_cursor_v1(expected text, replacement text)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
DECLARE
    cursor_key CONSTANT text := 'observation/v1/c583e5e4140dfba72af50e621c2394220eaf51a04bb916a82d80c5d49e2e67c3';
    current_value text;
BEGIN
    IF replacement IS NULL OR octet_length(replacement) > 16777216
       OR jsonb_typeof(replacement::jsonb) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION 'invalid automation shadow cursor' USING ERRCODE = '22023';
    END IF;
    -- Keep the same order as the API writer. READ COMMITTED makes the
    -- ownership read observe a transfer committed before we take its lock.
    IF NOT fugue_automation_shadow.worker_write_allowed_v1()
       OR NOT pg_try_advisory_xact_lock(hashtextextended(cursor_key, 0)) THEN
        RETURN false;
    END IF;
    SELECT value INTO current_value FROM public.fugue_meta WHERE key = cursor_key;
    IF current_value IS DISTINCT FROM expected THEN
        RETURN false;
    END IF;
    INSERT INTO public.fugue_meta(key, value) VALUES (cursor_key, replacement)
    ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, updated_at = now();
    RETURN true;
END
$body$;

REVOKE ALL ON FUNCTION fugue_automation_shadow.read_owner_v1(), fugue_automation_shadow.read_cursor_v1(),
    fugue_automation_shadow.compare_and_swap_cursor_v1(text, text) FROM PUBLIC;
