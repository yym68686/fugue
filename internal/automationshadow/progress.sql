-- Install after cursor.sql. Only the elected owner can publish pass outcomes.
CREATE TABLE IF NOT EXISTS fugue_automation_shadow.progress_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    completed bigint NOT NULL DEFAULT 0,
    failed bigint NOT NULL DEFAULT 0,
    last_successful_at timestamptz
);
REVOKE ALL ON TABLE fugue_automation_shadow.progress_v1 FROM PUBLIC;
INSERT INTO fugue_automation_shadow.progress_v1 (singleton) VALUES (true) ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.read_progress_v1()
RETURNS TABLE (completed bigint, failed bigint, last_successful_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT completed, failed, last_successful_at
    FROM fugue_automation_shadow.progress_v1
    WHERE singleton
$body$;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.record_pass_v1(succeeded boolean)
RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
BEGIN
    IF succeeded IS NULL OR NOT fugue_automation_shadow.worker_write_allowed_v1() THEN
        RETURN false;
    END IF;
    UPDATE fugue_automation_shadow.progress_v1
    SET completed = completed + 1, failed = failed + CASE WHEN succeeded THEN 0 ELSE 1 END,
        last_successful_at = CASE WHEN succeeded THEN clock_timestamp() ELSE last_successful_at END
    WHERE singleton;
    RETURN FOUND;
END
$body$;

REVOKE ALL ON FUNCTION fugue_automation_shadow.read_progress_v1(),
    fugue_automation_shadow.record_pass_v1(boolean) FROM PUBLIC;
