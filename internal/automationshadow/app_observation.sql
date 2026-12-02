-- A trusted application reader publishes normalized summaries. The worker
-- receives only read_app_v1, never table access or the projection writer role.
CREATE SCHEMA IF NOT EXISTS fugue_automation_shadow;
REVOKE ALL ON SCHEMA fugue_automation_shadow FROM PUBLIC;

CREATE TABLE IF NOT EXISTS fugue_automation_shadow.app_observations_v1 (
    app_id text PRIMARY KEY REFERENCES public.fugue_apps(id) ON DELETE CASCADE,
    tenant_id text NOT NULL,
    project_id text NOT NULL,
    eligible boolean NOT NULL,
    revision text NOT NULL,
    readiness text NOT NULL CHECK (length(readiness) BETWEEN 1 AND 100),
    observed_at timestamptz,
    CHECK ((eligible AND revision ~ '^sha256:[0-9a-f]{64}$' AND observed_at IS NOT NULL)
           OR (NOT eligible AND revision = '' AND observed_at IS NULL))
);
REVOKE ALL ON TABLE fugue_automation_shadow.app_observations_v1 FROM PUBLIC;

CREATE TABLE IF NOT EXISTS fugue_automation_shadow.app_observation_scan_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    after_app_id text NOT NULL DEFAULT ''
);
REVOKE ALL ON TABLE fugue_automation_shadow.app_observation_scan_v1 FROM PUBLIC;
INSERT INTO fugue_automation_shadow.app_observation_scan_v1 (singleton)
VALUES (true) ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.invalidate_app_observation_v1()
RETURNS trigger
LANGUAGE plpgsql SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
BEGIN
    DELETE FROM fugue_automation_shadow.app_observations_v1 WHERE app_id = OLD.id;
    RETURN NEW;
END
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.invalidate_app_observation_v1() FROM PUBLIC;

CREATE OR REPLACE TRIGGER automation_shadow_app_observation_v1
AFTER UPDATE OF tenant_id, project_id, name, spec_json, status_json, updated_at ON public.fugue_apps
FOR EACH ROW
WHEN ((OLD.tenant_id, OLD.project_id, OLD.name, OLD.spec_json, OLD.status_json, OLD.updated_at)
    IS DISTINCT FROM (NEW.tenant_id, NEW.project_id, NEW.name, NEW.spec_json, NEW.status_json, NEW.updated_at))
EXECUTE FUNCTION fugue_automation_shadow.invalidate_app_observation_v1();

CREATE OR REPLACE FUNCTION fugue_automation_shadow.read_app_v1(requested_app text)
RETURNS TABLE (tenant_id text, project_id text, eligible boolean, revision text, readiness text, observed_at timestamptz)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT o.tenant_id, o.project_id, o.eligible, o.revision, o.readiness, o.observed_at
    FROM fugue_automation_shadow.app_observations_v1 AS o
    WHERE o.app_id = requested_app
      AND EXISTS (
        SELECT FROM public.fugue_automation_policies AS p
        WHERE p.scope_type = 'app' AND p.scope_id = o.app_id
          AND p.tenant_id = o.tenant_id AND p.project_id = o.project_id
          AND p.owner_type = 'user' AND NOT p.managed AND p.mode = 'shadow'
      )
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.read_app_v1(text) FROM PUBLIC;
