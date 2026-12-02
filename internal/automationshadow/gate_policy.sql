CREATE SCHEMA IF NOT EXISTS fugue_automation_shadow;
REVOKE ALL ON SCHEMA fugue_automation_shadow FROM PUBLIC;

CREATE TABLE IF NOT EXISTS fugue_automation_shadow.gate_policy_v1 (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    source jsonb NOT NULL,
    policy jsonb NOT NULL CHECK (policy->>'id' IS NOT DISTINCT FROM 'automation.app-restart'),
    valid_until timestamptz NOT NULL
);
REVOKE ALL ON TABLE fugue_automation_shadow.gate_policy_v1 FROM PUBLIC;

-- The source is compared inside PostgreSQL and never returned to the worker.
CREATE OR REPLACE FUNCTION fugue_automation_shadow.gate_policy_source_v1()
RETURNS jsonb
LANGUAGE sql STABLE
SET search_path = pg_catalog, pg_temp
SET timezone = 'UTC'
AS $body$
    SELECT COALESCE((
        SELECT jsonb_build_array(to_jsonb(l), to_jsonb(a) - 'content_json',
            sha256(convert_to(COALESCE(a.content_json, body.content_json)::text, 'UTF8')))
        FROM public.fugue_platform_lkg_snapshots AS l
        JOIN public.fugue_platform_artifacts AS a ON a.id = l.artifact_id
        LEFT JOIN public.fugue_platform_artifact_contents AS body
            ON body.content_hash = a.content_ref_hash AND body.content_kind = 'platform-artifact-v1'
        WHERE l.artifact_kind = 'gate_policy_registry' AND l.scope_key = 'global'
    ), 'null'::jsonb)
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.gate_policy_source_v1() FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.read_gate_policy_v1()
RETURNS jsonb
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT policy FROM fugue_automation_shadow.gate_policy_v1
    WHERE valid_until > statement_timestamp()
      AND source = fugue_automation_shadow.gate_policy_source_v1()
$body$;
REVOKE ALL ON FUNCTION fugue_automation_shadow.read_gate_policy_v1() FROM PUBLIC;
