-- Expose the ordered evaluator inventory without granting table access.
-- Disabled policies retain their position and count but expose no rules.
CREATE SCHEMA IF NOT EXISTS fugue_automation_shadow;
REVOKE ALL ON SCHEMA fugue_automation_shadow FROM PUBLIC;

CREATE OR REPLACE FUNCTION fugue_automation_shadow.list_policies_v1()
RETURNS TABLE (
    id text, tenant_id text, project_id text, kind text, owner_type text,
    scope_type text, scope_id text, mode text, managed boolean, generation bigint,
    rules_json jsonb
)
LANGUAGE sql STABLE SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $body$
    SELECT p.id, p.tenant_id, p.project_id, p.kind, p.owner_type,
           p.scope_type, p.scope_id, p.mode, p.managed, p.generation,
           CASE WHEN p.mode = 'shadow' THEN p.rules_json ELSE '[]'::jsonb END
    FROM public.fugue_automation_policies AS p
    WHERE p.owner_type = 'user' AND NOT p.managed
    ORDER BY p.tenant_id, p.project_id NULLS FIRST, p.priority DESC, lower(p.name), p.id
$body$;

REVOKE ALL ON FUNCTION fugue_automation_shadow.list_policies_v1() FROM PUBLIC;
