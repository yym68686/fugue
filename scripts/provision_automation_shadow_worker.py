"""Install scoped Automation Shadow database capabilities in standby."""

import argparse
import hashlib
import json
from pathlib import Path
import re

from scripts.provision_observation_worker_database import (
    Provision, ProvisionError, SCHEMA as BASE_SCHEMA, UID, parse_config,
)


SCHEMA = "fugue.automation-shadow-worker-database/v1"
ROLE = "fugue_automation_shadow_worker"
SECRET = "fugue-automation-shadow-worker-database"
SQL_SCHEMA = "fugue_automation_shadow"
SQL_ROOT = Path(__file__).resolve().parents[1] / "internal/automationshadow"
INSTALLERS = ("cursor.sql", "policies.sql", "app_observation.sql", "gate_policy.sql",
              "intents.sql", "dispatch.sql", "progress.sql")
CAPABILITIES = (
    "read_owner_v1()", "read_cursor_v1()", "compare_and_swap_cursor_v1(text,text)",
    "list_policies_v1()", "read_app_v1(text)", "read_gate_policy_v1()",
    "append_audited_intent_v1(jsonb,text)", "read_dispatch_input_v1(text)",
    "append_held_dispatch_v1(jsonb,text)", "read_progress_v1()", "record_pass_v1(boolean)",
)


def validate_config(value):
    if (not isinstance(value, dict) or value.get("schema") != SCHEMA
            or value.get("role") != ROLE or value.get("secret") != SECRET):
        raise ProvisionError("invalid automation shadow database declaration")
    parse_config({**value, "schema": BASE_SCHEMA, "role": "fugue_observation_validation"})
    return value


class ShadowProvision(Provision):
    validate_config = staticmethod(validate_config)
    binding_annotation = "fugue.pro/automation-shadow-database-binding"
    success_message = "automation shadow scoped database capability installed in standby"

    def role_sql(self, uid, verifier):
        if not re.fullmatch(UID, uid) or not re.fullmatch(
            r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier
        ):
            raise ProvisionError("invalid automation shadow login binding")
        body = "\n".join((SQL_ROOT / file).read_text() for file in INSTALLERS)
        marker = f"{SCHEMA}:{uid}:{hashlib.sha256(body.encode()).hexdigest()}"
        grants = ",\n    ".join(SQL_SCHEMA + "." + signature for signature in CAPABILITIES)
        required = ", ".join("'" + signature + "'" for signature in CAPABILITIES)
        return rf"""BEGIN;
SET LOCAL statement_timeout = '10s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
SET LOCAL search_path = pg_catalog;
{self.identity_sql()}
SELECT pg_advisory_xact_lock(hashtextextended('{SCHEMA}', 0));
SELECT to_regnamespace('{SQL_SCHEMA}') IS NULL AS needs_install \gset
\if :needs_install
DO $absent$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') THEN
        RAISE EXCEPTION 'refusing to adopt an existing automation shadow role';
    END IF;
END
$absent$;
CREATE ROLE {ROLE} LOGIN NOINHERIT CONNECTION LIMIT 8 PASSWORD '{verifier}';
COMMENT ON ROLE {ROLE} IS '{marker}';
{body}
GRANT USAGE ON SCHEMA {SQL_SCHEMA} TO {ROLE};
GRANT EXECUTE ON FUNCTION {grants} TO {ROLE};
-- Projection maintenance uses the existing trusted control-plane database role.
DO $writer$
DECLARE app_owner name;
BEGIN
    SELECT pg_get_userbyid(relowner) INTO STRICT app_owner FROM pg_class WHERE oid = 'public.fugue_apps'::regclass;
    EXECUTE format('GRANT USAGE ON SCHEMA {SQL_SCHEMA} TO %I', app_owner);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE ON {SQL_SCHEMA}.app_observations_v1, {SQL_SCHEMA}.gate_policy_v1 TO %I', app_owner);
    EXECUTE format('GRANT SELECT, UPDATE ON {SQL_SCHEMA}.app_observation_scan_v1 TO %I', app_owner);
    EXECUTE format('GRANT EXECUTE ON FUNCTION {SQL_SCHEMA}.gate_policy_source_v1() TO %I', app_owner);
END
$writer$;
COMMENT ON SCHEMA {SQL_SCHEMA} IS '{marker}';
\endif
DO $standby$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid = n.nspowner
        WHERE n.nspname = '{SQL_SCHEMA}' AND r.rolsuper AND obj_description(n.oid, 'pg_namespace') = '{marker}')
    OR NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname = '{ROLE}' AND r.rolcanlogin
        AND shobj_description(r.oid, 'pg_authid') = '{marker}'
        AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
        AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid, m.member)))
    OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('public','{SQL_SCHEMA}') AND c.relkind IN ('r','p','v','m','f') AND
            (has_any_column_privilege('{ROLE}', c.oid, 'SELECT,INSERT,UPDATE,REFERENCES')
             OR has_table_privilege('{ROLE}', c.oid, 'DELETE,TRUNCATE,TRIGGER')))
    OR has_schema_privilege('{ROLE}', 'public', 'CREATE')
    OR has_schema_privilege('{ROLE}', '{SQL_SCHEMA}', 'CREATE')
    OR EXISTS (SELECT FROM unnest(ARRAY[{required}]) AS capability(signature) WHERE NOT COALESCE(
        has_function_privilege('{ROLE}', to_regprocedure('{SQL_SCHEMA}.' || capability.signature), 'EXECUTE'), false))
    OR {SQL_SCHEMA}.read_owner_v1() <> 'api' THEN
        RAISE EXCEPTION 'automation shadow standby identity, privileges or owner differ';
    END IF;
END
$standby$;
COMMIT;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--apply", action="store_true", required=True)
    args = parser.parse_args()
    try:
        ShadowProvision(json.loads(args.declaration.read_text())).run()
    except ProvisionError as err:
        parser.exit(1, f"automation shadow provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "automation shadow provisioning failed on malformed or unavailable input\n")


if __name__ == "__main__":
    main()
