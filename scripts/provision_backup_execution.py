"""Install the standby backup executor's database functions and bound login."""

import argparse
import hashlib
import json
import re
from pathlib import Path

from scripts.provision_observation_worker_database import (
    Provision, ProvisionError, SCHEMA as BASE_SCHEMA, UID, parse_config,
)


SCHEMA = "fugue.backup-execution-worker-database/v1"
SQL_SCHEMA = "fugue_backup_execution"
ROLE = "fugue_backup_execution_worker"
SECRET = "fugue-backup-execution-worker-database"
INSTALLER = Path(__file__).resolve().parents[1] / "internal/schemamigrate/backup_execution_worker.sql"


def validate_config(value):
    if (not isinstance(value, dict) or value.get("schema") != SCHEMA
            or value.get("role") != ROLE or value.get("secret") != SECRET):
        raise ProvisionError("invalid backup execution database declaration")
    parse_config({**value, "schema": BASE_SCHEMA, "role": "fugue_observation_validation"})
    return value


class ExecutionProvision(Provision):
    validate_config = staticmethod(validate_config)
    binding_annotation = "fugue.pro/backup-execution-database-binding"
    success_message = "backup execution database capability installed with the API as owner"

    def role_sql(self, uid, verifier):
        if not re.fullmatch(UID, uid) or not re.fullmatch(r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier):
            raise ProvisionError("invalid backup execution login binding")
        raw = INSTALLER.read_bytes()
        installer = raw.decode("utf-8")
        if installer.count("\nBEGIN;\n") != 1 or not installer.endswith("\nCOMMIT;\n"):
            raise ProvisionError("invalid backup execution SQL installer")
        body = installer.removesuffix("COMMIT;\n").split("\nBEGIN;\n", 1)[1]
        marker = f"{SCHEMA}:{uid}:{hashlib.sha256(raw).hexdigest()}"
        return rf"""BEGIN;
SET LOCAL statement_timeout = '8s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
SET LOCAL search_path = pg_catalog;
{self.identity_sql()}
SELECT pg_advisory_xact_lock(hashtextextended('{SCHEMA}',0));
SELECT to_regnamespace('{SQL_SCHEMA}') IS NULL AS needs_install \gset
\if :needs_install
DO $absent$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname='{ROLE}') THEN
        RAISE EXCEPTION 'refusing to adopt an existing backup execution role';
    END IF;
END
$absent$;
CREATE ROLE {ROLE} LOGIN NOINHERIT CONNECTION LIMIT 24 PASSWORD '{verifier}';
COMMENT ON ROLE {ROLE} IS '{marker}';
{body}
COMMENT ON SCHEMA {SQL_SCHEMA} IS '{marker}';
\endif
DO $standby$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner
                   WHERE n.nspname='{SQL_SCHEMA}' AND r.rolsuper AND obj_description(n.oid,'pg_namespace')='{marker}')
       OR NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname='{ROLE}' AND r.rolcanlogin
               AND shobj_description(r.oid,'pg_authid')='{marker}'
               AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
               AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member)))
       OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f')
               AND (has_any_column_privilege('{ROLE}',c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
                    OR has_table_privilege('{ROLE}',c.oid,'DELETE,TRUNCATE,TRIGGER')))
       OR has_schema_privilege('{ROLE}','public','CREATE')
       OR has_schema_privilege('{ROLE}','{SQL_SCHEMA}','CREATE')
       OR {SQL_SCHEMA}.owner_v1() <> 'api' THEN
        RAISE EXCEPTION 'backup execution standby role, capability or owner differs';
    END IF;
END
$standby$;
COMMIT;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    args = parser.parse_args()
    try:
        ExecutionProvision(json.loads(args.declaration.read_text())).run()
    except ProvisionError as err:
        parser.exit(1, f"backup execution database provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup execution database provisioning received malformed or unavailable input\n")


if __name__ == "__main__":
    main()
