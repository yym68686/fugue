"""Provision the control-plane pg_dump login on the pinned Fugue database."""

import argparse
import json
import re
from pathlib import Path

from scripts.provision_backup_execution import (
    ROLE as EXECUTOR, SCHEMA as EXECUTION, SECRET as EXECUTION_SECRET,
    validate_config as validate_execution_config,
)
from scripts.provision_observation_worker_database import Provision, ProvisionError, UID


SCHEMA = "fugue.backup-execution-source/v1"
ROLE = "fugue_backup_execution_source"
SECRET = "fugue-backup-execution-source-database"


def source_config(execution):
    return {**validate_execution_config(execution), "schema": SCHEMA, "role": ROLE, "secret": SECRET}


class SourceProvision(Provision):
    binding_annotation = "fugue.pro/backup-execution-source-binding"
    success_message = "backup export login verified with read-only privileges"

    @staticmethod
    def validate_config(config):
        original = {**config, "schema": EXECUTION, "role": EXECUTOR, "secret": EXECUTION_SECRET}
        if source_config(original) != config:
            raise ProvisionError("invalid control-plane backup source declaration")
        return config

    def reconcile_existing(self):
        primary = self.find_primary()
        uid, _ = self.credential(self.get("secret", SECRET))
        self.sql(primary[0], self.role_sql(uid, None))
        if self.find_primary() != primary or self.credential(self.get("secret", SECRET))[0] != uid:
            raise ProvisionError("backup export source binding changed during reconciliation")

    def role_sql(self, uid, verifier):
        if not re.fullmatch(UID, uid):
            raise ProvisionError("invalid control-plane backup source login binding")
        marker = f"{SCHEMA}:{uid}"
        bootstrap = ""
        if verifier is not None:
            if not re.fullmatch(r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier):
                raise ProvisionError("invalid control-plane backup source verifier")
            bootstrap = f"""    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname='{ROLE}') THEN
        CREATE ROLE {ROLE} LOGIN NOINHERIT CONNECTION LIMIT 4 PASSWORD '{verifier}';
        COMMENT ON ROLE {ROLE} IS '{marker}';
    END IF;"""
        return f"""BEGIN;
SET LOCAL statement_timeout='8s';
SET LOCAL lock_timeout='250ms';
SET LOCAL log_statement='none';
SET LOCAL log_min_error_statement='panic';
SET LOCAL search_path=pg_catalog;
{self.identity_sql()}
SELECT pg_advisory_xact_lock(hashtextextended('{SCHEMA}',0));
DO $source$
DECLARE namespace_name text;
DECLARE owner_name text;
BEGIN
{bootstrap}
    IF NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname='{ROLE}' AND r.rolcanlogin
          AND shobj_description(r.oid,'pg_authid')='{marker}'
          AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
          AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member))) THEN
        RAISE EXCEPTION 'refusing to adopt an unbound control-plane backup source login';
    END IF;
    IF EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
               WHERE c.relrowsecurity AND n.nspname NOT IN ('pg_catalog','information_schema'))
       OR EXISTS (SELECT FROM pg_largeobject_metadata) THEN
        RAISE EXCEPTION 'the backup source contains row-secured tables or large objects that require explicit read policy';
    END IF;
    FOR namespace_name IN SELECT nspname FROM pg_namespace WHERE nspname NOT IN ('pg_catalog','information_schema','pg_toast')
        AND nspname NOT LIKE 'pg_temp_%' AND nspname NOT LIKE 'pg_toast_temp_%'
    LOOP
        EXECUTE format('GRANT USAGE ON SCHEMA %I TO {ROLE}',namespace_name);
        EXECUTE format('GRANT SELECT ON ALL TABLES IN SCHEMA %I TO {ROLE}',namespace_name);
        EXECUTE format('GRANT SELECT ON ALL SEQUENCES IN SCHEMA %I TO {ROLE}',namespace_name);
        FOR owner_name IN
            SELECT DISTINCT pg_get_userbyid(c.relowner) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname=namespace_name AND c.relkind IN ('r','p','S','m','v','f')
        LOOP
            EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON TABLES TO {ROLE}',owner_name,namespace_name);
            EXECUTE format('ALTER DEFAULT PRIVILEGES FOR ROLE %I IN SCHEMA %I GRANT SELECT ON SEQUENCES TO {ROLE}',owner_name,namespace_name);
        END LOOP;
    END LOOP;
    IF has_database_privilege('{ROLE}',current_database(),'CREATE') OR EXISTS (
        SELECT FROM pg_namespace n WHERE n.nspname NOT LIKE 'pg_temp_%' AND n.nspname NOT LIKE 'pg_toast_temp_%'
        AND has_schema_privilege('{ROLE}',n.oid,'CREATE')) OR EXISTS (
        SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')
        AND n.nspname NOT LIKE 'pg_temp_%' AND n.nspname NOT LIKE 'pg_toast_temp_%'
        AND ((c.relkind IN ('r','p','v','m','f') AND (has_any_column_privilege('{ROLE}',c.oid,'INSERT,UPDATE,REFERENCES')
            OR has_table_privilege('{ROLE}',c.oid,'DELETE,TRUNCATE,TRIGGER')))
          OR (c.relkind='S' AND has_sequence_privilege('{ROLE}',c.oid,'USAGE,UPDATE')))) THEN
        RAISE EXCEPTION 'control-plane export login would have durable write privileges';
    END IF;
    EXECUTE format('GRANT CONNECT ON DATABASE %I TO {ROLE}',current_database());
    EXECUTE format('ALTER ROLE {ROLE} IN DATABASE %I SET default_transaction_read_only=on',current_database());
END
$source$;
COMMIT;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("execution_database", type=Path)
    parser.add_argument("--existing", action="store_true")
    args = parser.parse_args()
    try:
        source = SourceProvision(source_config(json.loads(args.execution_database.read_text())))
        if args.existing:
            source.reconcile_existing()
        else:
            source.run()
    except ProvisionError as err:
        parser.exit(1, f"control-plane backup source provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "control-plane backup source declaration is malformed or unavailable\n")


if __name__ == "__main__":
    main()
