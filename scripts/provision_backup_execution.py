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
CLEANUP_INSTALLER = INSTALLER.with_name("backup_execution_cleanup_worker.sql")
MAINTENANCE_INSTALLER = INSTALLER.with_name("backup_maintenance_worker.sql")
MAINTENANCE_MARKER_FUNCTION = f"{SQL_SCHEMA}.maintenance_owner_v1()"


# Only this known, fully installed generation may be upgraded in place.
# The markers bind the worker's login to the original Secret UID.
PRE_PROTECTION_DIGESTS = (
    "3b24f54b42c324160a09706788366a698d6e435eb69703cadaa34632097d13d3",
    "36b1453298714e7b8f858ed0f393bb202c8713e38960f1fb50ee0d2c643ac2f7",
    "4894d60ffe98deeb96ade9eb2b532a143c648181ba9c54dba6b838914091fdea",
)


def installer_sql(path):
    raw = path.read_bytes()
    installer = raw.decode("utf-8")
    if installer.count("\nBEGIN;\n") != 1 or not installer.endswith("\nCOMMIT;\n"):
        raise ProvisionError("invalid backup capability SQL installer")
    return hashlib.sha256(raw).hexdigest(), installer.removesuffix("COMMIT;\n").split("\nBEGIN;\n", 1)[1]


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

    def maintenance_owner(self, primary):
        marker = f"{SCHEMA}:maintenance:{hashlib.sha256(MAINTENANCE_INSTALLER.read_bytes()).hexdigest()}"
        lines = self.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout='3s';
{self.identity_sql()}
SELECT {MAINTENANCE_MARKER_FUNCTION}
WHERE obj_description(to_regprocedure('{MAINTENANCE_MARKER_FUNCTION}'),'pg_proc')='{marker}';
COMMIT;
""").splitlines()
        if len(lines) != 2 or lines[0] != "1" or lines[1] not in ("api", "worker"):
            raise ProvisionError("backup maintenance ownership or capability was not confirmed")
        return lines[1]

    def install_maintenance(self):
        if self.enabled_state() != "worker":
            raise ProvisionError("backup maintenance requires active independent backup execution")
        primary = self.find_primary()
        uid, _ = self.credential(self.get("secret", self.config["secret"]))
        digest, body = installer_sql(MAINTENANCE_INSTALLER)
        marker = f"{SCHEMA}:maintenance:{digest}"
        baseline = f"{SCHEMA}:{uid}:{hashlib.sha256(INSTALLER.read_bytes()).hexdigest()}"
        cleanup = f"{SCHEMA}:cleanup:{hashlib.sha256(CLEANUP_INSTALLER.read_bytes()).hexdigest()}"
        out = self.sql(primary[0], rf"""
BEGIN;
SET LOCAL search_path=pg_catalog;
SET LOCAL statement_timeout='10s';
SET LOCAL lock_timeout='250ms';
{self.identity_sql()}
DO $guard$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('{SCHEMA}',0));
    IF NOT pg_try_advisory_xact_lock_shared(hashtextextended('backup-execution/owner/v1',0))
        OR NOT pg_try_advisory_xact_lock(hashtextextended('backup-maintenance-writer/v1',0))
        OR {SQL_SCHEMA}.owner_v1()<>'worker'
        OR obj_description(to_regnamespace('{SQL_SCHEMA}'),'pg_namespace') IS DISTINCT FROM '{baseline}'
        OR obj_description(to_regprocedure('{SQL_SCHEMA}.cleanup_artifacts_v1(timestamptz,text,integer)'),'pg_proc') IS DISTINCT FROM '{cleanup}' THEN
        RAISE EXCEPTION 'backup execution ownership or capabilities changed';
    END IF;
    IF (EXISTS (SELECT FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace
        WHERE n.nspname='{SQL_SCHEMA}' AND left(p.proname,12)='maintenance_')
        AND obj_description(to_regprocedure('{MAINTENANCE_MARKER_FUNCTION}'),'pg_proc') IS DISTINCT FROM '{marker}') THEN
        RAISE EXCEPTION 'refusing to adopt a different backup maintenance capability';
    END IF;
    IF to_regprocedure('{MAINTENANCE_MARKER_FUNCTION}') IS NULL AND
        COALESCE((SELECT value FROM public.fugue_meta WHERE key='backup-maintenance-writer/v1'),'api') <> 'api' THEN
        RAISE EXCEPTION 'first maintenance capability installation requires API ownership';
    END IF;
END
$guard$;
SELECT to_regprocedure('{MAINTENANCE_MARKER_FUNCTION}') IS NULL AS install_maintenance \gset
\if :install_maintenance
{body}
COMMENT ON FUNCTION {MAINTENANCE_MARKER_FUNCTION} IS '{marker}';
\endif
SELECT {SQL_SCHEMA}.maintenance_owner_v1();
COMMIT;
""")
        lines = out.splitlines()
        if (len(lines) != 2 or lines[0] != "1" or lines[1] not in ("api", "worker")
                or self.find_primary() != primary):
            raise ProvisionError("backup maintenance capability or database identity could not be confirmed")
        if self.credential(self.get("secret", self.config["secret"]))[0] != uid:
            raise ProvisionError("backup execution login changed during maintenance provisioning")
        return lines[1]

    def upgrade_protection(self):
        """Replace the three interdependent function sets in one transaction.

        Never create/adopt a login, rotate a credential, or switch either writer.
        The caller has checked the deployment identity and the new schema lane.
        """
        primary = self.find_primary()
        uid, _ = self.credential(self.get("secret", self.config["secret"]))
        if not re.fullmatch(UID, uid):
            raise ProvisionError("invalid worker binding")
        old, old_cleanup, old_maintenance = PRE_PROTECTION_DIGESTS
        new, execution = installer_sql(INSTALLER)
        cleanup, cleanup_sql = installer_sql(CLEANUP_INSTALLER)
        maintenance, maintenance_sql = installer_sql(MAINTENANCE_INSTALLER)
        marker = f"{SCHEMA}:{uid}"
        cleanup_function = f"{SQL_SCHEMA}.cleanup_artifacts_v1(timestamptz,text,integer)"
        out = self.sql(primary[0], rf"""
BEGIN;
SET LOCAL search_path=pg_catalog;
SET LOCAL statement_timeout='10s';
SET LOCAL lock_timeout='1s';
{self.identity_sql()}
DO $guard$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('{SCHEMA}',0));
    PERFORM pg_advisory_xact_lock_shared(hashtextextended('backup-execution/owner/v1',0));
    PERFORM pg_advisory_xact_lock(hashtextextended('backup-maintenance-writer/v1',0));
    IF NOT EXISTS (SELECT FROM pg_namespace n JOIN pg_roles o ON o.oid=n.nspowner
        JOIN pg_roles r ON r.rolname='{ROLE}' WHERE n.nspname='{SQL_SCHEMA}' AND o.rolsuper
        AND r.rolcanlogin AND r.rolconnlimit=24
        AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
        AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member))
        AND NOT has_schema_privilege(r.oid,n.oid,'CREATE')
        AND NOT has_schema_privilege(r.oid,'public','CREATE')
        AND NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace ns ON ns.oid=c.relnamespace
            WHERE ns.nspname='public' AND c.relkind IN ('r','p','v','m','f')
            AND (has_any_column_privilege(r.oid,c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
                 OR has_table_privilege(r.oid,c.oid,'DELETE,TRUNCATE,TRIGGER')))
        AND shobj_description(r.oid,'pg_authid')=obj_description(n.oid,'pg_namespace')
        AND (obj_description(n.oid,'pg_namespace'),
             obj_description(to_regprocedure('{cleanup_function}'),'pg_proc'),
             obj_description(to_regprocedure('{MAINTENANCE_MARKER_FUNCTION}'),'pg_proc')) IN (
            ('{marker}:{old}', '{SCHEMA}:cleanup:{old_cleanup}', '{SCHEMA}:maintenance:{old_maintenance}'),
            ('{marker}:{new}', '{SCHEMA}:cleanup:{cleanup}', '{SCHEMA}:maintenance:{maintenance}'))) THEN
        RAISE EXCEPTION 'unknown backup capability generation or login binding';
    END IF;
    IF {SQL_SCHEMA}.owner_v1() IS DISTINCT FROM 'worker'
        OR {MAINTENANCE_MARKER_FUNCTION} IS DISTINCT FROM 'worker'
        OR NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='public.fugue_backup_restore_plans'::regclass
                       AND attname='preview_json' AND atttypid='jsonb'::regtype AND NOT attisdropped) THEN
        RAISE EXCEPTION 'backup protection requires the installed schema and active worker owners';
    END IF;
END
$guard$;
SELECT obj_description(to_regnamespace('{SQL_SCHEMA}'),'pg_namespace')='{marker}:{old}' AS upgrade \gset
\if :upgrade
{execution}
{cleanup_sql}
{maintenance_sql}
COMMENT ON ROLE {ROLE} IS '{marker}:{new}';
COMMENT ON SCHEMA {SQL_SCHEMA} IS '{marker}:{new}';
COMMENT ON FUNCTION {cleanup_function} IS '{SCHEMA}:cleanup:{cleanup}';
COMMENT ON FUNCTION {MAINTENANCE_MARKER_FUNCTION} IS '{SCHEMA}:maintenance:{maintenance}';
\endif
SELECT {SQL_SCHEMA}.owner_v1(),{MAINTENANCE_MARKER_FUNCTION};
COMMIT;
""")
        if (out.splitlines() != ["1", "worker|worker"] or self.find_primary() != primary
                or self.credential(self.get("secret", self.config["secret"]))[0] != uid):
            raise ProvisionError("backup protection migration identity or ownership changed")
        if self.enabled_state() != "worker" or self.maintenance_owner(primary) != "worker":
            raise ProvisionError("worker ownership or capability upgrade could not be confirmed")
        return "execution=worker maintenance=worker"

    def enabled_state(self):
        primary = self.find_primary()
        uid, _ = self.credential(self.get("secret", self.config["secret"]))
        baseline = f"{SCHEMA}:{uid}:{hashlib.sha256(INSTALLER.read_bytes()).hexdigest()}"
        cleanup = f"{SCHEMA}:cleanup:{hashlib.sha256(CLEANUP_INSTALLER.read_bytes()).hexdigest()}"
        lines = self.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout='3s';
{self.identity_sql()}
SELECT {SQL_SCHEMA}.owner_v1() FROM pg_roles r
WHERE r.rolname='{ROLE}' AND r.rolcanlogin AND r.rolconnlimit=24
  AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
  AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member))
  AND shobj_description(r.oid,'pg_authid')='{baseline}'
  AND obj_description(to_regnamespace('{SQL_SCHEMA}'),'pg_namespace')='{baseline}'
  AND obj_description(to_regprocedure('{SQL_SCHEMA}.cleanup_artifacts_v1(timestamptz,text,integer)'),'pg_proc')='{cleanup}';
COMMIT;
""").splitlines()
        if (len(lines) != 2 or lines[0] != "1" or lines[1] not in ("api", "worker")
                or self.find_primary() != primary or self.credential(self.get("secret", self.config["secret"]))[0] != uid):
            raise ProvisionError("backup execution capabilities do not match the installed worker login")
        return lines[1]

    def install_cleanup(self):
        primary = self.find_primary()
        digest, body = installer_sql(CLEANUP_INSTALLER)
        marker = f"{SCHEMA}:cleanup:{digest}"
        out = self.sql(primary[0], f"""
BEGIN;
SET LOCAL search_path=pg_catalog;
SET LOCAL statement_timeout='10s';
SET LOCAL lock_timeout='250ms';
{self.identity_sql()}
SELECT pg_advisory_xact_lock(hashtextextended('{SCHEMA}',0));
DO $guard$
BEGIN
    IF {SQL_SCHEMA}.owner_v1()<>'api' OR NOT EXISTS (SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner
        WHERE n.nspname='{SQL_SCHEMA}' AND r.rolsuper AND obj_description(n.oid,'pg_namespace') LIKE '{SCHEMA}:%')
        OR NOT pg_try_advisory_xact_lock(hashtextextended('backup-execution/owner/v1',0)) THEN
        RAISE EXCEPTION 'backup cleanup capability requires the settled API owner and bound executor schema';
    END IF;
    IF to_regprocedure('{SQL_SCHEMA}.cleanup_artifacts_v1(timestamptz,text,integer)') IS NOT NULL
        AND obj_description(to_regprocedure('{SQL_SCHEMA}.cleanup_artifacts_v1(timestamptz,text,integer)'), 'pg_proc') IS DISTINCT FROM '{marker}' THEN
        RAISE EXCEPTION 'refusing to adopt a different backup cleanup capability';
    END IF;
END
$guard$;
{body}
COMMENT ON FUNCTION {SQL_SCHEMA}.cleanup_artifacts_v1(timestamptz,text,integer) IS '{marker}';
SELECT {SQL_SCHEMA}.owner_v1();
COMMIT;
""")
        if out.splitlines()[-1:] != ["api"] or self.find_primary() != primary:
            raise ProvisionError("backup cleanup capability or API ownership could not be confirmed")

    def role_sql(self, uid, verifier):
        if not re.fullmatch(UID, uid) or not re.fullmatch(r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier):
            raise ProvisionError("invalid backup execution login binding")
        digest, body = installer_sql(INSTALLER)
        marker = f"{SCHEMA}:{uid}:{digest}"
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
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--with-cleanup", action="store_true")
    mode.add_argument("--verify-enabled", action="store_true")
    mode.add_argument("--upgrade-protection", action="store_true")
    mode.add_argument("--with-maintenance", action="store_true")
    args = parser.parse_args()
    try:
        provision = ExecutionProvision(json.loads(args.declaration.read_text()))
        if args.upgrade_protection:
            print(provision.upgrade_protection())
        elif args.with_maintenance:
            print(provision.install_maintenance())
        elif args.verify_enabled:
            print(provision.enabled_state())
        else:
            provision.run()
            if args.with_cleanup:
                provision.install_cleanup()
                provision.enabled_state()
    except ProvisionError as err:
        parser.exit(1, f"backup execution database provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup execution database provisioning received malformed or unavailable input\n")


if __name__ == "__main__":
    main()
