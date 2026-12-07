"""Provision an isolated database login for Guardian route schedule comparison."""

import argparse
import json
from pathlib import Path
import re

from scripts.provision_observation_worker_database import Provision, ProvisionError, SCHEMA as BASE_SCHEMA, UID, parse_config


SCHEMA = "fugue.guardian-route-recovery-preview-database/v1"
ROLE = "fugue_guardian_route_preview"
SECRET = "fugue-guardian-route-preview-database"
SQL_SCHEMA = "fugue_platform_ownership"
SIGNATURES = ("read_route_projection_v1()", "preview_route_last_attempt_v1(text)")
INSTALLER_SCHEMA = "fugue.guardian-route-projection-installer-database/v1"
INSTALLER_ROLE = "fugue_guardian_route_projection_installer"
INSTALLER_SECRET = "fugue-guardian-route-projection-installer-database"
INSTALLER_SIGNATURES = ("install_route_projection_v1(bytea,bytea)",)
AUTHORIZER_SCHEMA = "fugue.guardian-route-projection-authorizer-database/v1"
AUTHORIZER_ROLE = "fugue_guardian_route_projection_authorizer"
AUTHORIZER_SECRET = "fugue-guardian-route-projection-authorizer-database"
AUTHORIZER_SIGNATURES = (
    "read_route_projection_authorization_v1(text,bigint,bigint)",
    "authorize_route_projection_v1(text,bigint,bigint,bytea,bytea,bytea)",
)
ZERO_TEMP_SQL = Path(__file__).resolve().parents[1] / "internal/schemamigrate/compiler_input_zero_temp.sql"
INSTALLER_SQL = ZERO_TEMP_SQL.with_name("platform_route_projection_install.sql")
AUTHORIZER_SQL = ZERO_TEMP_SQL.with_name("platform_route_projection_authorization.sql")


def parse_preview_config(raw):
    return parse_guardian_config(raw, SCHEMA, ROLE, SECRET)


def parse_installer_config(raw):
    return parse_guardian_config(raw, INSTALLER_SCHEMA, INSTALLER_ROLE, INSTALLER_SECRET)


def parse_authorizer_config(raw):
    return parse_guardian_config(raw, AUTHORIZER_SCHEMA, AUTHORIZER_ROLE, AUTHORIZER_SECRET)


def parse_guardian_config(raw, schema, role, secret):
    if (not isinstance(raw, dict) or raw.get("schema") != schema
            or raw.get("role") != role or raw.get("secret") != secret):
        raise ProvisionError("invalid Guardian route comparison database declaration")
    parse_config({**raw, "schema": BASE_SCHEMA, "role": "fugue_observation_validation"})
    return raw


class PreviewProvision(Provision):
    validate_config = staticmethod(parse_preview_config)
    binding_annotation = "fugue.pro/guardian-route-preview-database-binding"
    success_message = "Guardian route recovery preview reader provisioned; writer ownership unchanged"
    role = ROLE
    declaration_schema = SCHEMA
    signatures = SIGNATURES
    volatility = "s"

    def require_function_sql(self):
        return ""

    def role_sql(self, uid, verifier):
        if (not re.fullmatch(UID, uid) or not re.fullmatch(
                r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier)):
            raise ProvisionError("invalid Guardian route preview credential binding")
        role = self.role
        marker = f"{self.declaration_schema}:{uid}"
        capabilities = ", ".join(f"'{SQL_SCHEMA}.{name}'" for name in self.signatures)
        grants = ", ".join(f"{SQL_SCHEMA}.{name}" for name in self.signatures)
        # The cluster-wide no-argument compiler guard can only set the
        # caller's transaction-local temp_file_limit to zero. Reject other
        # PUBLIC definer functions, including replacements of that guard.
        raw = ZERO_TEMP_SQL.read_text()
        if raw.count("$zero_temp$") != 2:
            raise ProvisionError("invalid compiler input guard definition")
        zero_temp_body = raw.split("$zero_temp$")[1]
        return f"""
BEGIN;
SET LOCAL lock_timeout = '250ms';
SET LOCAL statement_timeout = '8s';
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
SET LOCAL search_path = pg_catalog;
{self.identity_sql()}
SELECT 1 / CASE WHEN pg_try_advisory_xact_lock(
    hashtextextended('fugue/platform-recovery-standby-schema/v1', 0)) THEN 1 ELSE 0 END;
DO $preview$
DECLARE
    saved pg_roles%ROWTYPE;
    home pg_namespace%ROWTYPE;
    allowed oid[] := ARRAY[{capabilities}]::regprocedure[]::oid[];
BEGIN
    SELECT * INTO STRICT home FROM pg_namespace WHERE nspname = '{SQL_SCHEMA}';
    IF (SELECT count(*) FROM {SQL_SCHEMA}.standby_installation WHERE version=1) <> 1
       OR EXISTS (SELECT FROM {SQL_SCHEMA}.writer WHERE lane='offline-recovery')
       OR EXISTS (SELECT FROM pg_proc p
           CROSS JOIN LATERAL aclexplode(COALESCE(p.proacl,acldefault('f',p.proowner))) a
           WHERE p.oid=ANY(allowed) AND a.grantee=0 AND a.privilege_type='EXECUTE')
       OR (SELECT count(*) FROM pg_proc p WHERE p.oid=ANY(allowed) AND p.pronamespace=home.oid
           AND p.proowner=home.nspowner AND p.prosecdef AND p.provolatile='{self.volatility}'
           AND p.proconfig=ARRAY['search_path=pg_catalog']{self.require_function_sql()}) <> cardinality(allowed) THEN
        RAISE EXCEPTION 'Guardian route preview requires the database standby';
    END IF;

    SELECT * INTO saved FROM pg_roles WHERE rolname='{role}';
    IF NOT FOUND THEN
        CREATE ROLE {role} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS
            CONNECTION LIMIT 2 PASSWORD '{verifier}';
        ALTER ROLE {role} SET default_transaction_read_only TO on;
        COMMENT ON ROLE {role} IS '{marker}';
        GRANT USAGE ON SCHEMA {SQL_SCHEMA} TO {role};
        GRANT EXECUTE ON FUNCTION {grants} TO {role};
        SELECT * INTO STRICT saved FROM pg_roles WHERE rolname='{role}';
    END IF;

    IF shobj_description(saved.oid,'pg_authid') IS DISTINCT FROM '{marker}'
       OR NOT saved.rolcanlogin OR saved.rolconnlimit<>2 OR saved.rolvaliduntil IS NOT NULL
       OR saved.rolinherit OR saved.rolsuper OR saved.rolcreatedb OR saved.rolcreaterole
       OR saved.rolbypassrls OR saved.rolreplication
       OR EXISTS (SELECT FROM pg_auth_members m WHERE saved.oid IN (m.roleid,m.member))
       OR (SELECT array_agg(setting ORDER BY setting)
           FROM pg_db_role_setting cfg CROSS JOIN LATERAL unnest(cfg.setconfig) AS setting
           WHERE cfg.setrole=saved.oid AND cfg.setdatabase=0)
            IS DISTINCT FROM ARRAY['default_transaction_read_only=on']
       OR EXISTS (SELECT FROM pg_db_role_setting cfg WHERE cfg.setrole=saved.oid AND cfg.setdatabase<>0)
       OR NOT has_schema_privilege(saved.oid,home.oid,'USAGE')
       OR EXISTS (SELECT FROM pg_namespace n WHERE n.nspname NOT LIKE 'pg_temp_%'
           AND n.nspname NOT LIKE 'pg_toast_temp_%' AND has_schema_privilege(saved.oid,n.oid,'CREATE'))
       OR has_schema_privilege(saved.oid,home.oid,'USAGE WITH GRANT OPTION')
       OR has_database_privilege(saved.oid,current_database(),'CREATE')
       OR EXISTS (SELECT FROM pg_proc p WHERE
           (p.pronamespace=home.oid AND
                (p.oid=ANY(allowed)) IS DISTINCT FROM has_function_privilege(saved.oid,p.oid,'EXECUTE'))
           OR (p.oid=ANY(allowed) AND has_function_privilege(saved.oid,p.oid,'EXECUTE WITH GRANT OPTION'))
           OR (p.pronamespace<>home.oid AND p.prosecdef
               AND p.pronamespace NOT IN ('pg_catalog'::regnamespace,'information_schema'::regnamespace)
               AND has_schema_privilege(saved.oid,p.pronamespace,'USAGE')
               AND has_function_privilege(saved.oid,p.oid,'EXECUTE')
               AND NOT (p.oid IS NOT DISTINCT FROM to_regprocedure('fugue_input_safety.zero_temp_v1()')
                   AND EXISTS (SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner
                       WHERE n.oid=p.pronamespace AND r.rolsuper AND p.proowner=r.oid
                       AND NOT EXISTS (SELECT FROM aclexplode(COALESCE(n.nspacl,acldefault('n',n.nspowner))) acl
                           LEFT JOIN pg_roles grantee ON grantee.oid=acl.grantee
                           WHERE acl.privilege_type='CREATE' AND NOT COALESCE(grantee.rolsuper,false)))
                   AND p.prokind='f' AND p.prorettype='void'::regtype AND p.provolatile='v' AND p.proparallel='u'
                   AND p.prolang=(SELECT oid FROM pg_language WHERE lanname='plpgsql')
                   AND p.proconfig=ARRAY['search_path=pg_catalog']
                   AND p.prosrc=$guard_body${zero_temp_body}$guard_body$)))
       OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
           WHERE n.nspname NOT IN ('pg_catalog','information_schema','pg_toast')
               AND ((c.relkind IN ('r','p','v','m','f') AND
                   (has_any_column_privilege(saved.oid,c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
                        OR has_table_privilege(saved.oid,c.oid,'DELETE,TRUNCATE,TRIGGER')))
                   OR (c.relkind='S' AND has_sequence_privilege(saved.oid,c.oid,'SELECT,UPDATE,USAGE')))) THEN
        RAISE EXCEPTION 'Guardian route preview login or read-only capability did not match';
    END IF;
END
$preview$;
COMMIT;
"""


class InstallerProvision(PreviewProvision):
    """Grant only execution of the database's exact-envelope installation CAS."""

    validate_config = staticmethod(parse_installer_config)
    binding_annotation = "fugue.pro/guardian-route-projection-installer-binding"
    success_message = "Guardian route projection installer provisioned; writer ownership unchanged"
    role = INSTALLER_ROLE
    declaration_schema = INSTALLER_SCHEMA
    signatures = INSTALLER_SIGNATURES
    volatility = "v"

    def require_function_sql(self):
        return require_function_bodies(INSTALLER_SQL, (
            (INSTALLER_SIGNATURES[0], "install", "plpgsql", "p.prorettype='boolean'::regtype"),
        ))


class AuthorizerProvision(PreviewProvision):
    """Grant the exact active-source read and expiring authorization functions."""

    validate_config = staticmethod(parse_authorizer_config)
    binding_annotation = "fugue.pro/guardian-route-projection-authorizer-binding"
    success_message = "Guardian route projection authorizer provisioned; writer ownership unchanged"
    role = AUTHORIZER_ROLE
    declaration_schema = AUTHORIZER_SCHEMA
    signatures = AUTHORIZER_SIGNATURES
    volatility = "v"

    def require_function_sql(self):
        return require_function_bodies(AUTHORIZER_SQL, (
            (AUTHORIZER_SIGNATURES[0], "authorization_source", "sql",
             "p.proretset AND p.prorettype='record'::regtype"),
            (AUTHORIZER_SIGNATURES[1], "authorize", "plpgsql", "p.prorettype='boolean'::regtype"),
        ))


def require_function_bodies(path, functions):
    raw = path.read_text()
    predicates = []
    for signature, tag, language, returns in functions:
        delimiter = f"${tag}$"
        if raw.count(delimiter) != 2:
            raise ProvisionError("invalid Guardian projection function definition")
        body = raw.split(delimiter)[1]
        if "$pinned_route_body$" in body:
            raise ProvisionError("invalid Guardian projection function body")
        predicates.append(
            f"(p.oid='{SQL_SCHEMA}.{signature}'::regprocedure AND ({returns})"
            f" AND p.prolang=(SELECT oid FROM pg_language WHERE lanname='{language}')"
            f" AND p.prosrc=$pinned_route_body${body}$pinned_route_body$)"
        )
    return " AND p.prokind='f' AND (" + " OR ".join(predicates) + ")"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    roles = parser.add_mutually_exclusive_group()
    roles.add_argument("--installer", action="store_true", help="select the installation-only login instead of the preview reader")
    roles.add_argument("--authorizer", action="store_true", help="select the isolated release authority login")
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--validate", action="store_true")
    mode.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    try:
        provision_type = PreviewProvision
        if args.installer:
            provision_type = InstallerProvision
        elif args.authorizer:
            provision_type = AuthorizerProvision
        provision = provision_type(json.loads(args.declaration.read_text()))
        if args.apply:
            provision.run()
    except ProvisionError as err:
        parser.exit(1, f"Guardian route recovery preview provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "Guardian route recovery preview target is malformed or unavailable\n")


if __name__ == "__main__":
    main()
