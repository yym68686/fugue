"""Install the dedicated TLS issuance capability while the API is still active."""

import argparse
import hashlib
import json
from pathlib import Path
import re

from scripts.provision_observation_worker_database import (
    Provision, ProvisionError, SCHEMA as BASE_SCHEMA, UID, parse_config,
)


SCHEMA = "fugue.tls-issuer-database/v1"
ROLE = "fugue_tls_issuer_worker"
SECRET = "fugue-tls-issuer-database"
SQL_SCHEMA = "fugue_tls_issuer"
INSTALLER = Path(__file__).resolve().parents[1] / "internal/schemamigrate/tls_issuer_worker.sql"
CAPABILITIES = (
    "writer_v1()", "policy_v1()", "state_v1(text,text,boolean)", "save_state_v1(text,text,text,text)",
    "domain_v1(text,text,text)", "publish_v1(text,bigint,text,text,text,text,text,text,text,text,text,text,text,text,timestamptz)",
    "proof_v1(text,bigint,text,text,text,text,text,text,text,timestamptz,timestamptz)",
)


def parse_issuer_config(value):
    if (not isinstance(value, dict) or value.get("schema") != SCHEMA
            or value.get("role") != ROLE or value.get("secret") != SECRET):
        raise ProvisionError("invalid TLS issuer database declaration")
    parse_config({**value, "schema": BASE_SCHEMA, "role": "fugue_observation_validation"})
    return value


class TLSProvision(Provision):
    validate_config = staticmethod(parse_issuer_config)
    binding_annotation = "fugue.pro/tls-issuer-database-binding"
    success_message = "TLS issuer database capability installed in standby"

    def role_sql(self, uid, verifier):
        if not re.fullmatch(UID, uid) or not re.fullmatch(r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier):
            raise ProvisionError("invalid TLS issuer credential binding")
        raw = INSTALLER.read_bytes()
        installer = raw.decode("utf-8")
        if installer.count("\nBEGIN;\n") != 1 or not installer.endswith("\nCOMMIT;\n"):
            raise ProvisionError("invalid TLS issuer capability installer")
        body = installer.removesuffix("COMMIT;\n").split("\nBEGIN;\n", 1)[1]
        marker = f"{SCHEMA}:{uid}:{hashlib.sha256(raw).hexdigest()}"
        grants = ",\n    ".join(SQL_SCHEMA + "." + capability for capability in CAPABILITIES)
        required_functions = ",\n    ".join("'" + capability + "'" for capability in CAPABILITIES)
        return rf"""BEGIN;
SET LOCAL statement_timeout = '8s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
SET LOCAL search_path = pg_catalog;
{self.identity_sql()}
SELECT 1 / CASE WHEN pg_try_advisory_xact_lock(hashtextextended('tls-issuance/v1/writer', 0)) THEN 1 ELSE 0 END;
SELECT to_regnamespace('{SQL_SCHEMA}') IS NULL AS needs_install \gset
\if :needs_install
DO $absent$
BEGIN
    IF EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') OR
       EXISTS (SELECT FROM public.fugue_meta WHERE key='tls-issuance/v1/writer' AND value IS DISTINCT FROM 'api') THEN
        RAISE EXCEPTION 'TLS issuer must start with fresh capabilities and API ownership';
    END IF;
END
$absent$;
CREATE ROLE {ROLE} LOGIN NOINHERIT CONNECTION LIMIT 6 PASSWORD '{verifier}';
COMMENT ON ROLE {ROLE} IS '{marker}';
{body}
GRANT USAGE ON SCHEMA {SQL_SCHEMA} TO {ROLE};
GRANT EXECUTE ON FUNCTION {grants} TO {ROLE};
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
               WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f') AND
                   (has_any_column_privilege('{ROLE}',c.oid,'SELECT,INSERT,UPDATE,REFERENCES')
                       OR has_table_privilege('{ROLE}',c.oid,'DELETE,TRUNCATE,TRIGGER')))
       OR has_schema_privilege('{ROLE}','public','CREATE')
       OR has_schema_privilege('{ROLE}','{SQL_SCHEMA}','CREATE')
       OR EXISTS (SELECT FROM unnest(ARRAY[{required_functions}]) AS capability(signature)
                  WHERE NOT COALESCE(has_function_privilege('{ROLE}', to_regprocedure('{SQL_SCHEMA}.' || capability.signature), 'EXECUTE'), false))
       OR {SQL_SCHEMA}.writer_v1() <> 'api' THEN
        RAISE EXCEPTION 'TLS issuer standby role or capability did not match';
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
        TLSProvision(json.loads(args.declaration.read_text())).run()
    except ProvisionError as err:
        parser.exit(1, f"TLS issuer standby provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "TLS issuer standby provisioning failed on malformed or unavailable input\n")


if __name__ == "__main__":
    main()
