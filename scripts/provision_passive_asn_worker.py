"""Provision the dedicated Passive ASN observer login without moving its writer."""

import argparse
import json
from pathlib import Path
import re

from scripts.provision_observation_worker_database import (
    Provision, ProvisionError, SCHEMA as BASE_SCHEMA, UID, parse_config,
)


SCHEMA = "fugue.passive-asn-worker-database/v1"
ROLE = "fugue_observation_passive_asn"
SECRET = "fugue-passive-asn-worker-database"
SQL_SCHEMA = "fugue_passive_asn"
CAPABILITIES = (
    "owner_v1()", "progress_v1()", "route_inventory_v1()", "client_mapping_v1()",
    "dns_candidates_v1(text)", "claim_checkpoint_v1()", "save_checkpoint_v1(text)",
    "samples_v1(text[],timestamptz,timestamptz,integer)", "record_samples_v1(jsonb)",
)


def validate_config(value):
    if (not isinstance(value, dict) or value.get("schema") != SCHEMA
            or value.get("role") != ROLE or value.get("secret") != SECRET):
        raise ProvisionError("invalid passive ASN database declaration")
    parse_config({**value, "schema": BASE_SCHEMA})
    return value


class PassiveASNProvision(Provision):
    validate_config = staticmethod(validate_config)
    binding_annotation = "fugue.pro/passive-asn-database-binding"
    success_message = "passive ASN scoped credential provisioned; writer ownership unchanged"

    def role_sql(self, uid, verifier):
        if not re.fullmatch(UID, uid) or not re.fullmatch(
            r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier
        ):
            raise ProvisionError("invalid passive ASN login binding")
        marker = f"{SCHEMA}:{uid}"
        grants = ",\n    ".join(SQL_SCHEMA + "." + signature for signature in CAPABILITIES)
        required = ", ".join("to_regprocedure('" + SQL_SCHEMA + "." + signature + "')" for signature in CAPABILITIES)
        return f"""BEGIN;
SET LOCAL statement_timeout = '10s';
SET LOCAL lock_timeout = '250ms';
SET LOCAL log_statement = 'none';
SET LOCAL log_min_error_statement = 'panic';
SET LOCAL search_path = pg_catalog;
{self.identity_sql()}
SELECT pg_advisory_xact_lock(hashtextextended('{SCHEMA}', 0));
DO $provision$
DECLARE schema_owner oid;
BEGIN
    SELECT nspowner INTO STRICT schema_owner FROM pg_namespace WHERE nspname = '{SQL_SCHEMA}';
    IF schema_owner IS DISTINCT FROM (SELECT relowner FROM pg_class WHERE oid = 'public.fugue_meta'::regclass)
       OR EXISTS (SELECT FROM unnest(ARRAY[{required}]) AS capability(oid)
            LEFT JOIN pg_proc p ON p.oid = capability.oid
            WHERE p.oid IS NULL OR p.proowner <> schema_owner OR NOT p.prosecdef)
       OR {SQL_SCHEMA}.owner_v1() <> 'api' THEN
        RAISE EXCEPTION 'passive ASN compatible schema or standby owner not established';
    END IF;
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{ROLE}') THEN
        CREATE ROLE {ROLE} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT NOREPLICATION NOBYPASSRLS
            CONNECTION LIMIT 4 PASSWORD '{verifier}';
        COMMENT ON ROLE {ROLE} IS '{marker}';
        GRANT USAGE ON SCHEMA {SQL_SCHEMA} TO {ROLE};
        GRANT EXECUTE ON FUNCTION {grants} TO {ROLE};
    END IF;
END
$provision$;
DO $standby$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname = '{ROLE}' AND r.rolcanlogin
        AND shobj_description(r.oid, 'pg_authid') = '{marker}' AND r.rolconnlimit = 4
        AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
        AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid, m.member)))
    OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('public','{SQL_SCHEMA}') AND CASE WHEN c.relkind IN ('r','p','v','m','f') THEN
            (has_any_column_privilege('{ROLE}', c.oid, 'SELECT,INSERT,UPDATE,REFERENCES')
             OR has_table_privilege('{ROLE}', c.oid, 'DELETE,TRUNCATE,TRIGGER')) ELSE false END)
    OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname IN ('public','{SQL_SCHEMA}') AND CASE WHEN c.relkind = 'S'
          THEN has_sequence_privilege('{ROLE}', c.oid, 'USAGE,SELECT,UPDATE') ELSE false END)
    OR has_schema_privilege('{ROLE}', 'public', 'CREATE')
    OR has_schema_privilege('{ROLE}', '{SQL_SCHEMA}', 'CREATE')
    OR NOT has_schema_privilege('{ROLE}', '{SQL_SCHEMA}', 'USAGE')
    OR EXISTS (SELECT FROM pg_proc p JOIN pg_namespace n ON n.oid = p.pronamespace
        WHERE n.nspname = '{SQL_SCHEMA}' AND
            has_function_privilege('{ROLE}', p.oid, 'EXECUTE') IS DISTINCT FROM (p.oid = ANY(ARRAY[{required}])))
    THEN RAISE EXCEPTION 'passive ASN standby identity or privileges differ'; END IF;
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
        PassiveASNProvision(json.loads(args.declaration.read_text())).run()
    except ProvisionError as err:
        parser.exit(1, f"passive ASN provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "passive ASN provisioning failed on malformed or unavailable input\n")


if __name__ == "__main__":
    main()
