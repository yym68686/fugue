"""Prepare the backup credential key and the separate inventory database login."""

import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import secrets

from scripts.provision_observation_worker_database import (
    Provision, ProvisionError, SCHEMA as BASE_SCHEMA, UID, parse_config,
)


SCHEMA = "fugue.backup-inventory-worker-database/v1"
ROLE = "fugue_backup_inventory_worker"
SECRET = "fugue-backup-inventory-worker-database"
KEY_SECRET = "fugue-backup-credential-envelope"
KEY_FIELD = "backup-key"
KEY_BINDING = "fugue.pro/backup-credential-binding"
SQL_SCHEMA = "fugue_backup_inventory"
INSTALLER = Path(__file__).resolve().parents[1] / "internal/schemamigrate/backup_inventory_worker.sql"
CAPABILITIES = (
    "owner_v1()", "backends_v1(text)", "artifacts_v1()", "checkpoint_v1(bytea,boolean)",
    "pages_v1(bytea)", "save_v1(bytea,bigint,bytea,jsonb,text[])",
)


def validate_config(value):
    if (not isinstance(value, dict) or value.get("schema") != SCHEMA
            or value.get("role") != ROLE or value.get("secret") != SECRET):
        raise ProvisionError("invalid backup inventory database declaration")
    parse_config({**value, "schema": BASE_SCHEMA, "role": "fugue_observation_validation"})
    return value


class InventoryProvision(Provision):
    validate_config = staticmethod(validate_config)
    binding_annotation = "fugue.pro/backup-inventory-database-binding"
    success_message = "backup inventory database capability installed in standby"

    def require_backup_key(self, secret):
        meta = secret["metadata"]
        if (secret.get("immutable") is not True or secret.get("type") != "Opaque"
                or meta.get("deletionTimestamp") or not re.fullmatch(UID, meta.get("uid", ""))
                or meta.get("annotations", {}).get(KEY_BINDING) != self.binding
                or set(secret.get("data", {})) != {KEY_FIELD}):
            raise ProvisionError("backup credential Secret does not match the declared cluster")
        try:
            encoded = base64.b64decode(secret["data"][KEY_FIELD], validate=True)
            key = base64.b64decode(encoded, validate=True)
            if len(key) != 32 or base64.b64encode(key) != encoded:
                raise ValueError("invalid key")
        except (ValueError, TypeError):
            raise ProvisionError("backup credential Secret is invalid") from None

    def prepare_backup_key(self):
        primary = self.find_primary()
        secret = self.get("secret", KEY_SECRET, optional=True)
        if secret is None:
            self.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '4s';
{self.identity_sql()}
DO $guard$
DECLARE previously_sealed boolean;
BEGIN
    IF EXISTS (SELECT FROM pg_attribute WHERE attrelid=to_regclass('public.fugue_backup_backend_secrets')
       AND attname='worker_ciphertext' AND NOT attisdropped) THEN
        EXECUTE $query$SELECT EXISTS (SELECT FROM public.fugue_backup_backend_secrets WHERE worker_ciphertext<>'')$query$
            INTO previously_sealed;
        IF previously_sealed THEN
            RAISE EXCEPTION 'backup credential key must be recovered from the original Secret';
        END IF;
    END IF;
END
$guard$;
COMMIT;
""")
            if self.find_primary() != primary:
                raise ProvisionError("CNPG primary changed before creating the backup credential Secret")
            value = base64.b64encode(base64.b64encode(secrets.token_bytes(32))).decode("ascii")
            body = json.dumps({"apiVersion": "v1", "kind": "Secret", "type": "Opaque", "immutable": True,
                               "metadata": {"name": KEY_SECRET, "namespace": self.config["namespace"],
                                            "annotations": {KEY_BINDING: self.binding}},
                               "data": {KEY_FIELD: value}})
            self.kube("create", "--dry-run=server", "-f", "-", "-o", "name", body=body)
            self.kube("create", "-f", "-", "-o", "name", body=body)
            secret = self.get("secret", KEY_SECRET)
        self.require_backup_key(secret)

    def role_sql(self, uid, verifier):
        if not re.fullmatch(UID, uid) or not re.fullmatch(r"SCRAM-SHA-256\$4096:[A-Za-z0-9+/=]+\$[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+", verifier):
            raise ProvisionError("invalid backup inventory login binding")
        raw = INSTALLER.read_bytes()
        installer = raw.decode("utf-8")
        if installer.count("\nBEGIN;\n") != 1 or not installer.endswith("\nCOMMIT;\n"):
            raise ProvisionError("invalid backup inventory SQL installer")
        body = installer.removesuffix("COMMIT;\n").split("\nBEGIN;\n", 1)[1]
        marker = f"{SCHEMA}:{uid}:{hashlib.sha256(raw).hexdigest()}"
        grants = ",\n    ".join(SQL_SCHEMA + "." + capability for capability in CAPABILITIES)
        required = ", ".join("'" + capability + "'" for capability in CAPABILITIES)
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
        RAISE EXCEPTION 'refusing to adopt an existing backup inventory role';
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
       OR has_table_privilege('{ROLE}','{SQL_SCHEMA}.progress','SELECT,INSERT,UPDATE,DELETE,TRUNCATE,TRIGGER')
       OR EXISTS (SELECT FROM unnest(ARRAY[{required}]) AS capability(signature)
                  WHERE NOT COALESCE(has_function_privilege('{ROLE}', to_regprocedure('{SQL_SCHEMA}.' || capability.signature), 'EXECUTE'), false))
       OR {SQL_SCHEMA}.owner_v1() <> 'api' THEN
        RAISE EXCEPTION 'backup inventory standby role, capability or owner differs';
    END IF;
END
$standby$;
COMMIT;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--prepare-key", action="store_true")
    mode.add_argument("--provision", action="store_true")
    args = parser.parse_args()
    try:
        provision = InventoryProvision(json.loads(args.declaration.read_text()))
        if args.prepare_key:
            provision.prepare_backup_key()
        else:
            provision.require_backup_key(provision.get("secret", KEY_SECRET))
            provision.run()
    except ProvisionError as err:
        parser.exit(1, f"backup inventory provisioning stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup inventory provisioning received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
