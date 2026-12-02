"""Provision standby heartbeat retention and its dedicated audit-key projection."""

import argparse
import base64
import hmac
import json
from pathlib import Path
import re

from scripts.provision_observation_worker_database import Provision, ProvisionError, UID
from scripts.provision_quality_evidence_retention import worker_binding_sql


INSTALLER = Path("internal/observationstorage/heartbeat_retention.sql")
IDENTITY_SECRET = "fugue-fugue-platform-component-identity"
AUDIT_SECRET = "fugue-observation-heartbeat-audit"
SOURCE_UID = "fugue.pro/heartbeat-audit-source-uid"
KEY_CONTEXT = b"fugue/platform-consumer-heartbeat-audit/v1"
KEY_PREFIX = "FUGUE_PLATFORM_COMPONENT_IDENTITY_"


def derived_keyring(data):
    def read(name):
        return base64.b64decode(data.get(KEY_PREFIX + name, ""), validate=True).decode().strip()

    active, active_id = read("SIGNING_KEY"), read("SIGNING_KEY_ID")
    previous, previous_id = read("PREVIOUS_SIGNING_KEY"), read("PREVIOUS_SIGNING_KEY_ID")
    revoked = [key.strip() for key in re.split(r"[,;\n]", read("REVOKED_KEY_IDS")) if key.strip()]
    if not active or not active_id or bool(previous) != bool(previous_id) or active_id.lower() in {key.lower() for key in revoked}:
        raise ProvisionError("heartbeat audit source keyring is incomplete or revoked")

    def derive(key):
        return base64.urlsafe_b64encode(hmac.digest(key.encode(), KEY_CONTEXT, "sha256")).decode().rstrip("=") if key else ""

    document = json.dumps({
        "primaryKey": derive(active), "primaryKeyID": "heartbeat-audit:" + active_id,
        "previousKey": derive(previous), "previousKeyID": "heartbeat-audit:" + previous_id if previous_id else "",
        "revokedKeyIDs": ["heartbeat-audit:" + key for key in revoked],
    }, separators=(",", ":")).encode()
    if len(document) > 4096:
        raise ProvisionError("heartbeat audit keyring exceeds the worker size budget")
    return {"keys.json": base64.b64encode(document).decode()}


def project_keys(provision):
    source = provision.get("secret", IDENTITY_SECRET)
    metadata = source["metadata"]
    namespace = provision.config["namespace"]
    if (source.get("type") != "Opaque" or metadata.get("name") != IDENTITY_SECRET
            or metadata.get("namespace") != namespace or metadata.get("deletionTimestamp")
            or not re.fullmatch(UID, metadata.get("uid", ""))):
        raise ProvisionError("heartbeat audit key source does not match the production identity Secret")
    binding = {SOURCE_UID: metadata["uid"]}
    body = {"apiVersion": "v1", "kind": "Secret", "type": "Opaque",
            "metadata": {"namespace": namespace, "name": AUDIT_SECRET, "annotations": binding},
            "data": derived_keyring(source["data"])}
    existing = provision.get("secret", AUDIT_SECRET, optional=True)
    verb = "create"
    if existing:
        old = existing["metadata"]
        if (existing.get("type") != "Opaque" or old.get("deletionTimestamp")
                or old.get("annotations", {}).get(SOURCE_UID) != binding[SOURCE_UID]
                or set(existing["data"]) != {"keys.json"}):
            raise ProvisionError("existing heartbeat key projection has a different source")
        body["metadata"]["resourceVersion"] = old["resourceVersion"]
        verb = "replace"
    if provision.get("secret", IDENTITY_SECRET)["metadata"]["resourceVersion"] != metadata["resourceVersion"]:
        raise ProvisionError("heartbeat audit key source changed during projection")
    if existing and existing["data"] == body["data"]:
        return
    provision.kube(verb, "-f", "-", body=json.dumps(body))


def standby_sql(provision, secret_uid, installer):
    if installer.count("\nBEGIN;\n") != 1 or not installer.endswith("\nCOMMIT;\n"):
        raise ProvisionError("invalid heartbeat retention installer transaction")
    role = provision.config["role"]
    before, body = installer.removesuffix("\nCOMMIT;\n").split("\nBEGIN;\n", maxsplit=1)
    return f"""{before}
BEGIN;
{worker_binding_sql(provision, secret_uid)}
DO $heartbeat_role$
BEGIN
    IF EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
       WHERE n.nspname='public' AND c.relname IN ('fugue_audit_events','fugue_security_audit_chain_state')
       AND (has_any_column_privilege('{role}', c.oid, 'SELECT,INSERT,UPDATE,REFERENCES')
         OR has_table_privilege('{role}', c.oid, 'DELETE,TRUNCATE,TRIGGER'))) THEN
        RAISE EXCEPTION 'heartbeat worker has unsafe direct audit table privileges';
    END IF;
END
$heartbeat_role$;
{body}
GRANT USAGE ON SCHEMA fugue_observation_maintenance TO {role};
GRANT SELECT ON fugue_observation_maintenance.heartbeat_retention_worker_progress TO {role};
GRANT EXECUTE ON FUNCTION fugue_observation_maintenance.read_heartbeat_retention_v1(integer),
    fugue_observation_maintenance.finish_heartbeat_retention_v1(text,text[],integer,integer,boolean) TO {role};
COMMIT;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("--keys-only", action="store_true")
    args = parser.parse_args()
    try:
        provision = Provision(json.loads(args.database.read_text()))
        if not args.keys_only:
            primary = provision.find_primary()
            uid, _ = provision.credential(provision.get("secret", provision.config["secret"]))
            if provision.find_primary() != primary:
                raise ProvisionError("database primary changed before heartbeat retention install")
            provision.sql(primary[0], standby_sql(provision, uid, INSTALLER.read_text()))
        project_keys(provision)
        print("heartbeat audit verification projection reconciled; writer ownership unchanged")
    except ProvisionError as err:
        parser.exit(1, f"heartbeat retention provisioning refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "heartbeat retention provisioning refused on malformed evidence\n")


if __name__ == "__main__":
    main()
