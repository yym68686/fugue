"""Backfill backup-only credentials on the settled, exact API release."""

import argparse
import json
from pathlib import Path
import re

from scripts.provision_backup_inventory import InventoryProvision, KEY_FIELD, KEY_SECRET
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_writer_handoff import verify_workload
from scripts.verify_storage_audit_api_rollout import api_target


VARIABLE = "FUGUE_BACKUP_CREDENTIAL_ENCRYPTION_KEY"
BACKUP_ENV = {"name": VARIABLE, "valueFrom": {"secretKeyRef": {"name": KEY_SECRET, "key": KEY_FIELD}}}


def verify_api_key(template, workload):
    containers = [value for value in template["spec"]["containers"] if value["name"] == workload["container"]]
    if (len(containers) != 1 or [entry for entry in containers[0].get("env", [])
                                 if entry.get("name") == VARIABLE] != [BACKUP_ENV]):
        raise ProvisionError("admitted API workload lacks the exact backup key projection")


def observe_credentials(provision, primary):
    output = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT json_build_object('backends',count(*),
    'credentialBackends',count(*) FILTER (WHERE c.id IS NOT NULL OR b.credential_secret_id<>''),
    'outstanding',count(*) FILTER (WHERE (c.id IS NOT NULL OR b.credential_secret_id<>'') AND
        (c.id IS NULL OR c.tenant_id IS DISTINCT FROM b.tenant_id OR
         (b.credential_secret_id<>'' AND c.id<>b.credential_secret_id) OR c.worker_ciphertext='' OR
         c.worker_source_sha256<>encode(sha256(convert_to(c.ciphertext,'UTF8')),'hex'))))
FROM public.fugue_backup_backends b LEFT JOIN public.fugue_backup_backend_secrets c ON c.backend_id=b.id
WHERE b.provider='cloudflare-r2';
COMMIT;
""").splitlines()
    if len(output) != 2 or output[0] != "1":
        raise ProvisionError("backup credential migration did not observe the declared primary")
    return json.loads(output[1])


def finish(provision, intent, receipt):
    base = {"deployment": "fugue-fugue-api", "container": "api", "replicas": 2, "image": "ghcr.io/yym68686/fugue-api"}
    target = api_target({"api": base}, intent, receipt)
    primary = provision.find_primary()
    key = provision.get("secret", KEY_SECRET)
    provision.require_backup_key(key)
    live = verify_workload(provision, target, verify_template=verify_api_key)
    converted = 0
    for _ in range(16):
        result = observe_credentials(provision, primary)
        if result["outstanding"] == 0:
            break
        if verify_workload(provision, target, verify_template=verify_api_key) != live or provision.find_primary() != primary:
            raise ProvisionError("API or database changed during backup credential backfill")
        count = provision.kube("exec", live[2][0][0], "-c", "api", "--", "/usr/local/bin/fugue-api", "backfill-backup-credentials")
        if not re.fullmatch(r"[0-9]|1[0-9]|20", count):
            raise ProvisionError("API returned an invalid backup credential batch receipt")
        converted += int(count)
    result = observe_credentials(provision, primary)
    if (result["outstanding"] or provision.find_primary() != primary
            or verify_workload(provision, target, verify_template=verify_api_key) != live
            or provision.get("secret", KEY_SECRET)["metadata"]["uid"] != key["metadata"]["uid"]):
        raise ProvisionError("backup credential migration remains incomplete for the admitted workload")
    return {**result, "converted": converted, "apiRevision": target["revision"], "apiPods": live[2]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "api_intent", "api_receipt"):
        parser.add_argument(name, type=Path)
    args = parser.parse_args()
    try:
        provision = InventoryProvision(json.loads(args.database.read_text()))
        print(json.dumps(finish(provision, json.loads(args.api_intent.read_text()),
                                json.loads(args.api_receipt.read_text())), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup credentials migration stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup credentials migration received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
