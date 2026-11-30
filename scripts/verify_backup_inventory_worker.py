"""Observe the exact backup inventory worker and its backend progress."""

import argparse
import json
from pathlib import Path
import re
import time

from scripts.prepare_backup_inventory_credentials import BACKUP_ENV, observe_credentials
from scripts.provision_backup_inventory import InventoryProvision, KEY_SECRET, SECRET
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, NAME, matches, verify_workload


COMPONENT = "backup-inventory-worker"
DEPLOYMENT = "fugue-" + COMPONENT
REPOSITORY = "ghcr.io/yym68686/" + DEPLOYMENT
DIGEST = r"sha256:[a-f0-9]{64}"
DATABASE_ENV = {"name": "FUGUE_BACKUP_INVENTORY_DATABASE_URL",
                "valueFrom": {"secretKeyRef": {"name": SECRET, "key": "database-url"}}}


def component_from_receipt(receipt, source):
    image = receipt["immutableRef"]
    digests = [receipt[name] for name in ("topDigest", "platformManifestDigest", "configDigest")]
    if (receipt["apiVersion"] != "release.fugue.dev/v2" or receipt["kind"] != "ImmutableComponentArtifactReceipt"
            or receipt["component"] != COMPONENT or not matches(source, COMMIT) or not matches(image, IMAGE)
            or not all(receipt[name] == source for name in ("sourceSha", "configSha", "ociRevision"))
            or not all(matches(digest, DIGEST) for digest in digests)
            or image != f"{REPOSITORY}@{digests[0]}"):
        raise ProvisionError("backup inventory standby receipt does not match the exact release")
    return {"deployment": DEPLOYMENT, "container": COMPONENT, "replicas": 1, "revision": source, "image": image,
            "runtimeDigests": digests}


def verify_template(template, component):
    spec = template["spec"]
    if (spec.get("automountServiceAccountToken") is not False or spec.get("volumes") or spec.get("initContainers")
            or spec.get("ephemeralContainers") or spec.get("hostNetwork") or spec.get("hostPID")
            or spec.get("hostIPC") or len(spec["containers"]) != 1):
        raise ProvisionError("backup inventory worker has unrelated workload privileges")
    [container] = spec["containers"]
    if (container["env"] != [DATABASE_ENV, BACKUP_ENV, {"name": "GOMEMLIMIT", "value": "192MiB"}]
            or container.get("envFrom") or container.get("volumeMounts") or container.get("volumeDevices")
            or container.get("securityContext") != {"allowPrivilegeEscalation": False,
                "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}}
            or spec.get("securityContext", {}).get("runAsNonRoot") is not True):
        raise ProvisionError("backup inventory worker has unrelated credentials")
    if template.get("kind") == "Pod" and component and "runtimeDigests" in component:
        statuses = template["status"].get("containerStatuses", [])
        if (len(statuses) != 1 or statuses[0].get("name") != COMPONENT
                or statuses[0].get("imageID", "").rsplit("@", 1)[-1].removeprefix("containerd://")
                not in component["runtimeDigests"]):
            raise ProvisionError("backup inventory Pod is not running the admitted image")


def metric_samples(text, names):
    samples = []
    for name in names:
        values = re.findall(rf"(?m)^fugue_backup_inventory_{name} ([0-9]+)$", text)
        if len(values) != 1:
            raise ProvisionError("backup inventory worker did not publish a complete sample")
        samples.append(int(values[0]))
    return samples


def standby_metrics(text, backends, now):
    available, owns, written, verified, observed = metric_samples(text, (
        "store_available", "owns_execution", "last_commit_timestamp_seconds", "standby_backends",
        "last_standby_timestamp_seconds"))
    if available != 1 or owns != 0 or written or verified != backends or not 0 <= now - observed <= 90:
        raise ProvisionError("backup inventory worker did not confirm recent read-only standby")
    return observed


def active_metrics(text, after, now):
    available, owns, written = metric_samples(text, (
        "store_available", "owns_execution", "last_commit_timestamp_seconds"))
    if available != 1 or owns != 1 or not after <= written <= now:
        raise ProvisionError("backup inventory worker did not confirm an active checkpoint commit")
    return written


def pod_proxy(provision, workload):
    pod = workload[2][0][0]
    if not matches(pod, NAME):
        raise ProvisionError("invalid backup inventory Pod identity")
    path = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy"
    if provision.kube("get", "--raw", path + "/readyz") != "ok":
        raise ProvisionError("backup inventory Pod is not ready")
    return path


def require_api_owner(provision, primary):
    result = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT fugue_backup_inventory.owner_v1() WHERE NOT EXISTS (SELECT FROM fugue_backup_inventory.progress);
COMMIT;
""").splitlines()
    if result != ["1", "api"]:
        raise ProvisionError("API does not own backup inventory")


def verify_standby(provision, component):
    primary = provision.find_primary()
    require_api_owner(provision, primary)
    key = provision.get("secret", KEY_SECRET)
    provision.require_backup_key(key)
    credentials = observe_credentials(provision, primary)
    if credentials["outstanding"]:
        raise ProvisionError("backup inventory still needs migrated credentials")
    workload = verify_workload(provision, component, verify_template=verify_template)
    path = pod_proxy(provision, workload)
    deadline = time.monotonic() + 90
    while True:
        try:
            observed_at = standby_metrics(provision.kube("get", "--raw", path + "/metrics"),
                                          credentials["backends"], int(time.time()))
            break
        except ProvisionError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(5)
    require_api_owner(provision, primary)
    if (observe_credentials(provision, primary) != credentials or provision.find_primary() != primary
            or provision.get("secret", KEY_SECRET)["metadata"]["uid"] != key["metadata"]["uid"]
            or verify_workload(provision, component, verify_template=verify_template) != workload):
        raise ProvisionError("backup inventory deployment or database changed during standby verification")
    return {"worker": component, "pods": workload[2], "database": primary, "writer": "api",
            "standbyAt": observed_at, **credentials}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("receipt", type=Path, nargs="?")
    parser.add_argument("source", nargs="?")
    parser.add_argument("--require-api-owner", action="store_true")
    args = parser.parse_args()
    if (args.require_api_owner and (args.receipt or args.source)) or (
            not args.require_api_owner and not (args.receipt and args.source)):
        parser.error("use either --require-api-owner or the artifact receipt and source")
    try:
        provision = InventoryProvision(json.loads(args.database.read_text()))
        if args.require_api_owner:
            require_api_owner(provision, provision.find_primary())
            return
        expected = component_from_receipt(json.loads(args.receipt.read_text()), args.source)
        print(json.dumps(verify_standby(provision, expected), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup inventory standby verification stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup inventory standby verification received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
