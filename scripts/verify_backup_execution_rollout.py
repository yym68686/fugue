"""Witness a backup execution worker rollout without mutating production."""

import argparse
from datetime import datetime, timezone
import json
from pathlib import Path
import time

from scripts.apply_backup_execution_handoff import COMPONENT, observe, verify_worker_template
from scripts.prepare_backup_inventory_credentials import verify_api_key
from scripts.provision_backup_execution import ExecutionProvision
from scripts.provision_observation_worker_database import NAME, UID, ProvisionError
from scripts.verify_observation_rollback_floor import DIGEST, checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


TARGETS = {
    "api": ("fugue-fugue-api", "api", 2, "fugue-api"),
    COMPONENT: ("fugue-" + COMPONENT, COMPONENT, 1, "fugue-" + COMPONENT),
}


def artifact(receipt, component, revision):
    deployment, container, replicas, repository = TARGETS[component]
    digests = [receipt[key] for key in ("topDigest", "platformManifestDigest", "configDigest")]
    image = receipt["immutableRef"]
    if (receipt["apiVersion"] != "release.fugue.dev/v2" or receipt["kind"] != "ImmutableComponentArtifactReceipt"
            or receipt["component"] != component or not matches(revision, COMMIT)
            or any(receipt[key] != revision for key in ("sourceSha", "configSha", "ociRevision"))
            or not all(matches(digest, DIGEST) for digest in digests)
            or image != f"ghcr.io/yym68686/{repository}@{digests[0]}"):
        raise ProvisionError(f"artifact does not identify the admitted {component} image")
    return {"deployment": deployment, "container": container, "replicas": replicas, "revision": revision,
            "image": image, "runtimeDigests": digests}


def executor(provision, component, target, verify_template):
    def verify_running(template, expected):
        verify_template(template, expected)
        if template.get("kind") == "Pod":
            image = [status.get("imageID", "") for status in template["status"]["containerStatuses"]
                     if status.get("name") == expected["container"]]
            if len(image) != 1 or image[0].rsplit("@", 1)[-1].removeprefix("containerd://") not in expected["runtimeDigests"]:
                raise ProvisionError(f"{component} Pod is not running the admitted image")

    uid, generation, pods = verify_workload(provision, target, verify_template=verify_running)
    rollback = checked_rollback(provision, component, target, verify_template=verify_template)
    if component == COMPONENT:
        pod, _ = pods[0]
        if not matches(pod, NAME):
            raise ProvisionError("backup execution Pod name is invalid")
        path = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy/readyz"
        if provision.kube("get", "--raw", path) != "ok":
            raise ProvisionError("backup execution worker readiness endpoint failed")
    return {"revision": target["revision"], "image": target["image"], "uid": uid, "generation": generation,
            "pods": [list(pod) for pod in pods], "rollback": list(rollback)}


def timestamp(text):
    value = datetime.fromisoformat(text)
    if value.utcoffset() is None:
        raise ProvisionError("backup execution evidence has an unqualified timestamp")
    return value


def durable_owner(state):
    if state["owner"] != "worker":
        raise ProvisionError("backup execution ownership is not assigned to the worker")
    return timestamp(state["transferredAt"])


def committed_scan(state, workload, epoch, after):
    if not state["scanAfterTransfer"] or state["scanAt"] is None:
        return False
    scanned = timestamp(state["scanAt"])
    if (not matches(state["scanPod"], UID) or scanned < epoch or scanned > datetime.now(timezone.utc)):
        raise ProvisionError("backup execution scan evidence is invalid")
    return (after is None or scanned > after) and any(uid == state["scanPod"] for _, uid in workload["pods"])


def verify_maintenance_template(template, _target):
    switches = [item for item in template["spec"]["containers"][0]["env"]
                if item["name"] == "FUGUE_BACKUP_MAINTENANCE_CAPABILITIES"]
    if switches != [{"name": "FUGUE_BACKUP_MAINTENANCE_CAPABILITIES", "value": "true"}]:
        raise ProvisionError("worker template lacks the backup maintenance capability switch")


def verify(provision, api, worker, previous, before=None, *, seconds=180,
           maintenance_standby=False, maintenance_rollback=False):
    if maintenance_rollback and not maintenance_standby:
        raise ProvisionError("a maintenance rollback release requires standby ownership")
    if maintenance_rollback and before is None:
        # The baseline's older rollback can lack maintenance. Verify its live
        # template now, and verify that exact revision's rollback template after.
        verify_workload(provision, previous, verify_template=verify_maintenance_template)

    def worker_template(template, target):
        verify_worker_template(template, target)
        if maintenance_standby and worker != previous and (target == worker or maintenance_rollback):
            verify_maintenance_template(template, target)

    current_api = executor(provision, "api", api, verify_api_key)
    current_worker = executor(provision, COMPONENT, worker, worker_template)
    primary = list(provision.find_primary())
    observed = observe(provision, primary)
    epoch = durable_owner(observed)
    if provision.enabled_state() != "worker":
        raise ProvisionError("backup execution database capability is unavailable")
    if maintenance_standby and provision.maintenance_owner(primary) != "api":
        raise ProvisionError("backup maintenance standby requires API ownership")
    after = None
    if before is None:
        if worker != previous:
            raise ProvisionError("baseline worker differs from the pinned predecessor")
    else:
        old = before["worker"]
        old_identity = [previous["revision"], previous["image"]]
        if (before["schema"] != "fugue.backup-execution-worker-rollout/v1"
                or (maintenance_standby and before.get("maintenanceOwner") != "api")
                or before["api"] != current_api or before["database"] != primary
                or [old["revision"], old["image"]] != old_identity
                or worker["revision"] == old["revision"] or current_worker["rollback"] != old_identity
                or current_worker["uid"] != old["uid"] or current_worker["generation"] <= old["generation"]
                or {uid for _, uid in current_worker["pods"]} & {uid for _, uid in old["pods"]}):
            raise ProvisionError("worker rollout did not preserve its API, database and rollback target")
        baseline = before["state"]
        if durable_owner(baseline) != epoch or not committed_scan(baseline, old, epoch, None):
            raise ProvisionError("worker rollout changed the ownership epoch or lacks a baseline scan")
        after = timestamp(baseline["scanAt"])

    deadline = time.monotonic() + seconds
    while not committed_scan(observed, current_worker, epoch, after):
        if time.monotonic() >= deadline:
            raise ProvisionError("the pinned worker Pod did not commit a queue scan")
        time.sleep(4)
        if list(provision.find_primary()) != primary:
            raise ProvisionError("database primary changed during the worker rollout witness")
        observed = observe(provision, primary)
        if durable_owner(observed) != epoch:
            raise ProvisionError("backup execution ownership changed while observing the rollout")

    if (list(provision.find_primary()) != primary or provision.enabled_state() != "worker"
            or (maintenance_standby and provision.maintenance_owner(primary) != "api")
            or executor(provision, "api", api, verify_api_key) != current_api
            or executor(provision, COMPONENT, worker, worker_template) != current_worker):
        raise ProvisionError("API, worker or database changed during the worker rollout witness")
    result = {"schema": "fugue.backup-execution-worker-rollout/v1", "api": current_api,
              "worker": current_worker, "database": primary, "state": observed}
    if maintenance_standby:
        result["maintenanceOwner"] = "api"
    if maintenance_rollback and before is not None:
        result["maintenanceRollback"] = current_worker["rollback"]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "intent", "api_receipt", "predecessor_receipt", "worker_receipt"):
        parser.add_argument(name, type=Path)
    parser.add_argument("api_revision")
    parser.add_argument("worker_revision")
    parser.add_argument("--before", type=Path)
    parser.add_argument("--maintenance-standby", action="store_true")
    parser.add_argument("--maintenance-rollback", action="store_true")
    args = parser.parse_args()
    try:
        def load(path):
            return json.loads(path.read_text())

        intent = load(args.intent)
        revision = intent["expectedPreviousOciRevision"]
        previous = artifact(load(args.predecessor_receipt), COMPONENT, revision)
        if (intent["apiVersion"] != "release.fugue.dev/v2" or intent["kind"] != "ProductionComponentIntent"
                or intent["component"] != COMPONENT or intent["expectedPreviousPresent"] is not True
                or intent["expectedPreviousConfigSha"] != revision or intent["expectedPreviousManifestSha"] != revision
                or intent["expectedPreviousImageDigest"] != previous["runtimeDigests"][0]):
            raise ProvisionError("rollout does not pin the predecessor configuration and image")
        result = verify(ExecutionProvision(load(args.database)), artifact(load(args.api_receipt), "api", args.api_revision),
                        artifact(load(args.worker_receipt), COMPONENT, args.worker_revision), previous,
                        load(args.before) if args.before else None, maintenance_standby=args.maintenance_standby,
                        maintenance_rollback=args.maintenance_rollback)
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup execution rollout observation stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup execution rollout received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
