"""Verify backup inventory survives independent worker replacement."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import time

from scripts.apply_backup_inventory_handoff import check_executors, observe, parse_declaration
from scripts.provision_backup_inventory import InventoryProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_inventory_worker import (
    COMPONENT, DIGEST, active_metrics, component_from_receipt, pod_proxy, verify_template,
)
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


def durable_progress(state):
    progress = state["progress"]
    if state["owner"] != "worker" or progress is None:
        raise ProvisionError("backup inventory has no active durable progress")
    transfer = datetime.fromisoformat(state["transferAt"])
    first = datetime.fromisoformat(progress["first_page_at"])
    last = datetime.fromisoformat(progress["last_page_at"])
    pages = progress["committed_pages"]
    if type(pages) is not int or pages < 1 or not transfer <= first <= last:
        raise ProvisionError("backup inventory durable progress is invalid")
    return transfer, first, last, pages


def recovery_targets(release, receipt, source):
    api = release["api"]
    image = receipt["immutableRef"]
    repository = api["image"].split("@", 1)[0]
    if (not matches(source, COMMIT) or receipt["apiVersion"] != "release.fugue.dev/v2"
            or receipt["kind"] != "ImmutableComponentArtifactReceipt" or receipt["component"] != "api"
            or not all(receipt[key] == source for key in ("sourceSha", "configSha", "ociRevision"))
            or not matches(receipt["topDigest"], DIGEST) or image != f"{repository}@{receipt['topDigest']}"):
        raise ProvisionError("backup inventory recovery API receipt does not match the selected release")
    if source == api["revision"] and image != api["image"]:
        raise ProvisionError("backup inventory recovery API receipt differs from the handoff release")
    return {**release, "api": {**api, "revision": source, "image": image}}


def observe_recovery(provision, release, handoff, worker, before=None, wait_seconds=990):
    admitted = {name: normalize_executor(saved) for name, saved in handoff["executors"].items()}
    if before is not None:
        # The replacement may improve worker code. Its predecessor is checked
        # independently against the exact workload admitted at handoff.
        executors = check_executors(provision, release, names=("api",))
        executors["worker"] = {
            "workload": verify_workload(provision, worker, verify_template=verify_template),
            "rollback": checked_rollback(provision, COMPONENT, worker, verify_template=verify_template),
        }
        if executors["worker"]["rollback"] != (release["worker"]["revision"], release["worker"]["image"]):
            raise ProvisionError("backup inventory replacement has a different rollback release")
    else:
        if any(worker[key] != value for key, value in release["worker"].items()):
            raise ProvisionError("backup inventory baseline receipt differs from the admitted worker")
        executors = check_executors(provision, release)
        if (executors["worker"] != admitted["worker"]
                or executors["worker"]["workload"] != verify_workload(provision, worker, verify_template=verify_template)):
            raise ProvisionError("backup inventory baseline is not the admitted image")

    primary = provision.find_primary()
    if list(primary) != handoff["database"]:
        raise ProvisionError("backup inventory recovery is using a different database primary")
    workload = executors["worker"]["workload"]
    baseline_state = handoff["state"]
    if before is not None:
        deployment, generation, pods = workload
        old_deployment, old_generation, old_pods = before["executors"]["worker"]["workload"]
        if (before["database"] != list(primary) or deployment != old_deployment or generation <= old_generation
                or pods[0][1] == old_pods[0][1]
                or before["api"] != release["api"]
                or normalize_executor(before["executors"]["api"]) != executors["api"]
                or normalize_executor(before["executors"]["worker"]) != admitted["worker"]
                or any(before["worker"][key] != value for key, value in release["worker"].items())):
            raise ProvisionError("backup inventory worker was not independently replaced")
        baseline_state = before["state"]
    if (baseline_state["transferAt"] != handoff["state"]["transferAt"]
            or baseline_state["progress"]["first_page_at"] != handoff["state"]["progress"]["first_page_at"]):
        raise ProvisionError("backup inventory recovery baseline has a different ownership epoch")

    state, committed = observe_worker_page(provision, primary, workload, baseline_state,
                                           require_new=before is not None, wait_seconds=wait_seconds)

    if (provision.find_primary() != primary
            or verify_workload(provision, worker, verify_template=verify_template) != workload
            or checked_rollback(provision, COMPONENT, worker, verify_template=verify_template) != executors["worker"]["rollback"]
            or check_executors(provision, release, names=("api",))["api"] != executors["api"]):
        raise ProvisionError("backup inventory workloads or database changed during recovery verification")
    return {"database": primary, "executors": executors, "state": state, "worker": worker, "api": release["api"],
            "workerReplaced": before is not None, "lastCommit": committed}


def observe_worker_page(provision, primary, workload, baseline, *, require_new, wait_seconds=990):
    transfer, first, last, pages = durable_progress(baseline)
    path = pod_proxy(provision, workload)
    deadline = time.monotonic() + wait_seconds
    while True:
        state = observe(provision, primary)
        current_transfer, current_first, current_last, current_pages = durable_progress(state)
        if current_transfer != transfer or current_first != first or current_last < last or current_pages < pages:
            raise ProvisionError("backup inventory progress regressed or ownership changed")
        threshold = max(int(transfer.timestamp()), int(current_last.timestamp()) - 3)
        try:
            committed = active_metrics(provision.kube("get", "--raw", path + "/metrics"), threshold, int(time.time()) + 3)
        except ProvisionError:
            committed = None
        if committed is not None and (not require_new or current_pages > pages and current_last > last):
            return state, committed
        if time.monotonic() >= deadline:
            raise ProvisionError("backup inventory worker did not commit a new successful page")
        time.sleep(5)


def normalize_executor(saved):
    deployment, generation, pods = saved["workload"]
    return {"workload": (deployment, generation, [tuple(pod) for pod in pods]), "rollback": tuple(saved["rollback"])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "declaration", "handoff", "receipt"):
        parser.add_argument(name, type=Path)
    parser.add_argument("source")
    parser.add_argument("--before", type=Path)
    parser.add_argument("--api-receipt", type=Path, required=True)
    parser.add_argument("--api-source", required=True)
    args = parser.parse_args()
    try:
        provision = InventoryProvision(json.loads(args.database.read_text()))
        release = parse_declaration(json.loads(args.declaration.read_text()))
        release = recovery_targets(release, json.loads(args.api_receipt.read_text()), args.api_source)
        handoff = json.loads(args.handoff.read_text())
        worker = component_from_receipt(json.loads(args.receipt.read_text()), args.source)
        before = json.loads(args.before.read_text()) if args.before else None
        print(json.dumps(observe_recovery(provision, release, handoff, worker, before), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup inventory recovery verification stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup inventory recovery verification received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
