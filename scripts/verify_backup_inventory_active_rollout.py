"""Verify a repeatable backup inventory worker rollout against live state."""

import argparse
import json
from pathlib import Path

from scripts.apply_backup_inventory_handoff import observe, parse_declaration
from scripts.prepare_backup_inventory_credentials import observe_credentials, verify_api_key
from scripts.provision_backup_inventory import InventoryProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_inventory_worker import COMPONENT, component_from_receipt, verify_template
from scripts.verify_backup_inventory_worker_recovery import (
    durable_progress, normalize_executor, observe_worker_page, recovery_targets,
)
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import verify_workload


def identity(target):
    return target["revision"], target["image"]


def executor(provision, component, target, template):
    return {"workload": verify_workload(provision, target, verify_template=template),
            "rollback": checked_rollback(provision, component, target, verify_template=template)}


def verify(provision, api, worker, previous, before=None):
    if before is None and worker != previous:
        raise ProvisionError("baseline worker artifact differs from the release predecessor")
    api_live = executor(provision, "api", api, verify_api_key)
    worker_live = executor(provision, COMPONENT, worker, verify_template)
    primary = provision.find_primary()
    state = observe(provision, primary)
    baseline = state
    if observe_credentials(provision, primary)["outstanding"]:
        raise ProvisionError("backup inventory still needs migrated credentials")
    if before is not None:
        old = normalize_executor(before["workerExecutor"])["workload"]
        running = worker_live["workload"]
        if (before["api"] != api or normalize_executor(before["apiExecutor"]) != api_live
                or before["database"] != list(primary) or before["worker"] != previous
                or worker["revision"] == previous["revision"] or worker_live["rollback"] != identity(previous)
                or running[0] != old[0] or running[1] <= old[1]
                or {uid for _, uid in running[2]} & {uid for _, uid in old[2]}):
            raise ProvisionError("worker was not independently replaced with its exact rollback target")
        baseline = before["state"]
        current, prior = durable_progress(state), durable_progress(baseline)
        if current[:2] != prior[:2] or current[2] < prior[2] or current[3] < prior[3]:
            raise ProvisionError("inventory epoch changed or durable progress regressed during rollout")
    state, committed = observe_worker_page(provision, primary, worker_live["workload"], baseline,
                                           require_new=before is not None)
    if (provision.find_primary() != primary or observe_credentials(provision, primary)["outstanding"]
            or executor(provision, "api", api, verify_api_key) != api_live
            or executor(provision, COMPONENT, worker, verify_template) != worker_live):
        raise ProvisionError("API, worker or database changed during the backup inventory witness")
    return {"api": api, "apiExecutor": api_live, "worker": worker, "workerExecutor": worker_live,
            "database": primary, "state": state, "lastCommit": committed}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "handoff", "worker_intent", "previous_receipt", "api_receipt", "receipt"):
        parser.add_argument(name, type=Path)
    parser.add_argument("api_source")
    parser.add_argument("source")
    parser.add_argument("--before", type=Path)
    args = parser.parse_args()
    try:
        def load(path):
            return json.loads(path.read_text())

        provision = InventoryProvision(load(args.database))
        handoff = parse_declaration(load(args.handoff))
        api = recovery_targets(handoff, load(args.api_receipt), args.api_source)["api"]
        intent = load(args.worker_intent)
        previous = component_from_receipt(load(args.previous_receipt), intent["expectedPreviousOciRevision"])
        if (intent["apiVersion"] != "release.fugue.dev/v2" or intent["kind"] != "ProductionComponentIntent"
                or intent["component"] != COMPONENT or intent["expectedPreviousPresent"] is not True
                or previous["runtimeDigests"][0] != intent["expectedPreviousImageDigest"]):
            raise ProvisionError("active inventory requires the pinned predecessor image")
        worker = component_from_receipt(load(args.receipt), args.source)
        before = load(args.before) if args.before else None
        print(json.dumps(verify(provision, api, worker, previous, before), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup inventory active rollout observation stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup inventory active rollout observation received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
