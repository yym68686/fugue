"""Verify the active inventory worker advances through an independent API rollout."""

import argparse
import json
from pathlib import Path

from scripts.apply_backup_inventory_handoff import API_PATHS, observe, parse_declaration, require_compatible_api_launcher
from scripts.apply_quality_evidence_retention_handoff import check_source
from scripts.prepare_backup_inventory_credentials import observe_credentials, verify_api_key
from scripts.provision_backup_inventory import InventoryProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_inventory_worker import COMPONENT, verify_template
from scripts.verify_backup_inventory_worker_recovery import durable_progress, normalize_executor, observe_worker_page
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import verify_workload
from scripts.verify_storage_audit_api_rollout import api_target


def check_api_predecessor(release, recovery, revision):
    # The proved worker release changes shared scan code. Later API releases
    # can include it, as long as they retain that exact ownership boundary.
    try:
        check_source(release["apiFloor"], revision, API_PATHS)
    except ProvisionError:
        check_source(recovery["worker"]["revision"], revision, API_PATHS)
    require_compatible_api_launcher(revision)


def verify(provision, release, recovery, intent, receipt=None, before=None):
    if recovery["workerReplaced"] is not True:
        raise ProvisionError("backup inventory independent worker recovery is unverified")
    worker = recovery["worker"]
    worker_live = verify_workload(provision, worker, verify_template=verify_template)
    worker_lkg = checked_rollback(provision, COMPONENT, worker, verify_template=verify_template)
    expected_worker = normalize_executor(recovery["executors"]["worker"])
    if (worker_live != expected_worker["workload"] or worker_lkg != expected_worker["rollback"]
            or worker_lkg != (release["worker"]["revision"], release["worker"]["image"])):
        raise ProvisionError("API rollout would use an unverified inventory worker or rollback")
    previous = api_target(release, intent, None)
    target = api_target(release, intent, receipt)
    serving = verify_workload(provision, target, verify_template=verify_api_key)
    rollback = checked_rollback(provision, "api", target, verify_template=verify_api_key)
    primary = provision.find_primary()
    baseline = observe(provision, primary)
    progress = durable_progress(baseline)
    recovered = durable_progress(recovery["state"])
    if (list(primary) != recovery["database"] or progress[:2] != recovered[:2]
            or progress[2] < recovered[2] or progress[3] < recovered[3]
            or observe_credentials(provision, primary)["outstanding"]):
        raise ProvisionError("API rollout would use a different inventory epoch or stale credentials")
    if before is None:
        for revision in (previous["revision"], rollback[0]):
            check_api_predecessor(release, recovery, revision)
    else:
        old = normalize_executor(before["api"])["workload"]
        if (before["database"] != list(primary) or before["worker"] != worker or serving[0] != old[0]
                or serving[1] <= old[1] or {uid for _, uid in serving[2]} & {uid for _, uid in old[2]}
                or rollback != (previous["revision"], previous["image"]) or progress[:2] != durable_progress(before["state"])[:2]):
            raise ProvisionError("both API Pods must be replaced with the compatible rollback target")
    state, committed = observe_worker_page(provision, primary, worker_live, baseline, require_new=before is not None)
    if (provision.find_primary() != primary or observe_credentials(provision, primary)["outstanding"]
            or verify_workload(provision, target, verify_template=verify_api_key) != serving
            or checked_rollback(provision, "api", target, verify_template=verify_api_key) != rollback
            or verify_workload(provision, worker, verify_template=verify_template) != worker_live
            or checked_rollback(provision, COMPONENT, worker, verify_template=verify_template) != worker_lkg):
        raise ProvisionError("backup inventory or the API changed during rollout verification")
    return {"api": {"workload": serving, "rollback": rollback}, "apiTarget": target, "database": primary,
            "state": state, "lastCommit": committed, "worker": worker, "workerPods": worker_live[2]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "handoff", "recovery", "api_intent"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--api-receipt", type=Path)
    parser.add_argument("--before", type=Path)
    args = parser.parse_args()
    if (args.before is None) != (args.api_receipt is None):
        parser.error("the final observation requires both the API receipt and baseline")
    try:
        provision = InventoryProvision(json.loads(args.database.read_text()))
        release = parse_declaration(json.loads(args.handoff.read_text()))
        recovery = json.loads(args.recovery.read_text())
        receipt = json.loads(args.api_receipt.read_text()) if args.api_receipt else None
        before = json.loads(args.before.read_text()) if args.before else None
        print(json.dumps(verify(provision, release, recovery, json.loads(args.api_intent.read_text()), receipt, before), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup inventory API rollout observation stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup inventory API rollout observation received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
