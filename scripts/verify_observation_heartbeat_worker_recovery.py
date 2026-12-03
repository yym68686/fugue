"""Prove that a replacement Observation Worker resumes signed heartbeat retention."""

import argparse
import json
from pathlib import Path

from scripts.apply_observation_heartbeat_retention_handoff import eligible, read_progress, wait_progress
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import verify_workload


def capture(provision, intent, repo, *, failed_worker=None):
    primary = provision.find_primary()
    progress = read_progress(provision, primary[0])
    if not eligible(progress):
        raise ProvisionError("heartbeat retention owner or fence is unavailable before the worker rollout")
    if progress["owner"] == "api":
        if failed_worker is not None:
            raise ProvisionError("recovery must preserve the established heartbeat retention Worker owner")
        return {"owner": "api"}
    worker = {"deployment": "fugue-observation-worker", "container": "observation-worker", "replicas": 1,
              "revision": intent["expectedPreviousOciRevision"], "image": repo + "@" + intent["expectedPreviousImageDigest"]}
    checked_rollback(provision, "observation-worker", worker)
    active = failed_worker or worker
    live = verify_workload(provision, active)
    return {"owner": "worker", "database": list(primary), "worker": active, "live": list(live), "progress": progress,
            "rollback": [worker["revision"], worker["image"]]}


def verify(provision, baseline, receipt):
    if baseline["owner"] == "api" and receipt["owner"] == "api":
        return {"owner": "api"}
    if baseline["owner"] != "worker" or receipt["owner"] != "worker":
        raise ProvisionError("heartbeat retention ownership changed during a worker rollout")
    prior = baseline["progress"]
    worker = receipt["worker"]
    live = verify_workload(provision, worker)
    primary = provision.find_primary()
    if (list(primary) != baseline["database"] or list(primary) != receipt["database"]
            or live[0] != baseline["live"][0] or live[0] != receipt["deploymentUID"]
            or live[1] <= baseline["live"][1] or live[1] != receipt["generation"]
            or {uid for _, uid in live[2]} & {uid for _, uid in baseline["live"][2]}
            or [list(pod) for pod in live[2]] != receipt["pods"]):
        raise ProvisionError("exact worker replacement or database continuity was not observed")
    previous = tuple(baseline.get("rollback", (baseline["worker"]["revision"], baseline["worker"]["image"])))
    if tuple(receipt["rollback"]) != previous or checked_rollback(provision, "observation-worker", worker) != previous:
        raise ProvisionError("worker rollback artifact differs from the previous writer")

    # Begin after the replacement is ready and all of the predecessor Pods
    # have exited, so an earlier commit cannot satisfy the recovery check.
    observed = read_progress(provision, primary[0])
    if (observed["owner"] != "worker" or not eligible(observed) or observed["transferAt"] != prior["transferAt"]
            or observed["completedPasses"] < max(prior["completedPasses"], receipt["completedPasses"])
            or observed["integrityFailures"] != prior["integrityFailures"]):
        raise ProvisionError("worker did not inherit durable heartbeat retention progress")
    after = wait_progress(provision, primary, observed, 90)
    if verify_workload(provision, worker) != live:
        raise ProvisionError("replacement worker changed during heartbeat retention recovery observation")
    return {"owner": "worker", "before": baseline, "replacement": receipt, "after": after}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    subparsers = parser.add_subparsers(dest="command", required=True)
    before = subparsers.add_parser("capture")
    before.add_argument("intent", type=Path)
    before.add_argument("registry", type=Path)
    after = subparsers.add_parser("verify")
    after.add_argument("before", type=Path)
    after.add_argument("receipt", type=Path)
    args = parser.parse_args()
    try:
        provision = Provision(json.loads(args.database.read_text()))
        if args.command == "capture":
            registry = json.loads(args.registry.read_text())
            registration, = [row for row in registry["components"] if row["id"] == "observation-worker"]
            result = capture(provision, json.loads(args.intent.read_text()), registration["artifact"]["repository"])
        else:
            result = verify(provision, json.loads(args.before.read_text()), json.loads(args.receipt.read_text()))
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"signed heartbeat retention recovery observation stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "signed heartbeat retention recovery observation received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
