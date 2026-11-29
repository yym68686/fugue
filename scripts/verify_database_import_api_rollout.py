"""Observe a fenced database import worker before and after the API cleanup."""

import argparse
import json
from pathlib import Path
import time

from scripts.apply_database_import_handoff import read_active_boundary, wait_for_active_poll
from scripts.observe_database_import_handoff import RUNTIMES, schema_replay_compatible
from scripts.provision_database_import_worker import ImportProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import verify_workload
from scripts.verify_storage_audit_api_rollout import api_target


def observe(provision, handoff, floor, intent, receipt=None, before=None):
    deployment, container, replicas = RUNTIMES["api"]
    api_workload = {"deployment": deployment, "container": container, "replicas": replicas,
                    "image": "ghcr.io/yym68686/fugue-api"}
    target = api_target({"api": api_workload}, intent, receipt)
    if receipt and target["image"].rsplit("@", 1)[-1] != receipt["topDigest"]:
        raise ProvisionError("API artifact receipt has an inconsistent digest")
    serving = verify_workload(provision, target)
    verified_at = int(time.time())
    rollback_revision, rollback_image = checked_rollback(provision, "api", target)
    if not all(schema_replay_compatible(floor, revision) for revision in (target["revision"], rollback_revision)):
        raise ProvisionError("API or its rollback predates fenced import schema compatibility")

    primary = provision.find_primary()
    state = read_active_boundary(provision, primary)
    if (handoff["writerTransferred"] is not True or state is None
            or state["transferUnix"] != handoff["transferUnix"]):
        raise ProvisionError("database import ownership disagrees with the completed handoff")
    if before is not None:
        previous_api = api_target({"api": api_workload}, intent, None)
        if (list(primary) != before["primary"] or serving[0] != before["apiDeploymentUID"]
                or serving[1] <= before["apiGeneration"]
                or (rollback_revision, rollback_image) != (previous_api["revision"], previous_api["image"])
                or {uid for _, uid in before["apiPods"]} & {uid for _, uid in serving[2]}):
            raise ProvisionError("the API rollout, primary or rollback disagrees with the baseline")

    after_poll = handoff["lastQueuePoll"] if before is None else max(before["lastQueuePoll"], verified_at)
    evidence = wait_for_active_poll(provision, handoff["worker"], primary, state, after_poll=after_poll)
    if before is not None and any(evidence[key] != before[key] for key in ("workerPodUID", "workerRollback")):
        raise ProvisionError("the import worker or its rollback changed during the API rollout")
    if verify_workload(provision, target) != serving:
        raise ProvisionError("the API changed during import continuity verification")
    return {**evidence, "primary": primary, "apiDeploymentUID": serving[0], "apiGeneration": serving[1],
            "apiVerifiedAt": verified_at,
            "apiPods": serving[2], "api": target, "apiRollback": {"revision": rollback_revision, "image": rollback_image}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "declaration", "handoff", "api_intent"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--api-receipt", type=Path)
    parser.add_argument("--before", type=Path)
    args = parser.parse_args()
    if (args.before is None) != (args.api_receipt is None):
        parser.error("final observation requires a baseline and an immutable API artifact receipt")
    try:
        provision = ImportProvision(json.loads(args.database.read_text()))
        declaration = json.loads(args.declaration.read_text())
        handoff = json.loads(args.handoff.read_text())
        if (handoff["worker"]["revision"] != declaration["workerRevision"]
                or handoff["workerRollback"]["revision"] != declaration["workerRollback"]):
            raise ProvisionError("handoff receipt disagrees with the declared worker revisions")
        evidence = observe(provision, handoff, declaration["schemaReplayFloor"],
                           json.loads(args.api_intent.read_text()),
                           json.loads(args.api_receipt.read_text()) if args.api_receipt else None,
                           json.loads(args.before.read_text()) if args.before else None)
        print(json.dumps(evidence, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"database import API cleanup observation stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "database import API cleanup received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
