"""Observe persisted import ownership before and after replacing the worker."""

import argparse
import json
from pathlib import Path
import time

from scripts.apply_database_import_handoff import read_active_boundary, wait_for_active_poll
from scripts.provision_database_import_worker import ImportProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_database_import_standby import component_from_receipt, verify_template
from scripts.verify_observation_writer_handoff import verify_workload


def observe(provision, worker, handoff, before=None):
    primary = provision.find_primary()
    deployment, generation, pods = verify_workload(provision, worker, verify_template=verify_template)
    verified_at = int(time.time())
    state = read_active_boundary(provision, primary)
    if (state is None or handoff["writerTransferred"] is not True
            or any(state[k] != handoff[k] for k in ("owner", "fenced", "transferUnix"))):
        raise ProvisionError("the durable import owner does not match its transfer receipt")
    if before is None and worker != handoff["worker"]:
        raise ProvisionError("the import worker baseline differs from its transfer receipt")
    if before is not None and (list(primary) != before["primary"] or deployment != before["deploymentUID"]
                               or generation <= before["generation"] or pods[0][1] == before["workerPodUID"]):
        raise ProvisionError("the worker Pod was not replaced independently on the same primary")

    cutoff = verified_at if before is None else max(verified_at, before["lastQueuePoll"])
    progress = wait_for_active_poll(provision, worker, primary, state, after_poll=cutoff)
    if progress["workerPodUID"] != pods[0][1]:
        raise ProvisionError("the import worker changed while observing a fresh poll")
    if before is not None and any(progress["workerRollback"][k] != before["worker"][k] for k in ("revision", "image")):
        raise ProvisionError("the import worker rollback does not use its verified predecessor")
    return {**progress, "primary": primary, "deploymentUID": deployment, "generation": generation,
            "verifiedAt": verified_at, "workerReplaced": before is not None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "handoff", "receipt"):
        parser.add_argument(name, type=Path)
    parser.add_argument("source")
    parser.add_argument("--before", type=Path)
    args = parser.parse_args()
    try:
        provision = ImportProvision(json.loads(args.database.read_text()))
        handoff = json.loads(args.handoff.read_text())
        worker = component_from_receipt(json.loads(args.receipt.read_text()), args.source)
        before = json.loads(args.before.read_text()) if args.before else None
        print(json.dumps(observe(provision, worker, handoff, before), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"database import worker rollout observation stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "database import worker rollout received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
