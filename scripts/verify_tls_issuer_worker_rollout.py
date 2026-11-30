"""Verify TLS issuance through replacement of its own worker Pod."""

import argparse
import json
from pathlib import Path
import time

from scripts.apply_tls_issuer_handoff import verify_api, verify_worker_rollback
from scripts.provision_observation_worker_database import ProvisionError
from scripts.provision_tls_issuer import TLSProvision
from scripts.verify_observation_writer_handoff import verify_workload
from scripts.verify_tls_issuer import component_from_receipt, observe_owner, observe_release, verify_template


def observe(provision, declaration, handoff, worker, before=None, predecessor=None):
    if (handoff["writerTransferred"] is not True or handoff["activePassObserved"] is not True
            or handoff["worker"]["revision"] != declaration["workerRevision"]
            or handoff["workerRollback"]["revision"] != declaration["rollbackRevision"]):
        raise ProvisionError("TLS issuer handoff does not match the recovery declaration")
    primary = provision.find_primary()
    state = observe_owner(provision, primary)
    if state["owner"] != "worker" or not state["fenced"] or state["transferUnix"] != handoff["transferUnix"]:
        raise ProvisionError("TLS issuer recovery would use a different persisted owner or policy")
    deployment, generation, pods = verify_workload(provision, worker, verify_template=verify_template)
    api = verify_api(provision, declaration["apiFloor"])
    if before is None:
        if predecessor is None:
            if worker != handoff["worker"]:
                raise ProvisionError("TLS issuer baseline differs from the verified handoff")
            rollback = handoff["workerRollback"]
        else:
            if (predecessor["workerReplaced"] is not True or predecessor["worker"] != worker
                    or predecessor["deploymentUID"] != deployment or predecessor["deploymentGeneration"] != generation
                    or predecessor["pods"] != [list(pod) for pod in pods]
                    or predecessor["transferUnix"] != state["transferUnix"]):
                raise ProvisionError("TLS issuer baseline differs from the previous verified replacement")
            rollback = predecessor["workerRollback"]
        after = max(int(time.time()), state["transferUnix"])
    else:
        if (list(primary) != before["primary"] or deployment != before["deploymentUID"]
                or generation <= before["deploymentGeneration"] or pods[0][1] == before["pods"][0][1]
                or any(state[key] != before[key] for key in ("transferUnix", "policyGeneration"))
                or api["pods"] != [tuple(pod) for pod in before["api"]["pods"]]
                or any(api[key] != before["api"][key] for key in ("image", "revision", "rollback"))):
            raise ProvisionError("TLS issuer Pod was not independently replaced on the same database")
        rollback = before["worker"]
        after = max(int(time.time()), before["lastActivePass"])
    verify_worker_rollback(provision, worker, rollback)
    observed = observe_release(provision, worker, expected_owner="worker", after=after)
    if (observed["pods"] != pods or any(observed[key] != value for key, value in state.items())
            or provision.find_primary() != primary or verify_api(provision, declaration["apiFloor"]) != api):
        raise ProvisionError("TLS issuer or its API consumer changed during recovery verification")
    verify_worker_rollback(provision, worker, rollback)
    return {**observed, "primary": primary, "deploymentUID": deployment, "deploymentGeneration": generation,
            "api": api, "workerRollback": rollback, "workerReplaced": before is not None}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "declaration", "handoff", "receipt"):
        parser.add_argument(name, type=Path)
    parser.add_argument("source")
    observation = parser.add_mutually_exclusive_group()
    observation.add_argument("--before", type=Path)
    observation.add_argument("--predecessor", type=Path)
    args = parser.parse_args()
    try:
        provision = TLSProvision(json.loads(args.database.read_text()))
        declaration = json.loads(args.declaration.read_text())
        handoff = json.loads(args.handoff.read_text())
        worker = component_from_receipt(json.loads(args.receipt.read_text()), args.source)
        before = json.loads(args.before.read_text()) if args.before else None
        predecessor = json.loads(args.predecessor.read_text()) if args.predecessor else None
        print(json.dumps(observe(provision, declaration, handoff, worker, before, predecessor), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"TLS issuer worker rollout stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "TLS issuer worker rollout received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
