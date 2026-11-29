"""Verify the autonomous TLS issuer through replacement of both API Pods."""

import argparse
import json
from pathlib import Path
import time

from scripts.apply_tls_issuer_handoff import verify_api, verify_worker_rollback
from scripts.provision_observation_worker_database import ProvisionError
from scripts.provision_tls_issuer import TLSProvision
from scripts.verify_observation_writer_handoff import verify_workload
from scripts.verify_storage_audit_api_rollout import api_target
from scripts.verify_tls_issuer import observe_owner, observe_release


def observe(provision, declaration, handoff, intent, receipt=None, before=None):
    worker, rollback = handoff["worker"], handoff["workerRollback"]
    if (handoff["writerTransferred"] is not True or handoff["activePassObserved"] is not True
            or not handoff["fenced"] or worker["revision"] != declaration["workerRevision"]
            or rollback["revision"] != declaration["rollbackRevision"]):
        raise ProvisionError("TLS handoff evidence does not match the active release declaration")

    release = verify_api(provision, declaration["apiFloor"])
    base = {"deployment": "fugue-fugue-api", "container": "api", "replicas": 2,
            "image": release["image"]}
    target = api_target({"api": base}, intent, receipt)
    if any(target[key] != release[key] for key in ("image", "revision")):
        raise ProvisionError("running API is outside the declared cleanup rollout")
    serving = verify_workload(provision, target)
    verified_at = int(time.time())
    primary = provision.find_primary()
    persisted = observe_owner(provision, primary)
    if (persisted["owner"] != "worker" or not persisted["fenced"]
            or persisted["transferUnix"] != handoff["transferUnix"]):
        raise ProvisionError("TLS ownership changed since the issuer handoff")
    if before is not None:
        previous = api_target({"api": base}, intent, None)
        if (list(primary) != before["primary"] or serving[0] != before["apiDeploymentUID"]
                or serving[1] <= before["apiGeneration"]
                or any(release["rollback"][key] != previous[key] for key in ("image", "revision"))
                or {uid for _, uid in before["apiPods"]} & {uid for _, uid in serving[2]}):
            raise ProvisionError("TLS cleanup did not replace both API Pods with the admitted rollback")

    verify_worker_rollback(provision, worker, rollback)
    after = handoff["transferUnix"] if before is None else max(verified_at, before["lastActivePass"])
    active = observe_release(provision, worker, expected_owner="worker", after=after)
    if before is not None and [list(pod) for pod in active["pods"]] != before["pods"]:
        raise ProvisionError("TLS issuer Pod changed during the API rollout")
    if (verify_workload(provision, target) != serving or verify_api(provision, declaration["apiFloor"]) != release
            or provision.find_primary() != primary or any(active[key] != value for key, value in persisted.items())):
        raise ProvisionError("API, issuer policy or database changed during TLS continuity verification")
    return {**active, "primary": primary, "apiDeploymentUID": serving[0], "apiGeneration": serving[1],
            "apiPods": serving[2], "apiVerifiedAt": verified_at, "api": target, "apiRollback": release["rollback"]}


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
        provision = TLSProvision(json.loads(args.database.read_text()))
        evidence = observe(provision, json.loads(args.declaration.read_text()), json.loads(args.handoff.read_text()),
                           json.loads(args.api_intent.read_text()),
                           json.loads(args.api_receipt.read_text()) if args.api_receipt else None,
                           json.loads(args.before.read_text()) if args.before else None)
        print(json.dumps(evidence, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"TLS API rollout observation stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "TLS API rollout observation received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
