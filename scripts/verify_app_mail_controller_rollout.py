"""Observe durable application mail progress across an independent Controller replacement."""

import argparse
import json
from pathlib import Path
import time

from scripts.apply_app_mail_reconcile_handoff import (
    API_WRITER_PATHS, CONTROLLER_PATHS, SCHEMA_ENTRYPOINT, check_leader, parse_release, verify_provider, verify_source,
)
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_app_mail_api_rollout import await_progress, controller_target
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload


def observe(provision, handoff, api_receipt, source, *, controller_receipt=None, before=None, wait_seconds=180):
    api_target = api_receipt["api"]
    previous_controller = api_receipt["controller"]
    persisted = api_receipt["database"]
    if (not matches(api_target["revision"], COMMIT) or not matches(api_target["image"], IMAGE)
            or any(api_target[key] != handoff["api"][key] for key in ("deployment", "container", "replicas"))
            or api_target["revision"] == handoff["api"]["revision"] or not api_receipt["settledAfterUnix"]
            or persisted["owner"] != "controller" or not persisted["activated"] or persisted["active"] < 1
            or persisted["confirmed"] != persisted["active"] or persisted["missing"] != 0):
        raise ProvisionError("API rollout has no verified application mail progress")
    if (not matches(previous_controller["revision"], COMMIT) or not matches(previous_controller["image"], IMAGE)
            or previous_controller["image"].split("@", 1)[0] != handoff["controller"]["image"].split("@", 1)[0]
            or any(previous_controller[key] != handoff["controller"][key] for key in ("deployment", "container", "replicas"))
            or source == previous_controller["revision"]):
        raise ProvisionError("API rollout does not identify the Controller baseline for replacement")

    target = controller_target(previous_controller, controller_receipt, source)
    api = verify_workload(provision, api_target)
    controller = verify_workload(provision, target)
    primary = provision.find_primary()
    api_rollback = checked_rollback(provision, "api", api_target)
    controller_rollback = checked_rollback(provision, "controller", target)
    verify_source(handoff["apiRollbackFloor"], api_rollback[0], API_WRITER_PATHS)
    # Subsequent additive schema changes are validated during the release, and
    # the durable mail checkpoint below verifies the live schema and owner.
    paths = tuple(path for path in CONTROLLER_PATHS if path not in SCHEMA_ENTRYPOINT)
    verify_source(handoff["controllerForwardFloor"], target["revision"], paths)
    verify_source(handoff["controllerRollbackFloor"], controller_rollback[0], paths)
    if before is None:
        if list(controller_rollback) != api_receipt["controllerRollback"]:
            raise ProvisionError("Controller rollback differs from the verified API rollout")
    elif (list(primary) != before["primary"] or api[0] != before["apiUID"] or api[1] != before["apiGeneration"]
            or [list(pod) for pod in api[2]] != before["apiPods"] or list(api_rollback) != before["apiRollback"]
            or controller[0] != before["controllerUID"] or controller[1] <= before["controllerGeneration"]
            or {pod[1] for pod in controller[2]} & {pod[1] for pod in before["controllerPods"]}
            or controller_rollback != (previous_controller["revision"], previous_controller["image"])):
        raise ProvisionError("Controller replacement, API, database or rollback differs from the observed baseline")

    settled_after = int(time.time()) + 1
    observed = await_progress(provision, primary[0], persisted["activated"], settled_after, wait_seconds)
    leader = check_leader(provision, target, controller[2], "controller")
    provider, _ = verify_provider(provision, primary[0], handoff["provider"])
    if (provision.find_primary() != primary or verify_workload(provision, api_target) != api
            or verify_workload(provision, target) != controller
            or checked_rollback(provision, "api", api_target) != api_rollback
            or checked_rollback(provision, "controller", target) != controller_rollback):
        raise ProvisionError("production evidence changed while verifying Controller recovery")
    return {"database": observed, "settledAfterUnix": settled_after, "primary": primary, "api": api_target,
            "apiUID": api[0], "apiGeneration": api[1], "apiPods": api[2], "apiRollback": api_rollback,
            "controller": target, "controllerUID": controller[0],
            "controllerGeneration": controller[1], "controllerPods": controller[2], "controllerLeader": leader,
            "controllerRollback": controller_rollback, "controllerReplaced": before is not None, "providerRuntime": provider}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "handoff", "api_rollout"):
        parser.add_argument(name, type=Path)
    parser.add_argument("source")
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--before", type=Path)
    args = parser.parse_args()
    if (args.before is None) != (args.receipt is None):
        parser.error("final observation requires both the baseline and the exact Controller artifact receipt")
    try:
        provision = Provision(json.loads(args.database.read_text()))
        outcome = observe(provision, parse_release(json.loads(args.handoff.read_text())),
                          json.loads(args.api_rollout.read_text()), args.source,
                          controller_receipt=json.loads(args.receipt.read_text()) if args.receipt else None,
                          before=json.loads(args.before.read_text()) if args.before else None)
        print(json.dumps(outcome, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"application mail Controller rollout stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "application mail Controller rollout received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
