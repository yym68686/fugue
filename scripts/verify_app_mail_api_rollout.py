"""Observe durable application mail progress across replacement of the API Pods."""

import argparse
import json
from pathlib import Path
import time

from scripts.apply_app_mail_reconcile_handoff import (
    API_WRITER_PATHS, CONTROLLER_PATHS, SCHEMA_ENTRYPOINT, check_leader, parse_release, read_progress,
    verify_provider, verify_source,
)
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload
from scripts.verify_storage_audit_api_rollout import api_target


def controller_target(previous, receipt, revision):
    if receipt is None:
        return previous
    image = receipt["immutableRef"]
    if (not matches(revision, COMMIT) or not matches(image, IMAGE)
            or image.split("@", 1)[0] != previous["image"].split("@", 1)[0]
            or receipt["apiVersion"] != "release.fugue.dev/v2"
            or receipt["kind"] != "ImmutableComponentArtifactReceipt" or receipt["component"] != "controller"
            or any(receipt[key] != revision for key in ("sourceSha", "configSha", "ociRevision"))):
        raise ProvisionError("Controller artifact receipt does not identify the declared revision")
    return {**previous, "revision": revision, "image": image}


def await_progress(provision, primary, activated, success_after, wait_seconds):
    deadline = time.monotonic() + wait_seconds
    while True:
        observed = read_progress(provision, primary, success_after)
        if observed["owner"] != "controller" or observed["activated"] != activated:
            raise ProvisionError("application mail writer or activation epoch changed")
        if observed["active"] > 0 and observed["confirmed"] == observed["active"] and observed["missing"] == 0:
            return observed
        if time.monotonic() >= deadline:
            raise ProvisionError("Controller results did not advance for all active generations")
        time.sleep(5)


def observe(provision, handoff, receipt, intent, *, observed_controller=None, api_receipt=None, before=None, wait_seconds=180):
    confirmed = receipt["database"]
    if (receipt["applied"] is not True or confirmed["owner"] != "controller" or not confirmed["activated"]
            or confirmed["active"] < 1 or confirmed["confirmed"] != confirmed["active"]
            or confirmed["missing"] != 0
            or any(receipt["providerRuntime"][key] != value for key, value in handoff["provider"].items())):
        raise ProvisionError("application mail handoff receipt is incomplete or differs from the declaration")
    target = api_target(handoff, intent, api_receipt)
    previous_target = api_target(handoff, intent, None)
    mail_controller = observed_controller or handoff["controller"]
    api = verify_workload(provision, target)
    controller = verify_workload(provision, mail_controller)
    api_rollback = checked_rollback(provision, "api", target)
    controller_rollback = checked_rollback(provision, "controller", mail_controller)
    # The live checkpoint below verifies the additive schema in production.
    controller_paths = tuple(path for path in CONTROLLER_PATHS if path not in SCHEMA_ENTRYPOINT)
    if observed_controller is not None:
        verify_source(handoff["controllerForwardFloor"], mail_controller["revision"], controller_paths)
    verify_source(handoff["controllerRollbackFloor"], controller_rollback[0], controller_paths)
    # Component releases can change entrypoint or deployment configuration
    # independently. Both API rollback images must retain the mail writer fence.
    verify_source(handoff["apiRollbackFloor"], api_rollback[0], API_WRITER_PATHS)
    primary = provision.find_primary()
    if before is not None and (
        list(primary) != before["primary"] or controller[0] != before["controllerUID"]
        or controller[1] != before["controllerGeneration"]
        or [list(pod) for pod in controller[2]] != before["controllerPods"]
        or list(controller_rollback) != before["controllerRollback"]
        or api[0] != before["apiUID"] or api[1] <= before["apiGeneration"]
        or {pod[1] for pod in api[2]} & {pod[1] for pod in before["apiPods"]}
        or api_rollback != (previous_target["revision"], previous_target["image"])
    ):
        raise ProvisionError("API replacement, Controller, primary or rollback differs from the observed baseline")

    settled_after = int(time.time()) + 1 if before is not None else 0
    observed = await_progress(provision, primary[0], confirmed["activated"], settled_after, wait_seconds)
    leader = check_leader(provision, mail_controller, controller[2], "controller")
    provider, _ = verify_provider(provision, primary[0], handoff["provider"])
    if (provision.find_primary() != primary or verify_workload(provision, target) != api
            or verify_workload(provision, mail_controller) != controller
            or checked_rollback(provision, "api", target) != api_rollback
            or checked_rollback(provision, "controller", mail_controller) != controller_rollback):
        raise ProvisionError("production evidence changed while verifying application mail continuity")
    return {"database": observed, "settledAfterUnix": settled_after, "primary": primary,
            "api": target, "apiUID": api[0], "apiGeneration": api[1], "apiPods": api[2], "apiRollback": api_rollback,
            "controller": mail_controller, "controllerUID": controller[0], "controllerGeneration": controller[1], "controllerPods": controller[2],
            "controllerLeader": leader, "controllerRollback": controller_rollback, "providerRuntime": provider}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "handoff", "handoff_receipt", "intent"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--api-receipt", type=Path)
    parser.add_argument("--before", type=Path)
    parser.add_argument("--controller-receipt", type=Path)
    parser.add_argument("--controller-revision")
    args = parser.parse_args()
    if (args.before is None) != (args.api_receipt is None):
        parser.error("final observation requires both the baseline and the exact API artifact receipt")
    if (args.controller_receipt is None) != (args.controller_revision is None):
        parser.error("a newer Controller requires its exact revision and artifact receipt")
    try:
        provision = Provision(json.loads(args.database.read_text()))
        handoff = parse_release(json.loads(args.handoff.read_text()))
        controller = (controller_target(handoff["controller"], json.loads(args.controller_receipt.read_text()),
                                        args.controller_revision) if args.controller_receipt else None)
        result = observe(provision, handoff,
                         json.loads(args.handoff_receipt.read_text()), json.loads(args.intent.read_text()),
                         observed_controller=controller,
                         api_receipt=json.loads(args.api_receipt.read_text()) if args.api_receipt else None,
                         before=json.loads(args.before.read_text()) if args.before else None)
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"application mail rollout verification stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "application mail rollout verification received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
