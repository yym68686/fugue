"""Observe application mail after the declared API and Controller images settle."""

import argparse
import json
from pathlib import Path
import time

from scripts.apply_app_mail_reconcile_handoff import check_leader, parse_release, read_progress, verify_provider
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_app_mail_api_rollout import await_progress, controller_target
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload
from scripts.verify_storage_audit_api_rollout import api_target


def previous_controller(current, intent):
    revision = intent["expectedPreviousOciRevision"]
    image = current["image"].split("@", 1)[0] + "@" + intent["expectedPreviousImageDigest"]
    if (intent["apiVersion"] != "release.fugue.dev/v2" or intent["kind"] != "ProductionComponentIntent"
            or intent["component"] != "controller" or intent["expectedPreviousPresent"] is not True
            or not matches(revision, COMMIT) or not matches(image, IMAGE) or revision == current["revision"]):
        raise ProvisionError("Controller intent has no verified predecessor identity")
    return revision, image


def observe(provision, handoff, api_intent, controller_intent, api_receipt, controller_receipt, source):
    api = api_target(handoff, api_intent, api_receipt)
    controller = controller_target(handoff["controller"], controller_receipt, source)
    if api["revision"] != source:
        raise ProvisionError("API and Controller receipts do not identify the rollout source")
    previous_api = api_target(handoff, api_intent, None)
    expected_rollback = ((previous_api["revision"], previous_api["image"]),
                         previous_controller(controller, controller_intent))

    def workload_state():
        return (verify_workload(provision, api), verify_workload(provision, controller),
                checked_rollback(provision, "api", api), checked_rollback(provision, "controller", controller))

    primary = provision.find_primary()
    state = workload_state()
    if state[2:] != expected_rollback:
        raise ProvisionError("live rollback identities differ from the release predecessors")
    initial = read_progress(provision, primary[0])
    if initial["owner"] != "controller" or not initial["activated"] or initial["active"] == 0:
        raise ProvisionError("application mail has no active Controller-owned generation to observe")

    cutoff = int(time.time()) + 1
    progress = await_progress(provision, primary[0], initial["activated"], cutoff, 180)
    leader = check_leader(provision, controller, state[1][2], "controller")
    provider, _ = verify_provider(provision, primary[0], handoff["provider"])
    if provision.find_primary() != primary or workload_state() != state:
        raise ProvisionError("workload, database or rollback changed during the mail observation")

    return {"api": api, "controller": controller, "apiPods": state[0][2], "controllerPods": state[1][2],
            "apiRollback": state[2], "controllerRollback": state[3], "controllerLeader": leader,
            "providerRuntime": provider, "database": progress, "settledAfterUnix": cutoff}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "handoff", "api_intent", "controller_intent", "api_receipt", "controller_receipt"):
        parser.add_argument(name, type=Path)
    parser.add_argument("source")
    args = parser.parse_args()

    def read(path):
        return json.loads(path.read_text())

    try:
        result = observe(Provision(read(args.database)), parse_release(read(args.handoff)),
                         read(args.api_intent), read(args.controller_intent),
                         read(args.api_receipt), read(args.controller_receipt), args.source)
    except ProvisionError as err:
        parser.exit(1, f"application mail runtime rollout stopped: {err}\n")
    except (KeyError, TypeError, ValueError, AttributeError, OSError):
        parser.exit(1, "application mail runtime rollout received missing or malformed evidence\n")
    print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    main()
