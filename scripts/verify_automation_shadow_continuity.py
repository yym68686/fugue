"""Record durable Automation Shadow progress before and after an isolated rollout."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import re
import time

from scripts.apply_automation_shadow_handoff import (
    COMPONENT, FENCE_FLOOR, WORKER_FENCE_FLOOR, api_metrics, bind_pod_addresses, exclusive_holder,
    observe_database, read_live, verify_floor, worker_status,
)
from scripts.provision_automation_shadow_worker import ShadowProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


SCHEMA = "fugue.automation-shadow-continuity/v1"


def identify(provision):
    workloads = {}
    for key, component, name, container, replicas, floor in (
        ("api", "api", "fugue-fugue-api", "api", 2, FENCE_FLOOR),
        ("worker", COMPONENT, "fugue-" + COMPONENT, COMPONENT, 1, WORKER_FENCE_FLOOR),
    ):
        target = read_live(provision, name, container, replicas)
        deployment, generation, pods = verify_workload(provision, target)
        rollback = checked_rollback(provision, component, target)
        verify_floor(floor, target["revision"], rollback[0])
        workloads[key] = {"target": target, "deployment": deployment, "generation": generation,
                          "pods": [list(pod) for pod in pods], "rollback": list(rollback)}
    return workloads


def verify_transition(before, after, component, previous, target):
    other = "worker" if component == "api" else "api"
    if before[other] != after[other]:
        raise ProvisionError("the independent workload changed during the rollout")
    old, new = before[component], after[component]
    if (old["target"]["revision"] != previous or new["target"]["revision"] != target
            or old["deployment"] != new["deployment"] or new["generation"] <= old["generation"]
            or new["rollback"] != [previous, old["target"]["image"]]):
        raise ProvisionError("the rollout is not bound to the expected target and rollback")
    if {uid for _, uid in old["pods"]} & {uid for _, uid in new["pods"]}:
        raise ProvisionError("a predecessor Pod is still present")


def verify_retired_api_pods(provision, pods):
    for pod, _ in pods:
        metrics = api_metrics(provision, pod)
        for metric in ("enabled", "active", "leader"):
            name = "fugue_automation_shadow_loop_" + metric
            # Missing metrics, duplicate series and nonzero values must fail.
            samples = re.findall(rf"^{name}(?:\{{[^\n]*\}})?[ \t]+([^\n]+)$", metrics, re.MULTILINE)
            if len(samples) != 1 or not re.fullmatch(r"0(?:\.0+)?", samples[0]):
                raise ProvisionError(f"API Pod {pod} did not prove its legacy scheduler is disabled")


def observe(provision, component, revision, before=None, wait=120, *, api_scheduler_disabled=False):
    if api_scheduler_disabled and (component != "api" or before is None):
        raise ProvisionError("scheduler retirement requires an API rollout baseline")
    workloads = identify(provision)
    if workloads[component]["target"]["revision"] != revision:
        raise ProvisionError("live workload does not match the expected revision")
    primary = list(provision.find_primary())
    if before is not None:
        if before["schema"] != SCHEMA or before["component"] != component or before["primary"] != primary:
            raise ProvisionError("continuity baseline or PostgreSQL primary changed")
        verify_transition(before["workloads"], workloads, component, before["revision"], revision)
    addresses = bind_pod_addresses(provision, workloads["api"]["pods"], workloads["worker"]["pods"])
    pod, uid = workloads["worker"]["pods"][0]
    deadline = time.monotonic() + wait
    settled = None
    while True:
        if list(provision.find_primary()) != primary:
            raise ProvisionError("PostgreSQL primary changed during verification")
        state = observe_database(provision, primary[0], addresses)
        if state["owner"] != "worker" or not state["cursor"]:
            raise ProvisionError("worker ownership or the durable cursor was lost")
        holder = exclusive_holder(state, "worker")
        if state["lockHolders"] and (holder is None or holder["uid"] != uid):
            raise ProvisionError("scheduler lock does not belong to the expected worker")
        if before is not None and (state["failed"] != before["database"]["failed"]
                                   or state["completed"] < before["database"]["completed"]):
            raise ProvisionError("scheduler failure count increased or durable progress regressed")
        if holder is not None and state["gateReady"] and state["completed"] > state["failed"] and state["lastSuccessfulAt"]:
            status = worker_status(provision, pod)
            if status["owns_writer"] and status["leader"]:
                # A predecessor can complete work while the new pod is
                # coming up. Wait for a commit after the verified successor
                # already held its lock, not just an increase since before.
                if before is not None and settled is None:
                    settled = state
                elif before is None or (
                    state["completed"] > settled["completed"] and datetime.fromisoformat(state["lastSuccessfulAt"]) >
                    datetime.fromisoformat(settled["lastSuccessfulAt"])
                ):
                    if api_scheduler_disabled:
                        verify_retired_api_pods(provision, workloads["api"]["pods"])
                    if workloads != identify(provision) or list(provision.find_primary()) != primary:
                        raise ProvisionError("workload or primary changed during the continuity sample")
                    final = observe_database(provision, primary[0], addresses)
                    if (final["owner"] != "worker" or exclusive_holder(final, "worker") != holder or not final["cursor"]
                            or final["failed"] != state["failed"] or final["completed"] < state["completed"]):
                        raise ProvisionError("owner or durable progress changed during the final observation")
                    report = {"schema": SCHEMA, "component": component, "revision": revision, "primary": primary,
                              "workloads": workloads, "database": final, "settled": settled}
                    if api_scheduler_disabled:
                        report["apiSchedulerDisabled"] = True
                    return report
        if time.monotonic() >= deadline:
            raise ProvisionError("the independently running worker did not establish durable progress")
        time.sleep(5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("component", choices=["api", "worker"])
    parser.add_argument("revision")
    parser.add_argument("--before", type=Path)
    parser.add_argument("--api-scheduler-disabled", action="store_true")
    args = parser.parse_args()
    try:
        if not matches(args.revision, COMMIT):
            raise ProvisionError("the expected revision must be an exact commit")
        provision = ShadowProvision(json.loads(args.database.read_text()))
        before = json.loads(args.before.read_text()) if args.before else None
        print(json.dumps(observe(provision, args.component, args.revision, before,
                                 api_scheduler_disabled=args.api_scheduler_disabled), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"automation shadow continuity refused: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "automation shadow continuity received invalid or unavailable evidence\n")


if __name__ == "__main__":
    main()
