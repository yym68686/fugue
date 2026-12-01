"""Observe durable backup execution around an independent rollout."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import re
import time

from scripts.apply_backup_execution_handoff import COMPONENT, declaration, observe, verify_worker_template
from scripts.prepare_backup_inventory_credentials import verify_api_key
from scripts.provision_backup_execution import ExecutionProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_execution_rollout import (
    committed_scan, durable_owner, observe_maintenance, retention_advanced, timestamp, verify_maintenance_template,
)
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, RELEASE_SCHEMA, load_release, matches, verify_workload
from scripts.verify_storage_audit_api_rollout import api_target


EMBEDDED_EXECUTION = "FUGUE_EMBEDDED_BACKUP_EXECUTION"
EXTERNAL_MAINTENANCE = "FUGUE_EXTERNAL_BACKUP_MAINTENANCE"
MAINTENANCE_CLEANUP = "fugue.backup-maintenance-api-cleanup/v1"


def verify_api_execution_disabled(template, workload):
    verify_api_key(template, workload)
    [container] = [entry for entry in template["spec"]["containers"] if entry["name"] == workload["container"]]
    if [entry for entry in container.get("env", []) if entry.get("name") == EMBEDDED_EXECUTION] != [
            {"name": EMBEDDED_EXECUTION, "value": "false"}]:
        raise ProvisionError("production API does not explicitly disable embedded backup execution")


def verify_api_external_maintenance(template, workload):
    verify_api_execution_disabled(template, workload)
    [container] = [entry for entry in template["spec"]["containers"] if entry["name"] == workload["container"]]
    if [entry for entry in container.get("env", []) if entry.get("name") == EXTERNAL_MAINTENANCE] != [
            {"name": EXTERNAL_MAINTENANCE, "value": "true"}]:
        raise ProvisionError("production API has not disabled embedded backup maintenance")


def observe_postgres_artifact(provision, primary, worker_pod, transferred_at):
    if re.fullmatch(r"[a-z0-9]([a-z0-9-]{0,251}[a-z0-9])?", worker_pod) is None:
        raise ProvisionError("invalid backup worker Pod name")
    # Use the run's durable claim prefix; the scan is not evidence of an upload.
    # The query emits no tenant, app, object key, claim token or failure detail.
    lines = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout='3s';
{provision.identity_sql()}
SELECT COALESCE((SELECT json_build_object('finishedAt',r.finished_at,
    'artifactCount',r.artifact_count,'bytesWritten',r.bytes_written)
    FROM public.fugue_backup_runs r
    JOIN public.fugue_meta owner ON owner.key='backup-execution/owner/v1' AND owner.value='worker'
    WHERE r.status='succeeded' AND r.trigger IN ('scheduled','retry')
      AND r.target_type='app-database'
      AND COALESCE(NULLIF(r.target_json->>'engine',''),'logical-pgdump')='logical-pgdump'
      AND starts_with(r.lease_owner,'fugue-backup-execution-worker/{worker_pod}_')
      AND r.started_at >= owner.updated_at AND r.finished_at >= clock_timestamp()-interval '6 hours'
      AND r.artifact_count>0 AND r.bytes_written>0
      AND EXISTS (SELECT 1 FROM public.fugue_backup_artifacts a
                  WHERE a.run_id=r.id AND a.status='active' AND a.size_bytes>0 AND a.kind='app-pg-dump')
    ORDER BY r.finished_at DESC LIMIT 1),'null'::json);
COMMIT;
""").splitlines()
    if len(lines) != 2 or lines[0] != "1":
        raise ProvisionError("backup artifact evidence could not be read")
    value = json.loads(lines[1])
    if value is None:
        raise ProvisionError("no recent managed PostgreSQL backup artifact from the current worker")
    if (not isinstance(value, dict) or value.keys() != {"finishedAt", "artifactCount", "bytesWritten"}
            or any(type(value[k]) is not int or value[k] <= 0 for k in ("artifactCount", "bytesWritten"))
            or datetime.fromisoformat(value["finishedAt"]) < datetime.fromisoformat(transferred_at)):
        raise ProvisionError("backup artifact evidence is invalid")
    return value


def identity(target):
    return target["revision"], target["image"]


def executors(provision, targets, *, require_api_execution_disabled=False,
              require_api_external_maintenance=False, require_worker_maintenance=False):
    def worker_template(template, workload):
        verify_worker_template(template, workload)
        if require_worker_maintenance:
            verify_maintenance_template(template, workload)

    result = {}
    for lane, component, verify_template in (("api", "api", verify_api_key), ("worker", COMPONENT, worker_template)):
        target = targets[lane]
        live_template = verify_api_execution_disabled if lane == "api" and require_api_execution_disabled else verify_template
        if lane == "api" and require_api_external_maintenance:
            live_template = verify_api_external_maintenance
        workload = verify_workload(provision, target, verify_template=live_template)
        rollback = checked_rollback(provision, component, target, verify_template=verify_template)
        result[lane] = {"target": target, "rollback": list(rollback), "deploymentUID": workload[0],
                        "generation": workload[1], "pods": [list(pod) for pod in workload[2]]}
    return result


def verify_replacement(before, after, lane):
    if lane not in ("api", "worker"):
        raise ProvisionError("unknown backup workload replacement")
    other = "api" if lane == "worker" else "worker"
    if before[other] != after[other]:
        raise ProvisionError("the other backup workload changed during the rollout")
    old, new = before[lane], after[lane]
    if (new["deploymentUID"] != old["deploymentUID"] or new["generation"] <= old["generation"]
            or identity(new["target"]) == identity(old["target"])
            or new["rollback"] != list(identity(old["target"]))
            or {uid for _, uid in new["pods"]} & {uid for _, uid in old["pods"]}):
        raise ProvisionError("replacement or its exact rollback target was not observed")


def verify(provision, targets, before=None, lane=None, wait_seconds=150, require_scan_after_ready=False,
           require_postgres_artifact=False, require_api_execution_disabled=False, *, require_api_external_maintenance=False,
           require_worker_maintenance=False):
    executor_options = {"require_api_execution_disabled": require_api_execution_disabled,
                        "require_api_external_maintenance": require_api_external_maintenance,
                        "require_worker_maintenance": require_worker_maintenance}
    live = executors(provision, targets, **executor_options)
    primary = list(provision.find_primary())
    initial = None
    if before is not None:
        verify_replacement(before["executors"], live, lane)
        if before["database"] != primary:
            raise ProvisionError("database primary changed across the isolated rollout")
        initial = before["state"]
    worker_pods = {uid for _, uid in live["worker"]["pods"]}
    scan_floor = initial["scanAt"] if initial else None
    if require_scan_after_ready:
        ready_state = observe(provision, primary)
        if ready_state["owner"] != "worker" or ready_state["transferredAt"] != initial["transferredAt"]:
            raise ProvisionError("the durable backup owner changed during rollout")
        if ready_state["scanAt"] is not None:
            scan_floor = max(scan_floor, ready_state["scanAt"], key=datetime.fromisoformat)
    deadline = time.monotonic() + wait_seconds
    while True:
        state = observe(provision, primary)
        if state["owner"] != "worker" or (initial and state["transferredAt"] != initial["transferredAt"]):
            raise ProvisionError("the durable backup owner changed")
        if (state["scanAfterTransfer"] and state["scanPod"] in worker_pods and
                (scan_floor is None or datetime.fromisoformat(state["scanAt"]) > datetime.fromisoformat(scan_floor))):
            break
        if time.monotonic() >= deadline:
            raise ProvisionError("no new durable backup scan from the expected worker Pod")
        time.sleep(5)
    result = {"database": primary, "executors": live, "state": state}
    if require_postgres_artifact:
        [(pod, _)] = live["worker"]["pods"]
        result["postgresArtifact"] = observe_postgres_artifact(provision, primary, pod, state["transferredAt"])
    if (list(provision.find_primary()) != primary
            or executors(provision, targets, **executor_options) != live):
        raise ProvisionError("a backup workload or database primary changed while observing progress")
    return result


def replacement_targets(handoff, before, lane, revision, image):
    targets = {name: before["executors"][name]["target"] for name in ("api", "worker")}
    targets[lane] = {**targets[lane], "revision": revision, "image": image}
    return admitted_targets(handoff, targets)


def admitted_targets(handoff, targets):
    load_release({"schema": RELEASE_SCHEMA, **targets})
    for name, target in targets.items():
        expected = handoff[name]
        matches_workload = all(target[key] == expected[key] for key in ("deployment", "container", "replicas"))
        matches_repository = target["image"].split("@", 1)[0] == expected["image"].split("@", 1)[0]
        if not matches_workload or not matches_repository:
            raise ProvisionError("rollout target is outside the admitted backup workloads")
    return targets


def cleanup_targets(handoff, config, intent, worker_before, worker_after, receipt=None):
    fields = {"schema", "workerRevision"}
    cleanup = config.keys() == fields and config["schema"] == "fugue.backup-execution-api-cleanup/v2"
    fence = (config.keys() == fields | {"apiPredecessor"} and config["schema"] == "fugue.backup-maintenance-api-fence/v1"
             and matches(config["apiPredecessor"], COMMIT)
             and config["apiPredecessor"] == intent["expectedPreviousOciRevision"])
    maintenance = (config.keys() == fields | {"apiPredecessor"} and config["schema"] == MAINTENANCE_CLEANUP
                   and matches(config["apiPredecessor"], COMMIT)
                   and config["apiPredecessor"] == intent["expectedPreviousOciRevision"])
    if not (cleanup or fence or maintenance) or not matches(config["workerRevision"], COMMIT):
        raise ProvisionError("invalid backup execution API cleanup observation")
    hinted_api = api_target(handoff, intent, None)
    for evidence in (worker_before, worker_after):
        if evidence["schema"] != "fugue.backup-execution-worker-rollout/v1":
            raise ProvisionError("invalid backup execution worker rollout evidence")
    witnessed_api = worker_after["api"]
    admitted_targets(handoff, {
        "api": {**hinted_api, "revision": witnessed_api["revision"], "image": witnessed_api["image"]},
        "worker": handoff["worker"],
    })
    old, new = worker_before["worker"], worker_after["worker"]
    worker = {**handoff["worker"], "revision": new["revision"], "image": new["image"]}
    rollback = list(identity(old))
    admitted_targets(handoff, {"api": hinted_api, "worker": {**worker, "revision": rollback[0], "image": rollback[1]}})
    verify_replacement(
        {"api": worker_before["api"], "worker": {**old, "target": old, "deploymentUID": old["uid"]}},
        {"api": worker_after["api"], "worker": {**new, "target": new, "deploymentUID": new["uid"]}}, "worker")
    initial, final = worker_before["state"], worker_after["state"]
    epoch = durable_owner(initial)
    if (worker["revision"] != config["workerRevision"]
            or worker_before["database"] != worker_after["database"]
            or durable_owner(final) != epoch
            or not committed_scan(initial, old, epoch, None)
            or not committed_scan(final, new, epoch, datetime.fromisoformat(initial["scanAt"]))):
        raise ProvisionError("worker rollout does not prove recovery under the same durable owner")
    return admitted_targets(handoff, {"api": api_target(handoff, intent, receipt), "worker": worker}), rollback


def maintenance_witness(worker_before, worker_after):
    if any(evidence.get("maintenanceOwner") != "worker" for evidence in (worker_before, worker_after)):
        raise ProvisionError("worker rollout did not retain backup maintenance ownership")
    epoch = timestamp(worker_before["maintenance"]["transferredAt"])
    floor = timestamp(worker_after["maintenanceObservationFloor"])
    if (floor < timestamp(worker_before["maintenance"]["observedAt"])
            or worker_after["maintenance"].get("handoffPreviewCompleted") is not True
            or not retention_advanced(worker_after["maintenance"], epoch, floor)):
        raise ProvisionError("worker rollout did not complete fresh backup retention")
    return epoch, timestamp(worker_after["maintenance"]["lastRetention"]["finishedAt"])


def observe_maintenance_cleanup(provision, result, targets, before, epoch, minimum, *, seconds=1020):
    primary = result["database"]
    deadline = time.monotonic() + seconds
    state = observe_maintenance(provision, primary)
    if before is not None:
        if before.get("maintenanceOwner") != "worker":
            raise ProvisionError("API baseline did not observe worker-owned backup maintenance")
        # Use the database clock after both replacement API Pods and a fresh
        # scan were observed. Work recorded before that cannot pass the check.
        floor = timestamp(state["observedAt"])
        minimum = max(minimum, timestamp(before["maintenance"]["lastRetention"]["finishedAt"]))
        while not retention_advanced(state, epoch, floor):
            if time.monotonic() >= deadline:
                raise ProvisionError("no backup retention job completed after the API cleanup rollout")
            time.sleep(12)
            if list(provision.find_primary()) != primary:
                raise ProvisionError("database primary changed during API cleanup verification")
            state = observe_maintenance(provision, primary)
    if (timestamp(state["transferredAt"]) != epoch or state["lastRetention"] is None
            or state["handoffPreviewCompleted"] is not True
            or timestamp(state["lastRetention"]["finishedAt"]) < minimum
            or provision.maintenance_owner(primary) != "worker" or list(provision.find_primary()) != primary
            or executors(provision, targets, require_api_execution_disabled=before is not None,
                         require_api_external_maintenance=before is not None, require_worker_maintenance=True) != result["executors"]):
        raise ProvisionError("backup maintenance ownership, workloads or progress changed during API cleanup")
    return state


def verify_cleanup_witness(result, worker_after, worker_rollback, before, *, maintenance_fence=False):
    live = result["executors"]["worker"]
    if (live["rollback"] != worker_rollback
            or live["deploymentUID"] != worker_after["worker"]["uid"]
            or live["generation"] != worker_after["worker"]["generation"]
            or result["state"]["transferredAt"] != worker_after["state"]["transferredAt"]):
        raise ProvisionError("API cleanup observed a different worker release, rollback or ownership epoch")
    if maintenance_fence:
        # The exact API intent and after-rollout check bind the immediate
        # predecessor. Independent API releases can advance while the same
        # worker and its maintenance-capable rollback remain pinned.
        return
    # The independently released API can advance once while the worker stays
    # active. Its immutable rollback record connects it to the witnessed API.
    predecessor = (before if before is not None else result)["executors"]["api"]
    witnessed = worker_after["api"]
    rollback = witnessed["rollback"] if identity(predecessor["target"]) == identity(witnessed) else list(identity(witnessed))
    if predecessor["rollback"] != rollback:
        raise ProvisionError("API cleanup predecessor is disconnected from the witnessed rollback chain")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("handoff", type=Path)
    parser.add_argument("--before", type=Path)
    parser.add_argument("--replace", choices=("api", "worker"))
    parser.add_argument("--revision")
    parser.add_argument("--image")
    parser.add_argument("--api-cleanup", type=Path)
    parser.add_argument("--api-intent", type=Path)
    parser.add_argument("--api-receipt", type=Path)
    parser.add_argument("--worker-before", type=Path)
    parser.add_argument("--worker-after", type=Path)
    parser.add_argument("--maintenance-fence", action="store_true")
    args = parser.parse_args()
    if any((args.api_cleanup, args.api_intent, args.api_receipt, args.worker_before, args.worker_after)):
        if (not all((args.api_cleanup, args.api_intent, args.worker_before, args.worker_after))
                or bool(args.before) != bool(args.api_receipt) or any((args.replace, args.revision, args.image))):
            parser.error("API cleanup requires its declaration, intent, worker rollout evidence, and paired API baseline and receipt for the final observation")
    elif args.maintenance_fence or len({bool(args.before), bool(args.replace), bool(args.revision), bool(args.image)}) != 1:
        parser.error("a replacement requires its baseline, workload, revision and immutable image")

    def load(path):
        return json.loads(path.read_text())

    try:
        handoff = declaration(load(args.handoff))
        before = load(args.before) if args.before else None
        worker_rollback = None
        maintenance_cleanup = False
        lane = args.replace
        if args.api_cleanup:
            intent = load(args.api_intent)
            receipt = load(args.api_receipt) if args.api_receipt else None
            config = load(args.api_cleanup)
            worker_before = load(args.worker_before)
            worker_after = load(args.worker_after)
            targets, worker_rollback = cleanup_targets(handoff, config, intent, worker_before, worker_after, receipt)
            maintenance_cleanup = config["schema"] == MAINTENANCE_CLEANUP
            if maintenance_cleanup:
                if args.maintenance_fence:
                    raise ProvisionError("maintenance cleanup cannot use a standby fence witness")
                maintenance_epoch, maintenance_finished = maintenance_witness(worker_before, worker_after)
                if identity(worker_after["api"]) != identity(api_target(handoff, intent, None)):
                    raise ProvisionError("maintenance recovery did not observe the pinned API predecessor")
            if before is not None and before["executors"]["api"]["target"] != api_target(handoff, intent, None):
                raise ProvisionError("API cleanup baseline is outside its release intent")
            if args.maintenance_fence and (worker_after.get("maintenanceOwner") != "api"
                    or worker_after.get("maintenanceRollback") != worker_rollback):
                raise ProvisionError("worker evidence does not qualify its backup maintenance rollback")
            lane = "api"
        elif before is None:
            targets = {name: handoff[name] for name in ("api", "worker")}
        else:
            targets = replacement_targets(handoff, before, args.replace, args.revision, args.image)
        provision = ExecutionProvision(load(args.database))
        result = verify(provision, admitted_targets(handoff, targets), before, lane,
                        require_scan_after_ready=bool(args.api_cleanup and before),
                        require_api_execution_disabled=bool(args.api_cleanup and before),
                        require_postgres_artifact=bool(args.api_cleanup and before is None and not args.maintenance_fence and not maintenance_cleanup),
                        require_api_external_maintenance=bool(maintenance_cleanup and before),
                        require_worker_maintenance=maintenance_cleanup)
        if worker_rollback is not None:
            verify_cleanup_witness(result, worker_after, worker_rollback, before,
                                   maintenance_fence=args.maintenance_fence)
        if args.maintenance_fence:
            if (before is not None and before.get("maintenanceOwner") != "api"
                    or provision.maintenance_owner(result["database"]) != "api"
                    or list(provision.find_primary()) != result["database"]):
                raise ProvisionError("maintenance ownership or database changed during the API fence rollout")
            result["maintenanceOwner"] = "api"
        if maintenance_cleanup:
            state = observe_maintenance_cleanup(provision, result, targets, before, maintenance_epoch, maintenance_finished)
            result.update(maintenanceOwner="worker", maintenance=state)
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup execution rollout observation stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "backup execution rollout observation received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
