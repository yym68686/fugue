"""Transfer the Automation Shadow scheduler through the existing Actions lane."""

import argparse
from ipaddress import ip_address
import json
from pathlib import Path
import re
import subprocess
import time

from scripts.provision_automation_shadow_worker import ShadowProvision
from scripts.provision_observation_worker_database import NAME, ProvisionError, ProvisionLockBusy
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload


COMPONENT = "automation-shadow-worker"
FENCE_FLOOR = "4ecd843ce7861bc697e7b3d83a798733409ba1a5"
WORKER_FENCE_FLOOR = "aba24788600346a9c6b4efd3914571cb97f063f6"
OWNER_KEY = "automation-shadow/owner/v1"


def read_live(provision, deployment, container, replicas):
    template = provision.get("deployment", deployment)["spec"]["template"]
    annotations = template["metadata"]["annotations"]
    revision = annotations["fugue.pro/oci-revision"]
    images = [item["image"] for item in template["spec"]["containers"] if item["name"] == container]
    if len(images) != 1 or not matches(images[0], IMAGE) or not matches(revision, COMMIT):
        raise ProvisionError("workload is missing its exact image or revision")
    return {"deployment": deployment, "container": container, "replicas": replicas, "revision": revision, "image": images[0]}


def verify_api_scheduler_template(template, target):
    containers = [c for c in template["spec"]["containers"] if c["name"] == target["container"]]
    if len(containers) != 1:
        raise ProvisionError("API scheduler container is missing or ambiguous")
    env = containers[0].get("env", [])
    for key in ("FUGUE_AUTOMATION_SHADOW_LOOP_ENABLED", "FUGUE_OBSERVABILITY_ENABLED"):
        expected = {"name": key, "value": "true"}
        if [entry for entry in env if entry.get("name") == key] != [expected]:
            raise ProvisionError("live API or its rollback does not explicitly enable the Automation Shadow scheduler")


def admit_workloads(provision, declaration):
    api = read_live(provision, "fugue-fugue-api", "api", 2)
    if api["revision"] != declaration["apiRevision"]:
        raise ProvisionError("live API does not match the reviewed handoff")
    # Moving off the API does not require it to retain scheduler capability.
    check_api = verify_api_scheduler_template if declaration["to"] == "api" else None
    api_pods = verify_workload(provision, api, verify_template=check_api)[2]
    api_lkg = checked_rollback(provision, "api", api, verify_template=check_api)
    if api_lkg[0] != declaration["apiRollbackRevision"]:
        raise ProvisionError("actual API rollback differs from the reviewed handoff")
    verify_floor(FENCE_FLOOR, api["revision"], api_lkg[0])
    admitted = {"api": api, "apiRollback": api_lkg, "apiPods": api_pods}
    worker_pods = []
    if declaration["to"] == "worker":
        worker = read_live(provision, "fugue-" + COMPONENT, COMPONENT, 1)
        if worker["revision"] != declaration["workerRevision"]:
            raise ProvisionError("live worker does not match the reviewed handoff")
        worker_pods = verify_workload(provision, worker)[2]
        worker_lkg = checked_rollback(provision, COMPONENT, worker)
        if worker_lkg[0] != declaration["workerRollbackRevision"]:
            raise ProvisionError("actual worker rollback differs from the reviewed handoff")
        verify_floor(WORKER_FENCE_FLOOR, worker["revision"], worker_lkg[0])
        admitted.update(worker=worker, workerRollback=worker_lkg, workerPods=worker_pods)
    # The database fence, not a worker health probe, revokes worker writes on
    # recovery. A failed rollout or a missing worker must not block reversals.
    return {**admitted, "podAddresses": bind_pod_addresses(provision, api_pods, worker_pods)}


def verify_floor(floor, *revisions):
    for revision in revisions:
        result = subprocess.run(["git", "merge-base", "--is-ancestor", floor, revision],
                                capture_output=True, timeout=10)
        if result.returncode != 0:
            raise ProvisionError("a runtime or its rollback predates Automation Shadow fencing")


def bind_pod_addresses(provision, api_pods, worker_pods):
    pod_addresses = {}
    for owner, pods in (("api", api_pods), ("worker", worker_pods)):
        for name, uid in pods:
            pod = provision.get("pod", name)
            if pod["metadata"]["uid"] != uid or pod["metadata"].get("deletionTimestamp"):
                raise ProvisionError("scheduler Pod changed during admission")
            addresses = {pod["status"]["podIP"], *(x["ip"] for x in pod["status"].get("podIPs", []))}
            for address in map(ip_address, addresses):
                key = str(address)
                if key in pod_addresses:
                    raise ProvisionError("scheduler Pods do not have distinct network identities")
                pod_addresses[key] = (owner, name, uid)
    return pod_addresses


def observe_database(provision, primary, pod_addresses):
    rows = provision.sql(primary, f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
WITH lock_key AS (SELECT hashtextextended('automation-shadow-control-loop',0) AS key),
lock_holders AS (
    SELECT CASE WHEN a.usename = '{provision.config["role"]}' THEN 'worker'
                WHEN a.usesysid = (SELECT relowner FROM pg_class WHERE oid='public.fugue_apps'::regclass)
                THEN 'api' ELSE 'unknown' END AS role,
           host(a.client_addr) AS address
    FROM pg_locks l CROSS JOIN lock_key LEFT JOIN pg_stat_activity a ON a.pid=l.pid
    WHERE l.locktype='advisory' AND l.granted AND l.mode='ExclusiveLock' AND l.objsubid=1
      AND l.database=(SELECT oid FROM pg_database WHERE datname=current_database())
      AND l.classid::bigint=(key >> 32 & 4294967295) AND l.objid::bigint=(key & 4294967295)
)
SELECT jsonb_build_object('owner', fugue_automation_shadow.read_owner_v1(),
    'cursor', fugue_automation_shadow.read_cursor_v1() IS NOT NULL,
    'gateReady', fugue_automation_shadow.read_gate_policy_v1() IS NOT NULL,
    'completed', p.completed, 'failed', p.failed, 'lastSuccessfulAt', p.last_successful_at,
    'lockHolders', (SELECT COALESCE(jsonb_agg(to_jsonb(lock_holders)), '[]'::jsonb) FROM lock_holders))
FROM fugue_automation_shadow.read_progress_v1() AS p;
COMMIT;
""").splitlines()
    if len(rows) != 2 or rows[0] != "1":
        raise ProvisionError("automation handoff database identity is unavailable")
    report = json.loads(rows[1])
    report["lockHolders"] = [identify_holder(holder, pod_addresses) for holder in report["lockHolders"]]
    return report


def identify_holder(holder, pod_addresses):
    bound = pod_addresses.get(holder["address"])
    if bound is None or bound[0] != holder["role"]:
        return {"owner": "unknown"}
    return dict(zip(("owner", "pod", "uid"), bound))


def exclusive_holder(database, owner):
    holders = database["lockHolders"]
    if len(holders) == 1 and holders[0]["owner"] == owner:
        return holders[0]
    return None


def api_metrics(provision, pod):
    if not matches(pod, NAME):
        raise ProvisionError("invalid automation API Pod")
    path = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy/metrics"
    return provision.kube("get", "--raw", path)


def api_progress(provision, pod):
    metrics = api_metrics(provision, pod)
    prefix = "^fugue_automation_shadow_loop_"
    leader = re.findall(prefix + r"leader ([01])(?:\.0+)?$", metrics, re.MULTILINE)
    active = re.findall(prefix + r"active ([01])(?:\.0+)?$", metrics, re.MULTILINE)
    success = re.findall(prefix + r"last_success_timestamp_seconds ([0-9]{1,12})(?:\.[0-9]+)?$",
                         metrics, re.MULTILINE)
    if len(leader) != 1 or len(success) > 1:
        raise ProvisionError("automation API Pod metrics are missing or malformed")
    if active != ["1"]:
        raise ProvisionError("automation API Pod does not report an active scheduler")
    return leader[0] == "1", int(success[0]) if success else 0


def worker_status(provision, pod):
    if not matches(pod, NAME):
        raise ProvisionError("invalid automation worker Pod")
    base = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy"
    if provision.kube("get", "--raw", base + "/readyz") != "ok":
        raise ProvisionError("automation worker cannot read its dependencies")
    status = json.loads(provision.kube("get", "--raw", base + "/status"))
    if type(status["owns_writer"]) is not bool or type(status["leader"]) is not bool:
        raise ProvisionError("automation worker status is malformed")
    return status


def transfer_sql(provision, before, after):
    if {before, after} != {"api", "worker"}:
        raise ProvisionError("invalid requested ownership transition")
    return f"""
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '500ms';
{provision.identity_sql()}
SELECT pg_advisory_xact_lock(hashtextextended('{OWNER_KEY}',0));
SELECT 1 / CASE WHEN fugue_automation_shadow.read_owner_v1() IN ('{before}','{after}')
    AND fugue_automation_shadow.read_cursor_v1() IS NOT NULL
    AND ('{after}' = 'api' OR fugue_automation_shadow.read_gate_policy_v1() IS NOT NULL)
    THEN 1 ELSE 0 END;
INSERT INTO public.fugue_meta (key,value)
VALUES ('{OWNER_KEY}','{after}')
ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value, updated_at=clock_timestamp()
WHERE fugue_meta.value = '{before}';
COMMIT;
"""


def load_declaration(raw):
    versions = ("apiRevision", "apiRollbackRevision", "workerRevision", "workerRollbackRevision")
    if (not isinstance(raw, dict) or raw.keys() != {"schema", "from", "to", *versions}
            or raw["schema"] != "fugue.automation-shadow-handoff/v1"
            or {raw["from"], raw["to"]} != {"api", "worker"}
            or not all(matches(raw[key], COMMIT) for key in versions)):
        raise ProvisionError("invalid automation shadow handoff declaration")
    return raw


def transfer(provision, declaration, boundary):
    before, after = declaration["from"], declaration["to"]
    workload = admit_workloads(provision, declaration)
    worker_pod = workload["workerPods"][0][0] if after == "worker" else None
    primary = provision.find_primary()
    addresses = workload["podAddresses"]
    previous = observe_database(provision, primary[0], addresses)
    api_baseline = {name: api_progress(provision, name)[1] for name, _ in workload["apiPods"]} if after == "api" else {}
    if previous["owner"] == before:
        if worker_pod is not None:
            if exclusive_holder(previous, before) is None:
                raise ProvisionError("the declared current scheduler does not hold the database lock")
            status = worker_status(provision, worker_pod)
            if status["owns_writer"] or status["leader"]:
                raise ProvisionError("automation worker status differs from persisted ownership")
        for attempt in range(10):
            if provision.find_primary() != primary or admit_workloads(provision, declaration) != workload:
                raise ProvisionError("workloads or primary changed during Automation Shadow admission")
            try:
                provision.sql(primary[0], transfer_sql(provision, before, after), busy_messages=())
                break
            except ProvisionLockBusy:
                if attempt == 9:
                    raise ProvisionError("automation shadow write transactions are still active") from None
                time.sleep(3)
    elif previous["owner"] != after:
        raise ProvisionError("persisted owner is outside the declared automation transition")
    changed = observe_database(provision, primary[0], addresses)
    if changed["owner"] != after:
        raise ProvisionError("automation shadow owner transition did not persist")
    report = {"schema": "fugue.automation-shadow-handoff-receipt/v1", "workloads": workload,
              "before": previous, "after": changed, "activePassObserved": False}
    boundary.write_text(json.dumps(report, sort_keys=True) + "\n")
    for _ in range(24):
        if provision.find_primary() != primary:
            raise ProvisionError("database primary changed during handoff verification")
        current = observe_database(provision, primary[0], addresses)
        if current["owner"] != after:
            raise ProvisionError("writer ownership changed during handoff verification")
        holder = exclusive_holder(current, after)
        worker_active = False
        api_active = False
        api_success = None
        if worker_pod is not None:
            status = worker_status(provision, worker_pod)
            worker_active = (status["owns_writer"] and status["leader"] and current["completed"] > previous["completed"]
                             and current["failed"] == previous["failed"] and holder is not None)
        elif holder is not None and current["completed"] == changed["completed"]:
            api_leader, api_success = api_progress(provision, holder["pod"])
            api_active = api_leader and api_success > api_baseline[holder["pod"]]
        active = worker_active if after == "worker" else api_active
        if active:
            if admit_workloads(provision, declaration) != workload:
                raise ProvisionError("workloads changed during the automation verification")
            final = observe_database(provision, primary[0], addresses)
            if final["owner"] != after or exclusive_holder(final, after) != holder:
                raise ProvisionError("scheduler changed during final verification")
            if final["failed"] != current["failed"] or (after == "api" and final["completed"] != changed["completed"]):
                raise ProvisionError("unexpected worker progress during final verification")
            return {**report, "after": final, "activePassObserved": after == "worker", "apiLockRestored": after == "api",
                    "apiSuccessfulPassAt": api_success}
        time.sleep(5)
    raise ProvisionError("new automation shadow scheduler did not establish exclusive progress")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ("database", "handoff", "boundary"):
        parser.add_argument(key, type=Path)
    args = parser.parse_args()
    try:
        provision = ShadowProvision(json.loads(args.database.read_text()))
        declaration = load_declaration(json.loads(args.handoff.read_text()))
        print(json.dumps(transfer(provision, declaration, args.boundary), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"automation shadow handoff refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        parser.exit(1, "automation shadow handoff could not verify its inputs\n")


if __name__ == "__main__":
    main()
