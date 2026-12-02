"""Transfer the Automation Shadow scheduler through the existing Actions lane."""

import argparse
import json
from pathlib import Path
import subprocess
import time

from scripts.provision_automation_shadow_worker import ShadowProvision
from scripts.provision_observation_worker_database import NAME, ProvisionError, ProvisionLockBusy
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload


COMPONENT = "automation-shadow-worker"
FENCE_FLOOR = "4ecd843ce7861bc697e7b3d83a798733409ba1a5"
OWNER_KEY = "automation-shadow/owner/v1"


def read_live(provision, deployment, container, replicas):
    template = provision.get("deployment", deployment)["spec"]["template"]
    annotations = template["metadata"]["annotations"]
    revision = annotations["fugue.pro/oci-revision"]
    images = [item["image"] for item in template["spec"]["containers"] if item["name"] == container]
    if len(images) != 1 or not matches(images[0], IMAGE) or not matches(revision, COMMIT):
        raise ProvisionError("workload is missing its exact image or revision")
    return {"deployment": deployment, "container": container, "replicas": replicas, "revision": revision, "image": images[0]}


def admit_workloads(provision, declaration):
    api = read_live(provision, "fugue-fugue-api", "api", 2)
    worker = read_live(provision, "fugue-" + COMPONENT, COMPONENT, 1)
    if api["revision"] != declaration["apiRevision"] or worker["revision"] != declaration["workerRevision"]:
        raise ProvisionError("live workloads do not match the reviewed handoff")
    api_pods = verify_workload(provision, api)[2]
    worker_pods = verify_workload(provision, worker)[2]
    api_lkg = checked_rollback(provision, "api", api)
    worker_lkg = checked_rollback(provision, COMPONENT, worker)
    if api_lkg[0] != declaration["apiRollbackRevision"] or worker_lkg[0] != declaration["workerRollbackRevision"]:
        raise ProvisionError("actual rollback versions differ from the reviewed handoff")
    for revision in (api["revision"], api_lkg[0]):
        result = subprocess.run(["git", "merge-base", "--is-ancestor", FENCE_FLOOR, revision],
                                capture_output=True, timeout=10)
        if result.returncode != 0:
            raise ProvisionError("the API or its rollback predates Automation Shadow fencing")
    return {"api": api, "apiRollback": api_lkg, "apiPods": api_pods,
            "worker": worker, "workerRollback": worker_lkg, "workerPods": worker_pods}


def observe_database(provision, primary):
    rows = provision.sql(primary, f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
WITH lock_key AS (SELECT hashtextextended('automation-shadow-control-loop',0) AS key)
SELECT jsonb_build_object('owner', fugue_automation_shadow.read_owner_v1(),
    'cursor', fugue_automation_shadow.read_cursor_v1() IS NOT NULL,
    'gateReady', fugue_automation_shadow.read_gate_policy_v1() IS NOT NULL,
    'completed', p.completed, 'failed', p.failed, 'lastSuccessfulAt', p.last_successful_at,
    'holders', (SELECT count(*) FROM pg_locks l, lock_key
        WHERE l.locktype='advisory' AND l.granted AND l.mode='ExclusiveLock' AND l.objsubid=1
          AND l.classid::bigint=(key >> 32 & 4294967295) AND l.objid::bigint=(key & 4294967295)))
FROM fugue_automation_shadow.read_progress_v1() AS p;
COMMIT;
""").splitlines()
    if len(rows) != 2 or rows[0] != "1":
        raise ProvisionError("automation handoff database identity is unavailable")
    return json.loads(rows[1])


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
    pod = workload["workerPods"][0][0]
    primary = provision.find_primary()
    previous = observe_database(provision, primary[0])
    if previous["owner"] == before:
        status = worker_status(provision, pod)
        if status["owns_writer"] != (before == "worker") or (before == "api" and status["leader"]):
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
    changed = observe_database(provision, primary[0])
    if changed["owner"] != after:
        raise ProvisionError("automation shadow owner transition did not persist")
    report = {"schema": "fugue.automation-shadow-handoff-receipt/v1", "workloads": workload,
              "before": previous, "after": changed, "activePassObserved": False}
    boundary.write_text(json.dumps(report, sort_keys=True) + "\n")
    for _ in range(24):
        if provision.find_primary() != primary:
            raise ProvisionError("database primary changed during handoff verification")
        current = observe_database(provision, primary[0])
        if current["owner"] != after:
            raise ProvisionError("writer ownership changed during handoff verification")
        status = worker_status(provision, pod)
        worker_active = (status["owns_writer"] and status["leader"] and current["completed"] > previous["completed"]
                         and current["failed"] == previous["failed"] and current["holders"] == 1)
        api_active = (not status["owns_writer"] and not status["leader"] and current["holders"] == 1
                      and current["completed"] == changed["completed"])
        active = worker_active if after == "worker" else api_active
        if active:
            if admit_workloads(provision, declaration) != workload:
                raise ProvisionError("workloads changed during the automation verification")
            return {**report, "after": current, "activePassObserved": after == "worker", "apiLockRestored": after == "api"}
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
