"""Verify that the released observation worker can report heartbeat standby."""

import argparse
import json
from pathlib import Path
import time

from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


def verify(provision, release, previous):
    deployment = provision.get("deployment", "fugue-observation-worker")
    container, = [row for row in deployment["spec"]["template"]["spec"]["containers"] if row["name"] == "observation-worker"]
    worker = {"deployment": "fugue-observation-worker", "container": "observation-worker", "image": container["image"],
              "revision": release, "replicas": 1}
    live = verify_workload(provision, worker)
    if checked_rollback(provision, "observation-worker", worker) != previous:
        raise ProvisionError("heartbeat standby inherited a different rollback revision")
    pod, _ = live[2][0]
    base = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy/heartbeat-retention/"
    if provision.kube("get", "--raw", base + "readyz") != "ok":
        raise ProvisionError("heartbeat retention standby readiness unavailable")
    metrics = provision.kube("get", "--raw", base + "metrics").splitlines()
    if ('fugue_observation_heartbeat_retention_writer_owner{owner="api"} 1.000000' not in metrics
            or 'fugue_observation_heartbeat_retention_completed_passes 0.000000' not in metrics):
        raise ProvisionError("heartbeat retention standby metrics lack the API owner and zero progress")
    primary = provision.find_primary()
    sql = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT owner || ':' || completed_passes::text
FROM fugue_observation_maintenance.heartbeat_retention_worker_progress;
COMMIT;
""")
    if sql.splitlines() != ["1", "api:0"] or provision.find_primary() != primary or verify_workload(provision, worker) != live:
        raise ProvisionError("heartbeat writer, CNPG primary or worker changed during standby verification")
    return {"worker": worker, "deploymentUID": live[0], "generation": live[1], "pods": live[2],
            "rollback": previous, "database": primary, "owner": "api", "completedPasses": 0}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("intent", type=Path)
    parser.add_argument("revision")
    args = parser.parse_args()
    try:
        if not matches(args.revision, COMMIT):
            raise ProvisionError("invalid exact heartbeat standby revision")
        provision = Provision(json.loads(args.database.read_text()))
        intent = json.loads(args.intent.read_text())
        previous = (intent["expectedPreviousOciRevision"],
                    "ghcr.io/yym68686/fugue-observation-worker@" + intent["expectedPreviousImageDigest"])
        deadline = time.monotonic() + 60
        while True:
            try:
                print(json.dumps(verify(provision, args.revision, previous), sort_keys=True))
                return
            except ProvisionError:
                if time.monotonic() >= deadline:
                    raise
                time.sleep(5)
    except ProvisionError as err:
        parser.exit(1, f"heartbeat standby verification refused: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "heartbeat standby verification refused on malformed evidence\n")


if __name__ == "__main__":
    main()
