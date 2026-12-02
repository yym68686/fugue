"""Verify that the released observation worker can report heartbeat standby."""

import argparse
import json
from pathlib import Path
import re
import time

from scripts.apply_observation_writer_handoff import verify_collector
from scripts.provision_observation_heartbeat_retention import verify_projected_keys
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


HEARTBEAT_JOB = "fugue-observation-heartbeat-retention"
HEARTBEAT_AVAILABLE = f'fugue_observation_heartbeat_retention_storage_available{{job="{HEARTBEAT_JOB}"}}'
HEARTBEAT_POLICY = f'fugue_observation_heartbeat_retention_policy_valid{{job="{HEARTBEAT_JOB}"}}'
HEARTBEAT_CREDENTIAL = f'fugue_observation_heartbeat_retention_credential_valid{{job="{HEARTBEAT_JOB}"}}'
HEARTBEAT_SCRAPE = (
    f'up{{job="{HEARTBEAT_JOB}"}} == 1 and on(pod,pod_uid) ({HEARTBEAT_AVAILABLE} == 1) '
    f'and on(pod,pod_uid) ({HEARTBEAT_POLICY} == 1) and on(pod,pod_uid) ({HEARTBEAT_CREDENTIAL} == 1) '
    f'and on(pod,pod_uid) (time() - timestamp({HEARTBEAT_AVAILABLE}) < 90)'
)


def verify(provision, release, previous, current_repo, scrape):
    deployment = provision.get("deployment", "fugue-observation-worker")
    container, = [row for row in deployment["spec"]["template"]["spec"]["containers"] if row["name"] == "observation-worker"]
    worker = {"deployment": "fugue-observation-worker", "container": "observation-worker", "image": container["image"],
              "revision": release, "replicas": 1}
    if not worker["image"].startswith(current_repo + "@"):
        raise ProvisionError("heartbeat worker image differs from the component registry")
    live = verify_workload(provision, worker)
    if checked_rollback(provision, "observation-worker", worker) != previous:
        raise ProvisionError("heartbeat standby inherited a different rollback revision")
    pod, _ = live[2][0]
    base = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy/heartbeat-retention/"
    if provision.kube("get", "--raw", base + "readyz") != "ok":
        raise ProvisionError("heartbeat retention standby readiness unavailable")
    metrics = provision.kube("get", "--raw", base + "metrics").splitlines()
    counters = [line.split()[-1] for line in metrics if line.startswith("fugue_observation_heartbeat_retention_completed_passes ")]
    owners = [owner for owner in ("api", "worker")
              if f'fugue_observation_heartbeat_retention_writer_owner{{owner="{owner}"}} 1.000000' in metrics]
    if len(owners) != 1 or len(counters) != 1 or re.fullmatch(r"[0-9]+\.0{6}", counters[0]) is None:
        raise ProvisionError("heartbeat retention metrics lack persisted writer or progress")
    owner, = owners
    passes = int(counters[0].partition(".")[0])
    verify_collector(provision, scrape, [pod], HEARTBEAT_SCRAPE)
    verify_projected_keys(provision)
    primary = provision.find_primary()
    sql = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT owner || ':' || completed_passes::text
FROM fugue_observation_maintenance.heartbeat_retention_worker_progress;
COMMIT;
""")
    identity, record = sql.splitlines()
    sql_owner, sql_passes = record.split(":")
    if (identity != "1" or owner != sql_owner or not 0 <= passes <= int(sql_passes)
            or (owner == "api" and int(sql_passes) != 0) or provision.find_primary() != primary
            or verify_workload(provision, worker) != live):
        raise ProvisionError("heartbeat writer, CNPG primary or worker changed during verification")
    return {"worker": worker, "deploymentUID": live[0], "generation": live[1], "pods": live[2],
            "rollback": previous, "database": primary, "owner": owner, "completedPasses": int(sql_passes)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("intent", type=Path)
    parser.add_argument("revision")
    parser.add_argument("registry", type=Path)
    parser.add_argument("scrape", type=Path)
    args = parser.parse_args()
    try:
        if not matches(args.revision, COMMIT):
            raise ProvisionError("invalid exact heartbeat standby revision")
        provision = Provision(json.loads(args.database.read_text()))
        intent = json.loads(args.intent.read_text())
        registration, = [row for row in json.loads(args.registry.read_text())["components"] if row["id"] == "observation-worker"]
        repo = registration["artifact"]["repository"]
        scrape = json.loads(args.scrape.read_text())
        previous = (intent["expectedPreviousOciRevision"],
                    repo + "@" + intent["expectedPreviousImageDigest"])
        deadline = time.monotonic() + 90
        while True:
            try:
                print(json.dumps(verify(provision, args.revision, previous, repo, scrape), sort_keys=True))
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
