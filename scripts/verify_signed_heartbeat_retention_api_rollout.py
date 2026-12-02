"""Observe worker-owned signed heartbeat retention through an independent API rollout."""

import argparse
import json
from pathlib import Path

from scripts.apply_observation_heartbeat_retention_handoff import eligible, load_declaration, read_progress, wait_progress
from scripts.apply_observation_sample_retention_handoff import verify_policy
from scripts.apply_observation_writer_handoff import verify_collector
from scripts.provision_observation_heartbeat_retention import verify_projected_keys
from scripts.provision_observation_worker_database import Provision, ProvisionError
from scripts.provision_storage_lifecycle_audit import parse_config as parse_api_database
from scripts.verify_observation_heartbeat_standby import HEARTBEAT_SCRAPE
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import verify_workload
from scripts.verify_storage_audit_api_rollout import api_target


def grant_status_read(provision, api_database, expected_primary):
    config = parse_api_database(api_database)
    if any(config[field] != provision.config[field]
           for field in ("namespace", "cluster", "clusterUID", "systemID", "database")):
        raise ProvisionError("heartbeat diagnostics API role references a different database")
    role = config["apiRole"]
    primary = provision.find_primary()
    if list(primary) != expected_primary or role == provision.config["role"]:
        raise ProvisionError("heartbeat diagnostics must use the observed primary and a separate API role")
    provision.sql(primary[0], f"""
BEGIN;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '250ms';
{provision.identity_sql()}
DO $status$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = '{role}' AND rolcanlogin AND NOT rolsuper)
       OR (SELECT owner FROM fugue_observation_maintenance.heartbeat_retention_worker_progress) IS DISTINCT FROM 'worker'
       OR has_schema_privilege('{role}', 'fugue_observation_maintenance', 'CREATE')
       OR has_function_privilege('{role}', 'fugue_observation_maintenance.read_heartbeat_retention_v1(integer)', 'EXECUTE')
       OR has_function_privilege('{role}', 'fugue_observation_maintenance.finish_heartbeat_retention_v1(text,text[],integer,integer,boolean)', 'EXECUTE') THEN
        RAISE EXCEPTION 'API heartbeat diagnostics role or writer is not read-only';
    END IF;
END;
$status$;
GRANT USAGE ON SCHEMA fugue_observation_maintenance TO {role};
GRANT SELECT ON fugue_observation_maintenance.heartbeat_retention_worker_progress TO {role};
SET LOCAL ROLE {role};
SELECT 1 / CASE WHEN EXISTS (SELECT FROM fugue_observation_maintenance.heartbeat_retention_worker_progress
    WHERE owner = 'worker' AND completed_passes > 0) THEN 1 ELSE 0 END;
COMMIT;
""")


def continuity(provision, release, intent, policy, scrape, receipt=None, before=None):
    primary = provision.find_primary()
    key_versions = verify_projected_keys(provision)
    policy_version = verify_policy(provision, policy)
    worker = verify_workload(provision, release["worker"])
    baseline = api_target(release, intent, None)
    target = api_target(release, intent, receipt)
    api = verify_workload(provision, target)
    rollback = checked_rollback(provision, "api", target)
    progress = read_progress(provision, primary[0])
    if not eligible(progress) or progress["owner"] != "worker" or progress["completedPasses"] < 1:
        raise ProvisionError("signed heartbeat retention worker has no active durable progress")
    if before:
        if (before["primary"] != list(primary) or before["keys"] != list(key_versions)
                or before["policy"] != list(policy_version) or before["worker"] != [list(pod) for pod in worker[2]]
                or {uid for _, uid in before["api"]} & {uid for _, uid in api[2]}
                or rollback != (baseline["revision"], baseline["image"])
                or progress["transferAt"] != before["progress"]["transferAt"]
                or progress["completedPasses"] < before["progress"]["completedPasses"]
                or progress["integrityFailures"] != before["progress"]["integrityFailures"]):
            raise ProvisionError("worker, owner, database, policy, keys or exact API rollback changed")
        after_replacement = progress
        progress = wait_progress(provision, primary, after_replacement, 150)
    else:
        after_replacement = None
    verify_collector(provision, scrape, [pod for pod, _ in worker[2]], HEARTBEAT_SCRAPE)
    if (provision.find_primary() != primary or verify_projected_keys(provision) != key_versions
            or verify_policy(provision, policy) != policy_version or verify_workload(provision, target) != api
            or verify_workload(provision, release["worker"]) != worker):
        raise ProvisionError("workload or prerequisites changed while measuring signed heartbeat retention")
    return {"primary": primary, "keys": key_versions, "policy": policy_version, "worker": worker[2],
            "api": api[2], "afterReplacement": after_replacement, "progress": progress, "apiRollback": rollback}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "declaration", "intent", "policy", "scrape"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--api-receipt", type=Path)
    parser.add_argument("--before", type=Path)
    parser.add_argument("--grant-status-read", type=Path)
    args = parser.parse_args()
    if (args.before is None) != (args.api_receipt is None):
        parser.error("the final observation requires both the baseline and the exact API receipt")
    if args.grant_status_read and args.before:
        parser.error("the read-only grant is prepared only before deployment")
    try:
        provision = Provision(json.loads(args.database.read_text()))
        release = load_declaration(json.loads(args.declaration.read_text()))
        intent = json.loads(args.intent.read_text())
        policy = json.loads(args.policy.read_text())
        scrape = json.loads(args.scrape.read_text())
        receipt = json.loads(args.api_receipt.read_text()) if args.api_receipt else None
        before = json.loads(args.before.read_text()) if args.before else None
        observation = continuity(provision, release, intent, policy, scrape, receipt, before)
        if args.grant_status_read:
            grant_status_read(provision, json.loads(args.grant_status_read.read_text()), list(observation["primary"]))
        print(json.dumps(observation, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"signed heartbeat rollout verification stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "signed heartbeat rollout verification received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
