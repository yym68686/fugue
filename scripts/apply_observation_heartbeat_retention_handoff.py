"""Transfer signed heartbeat retention after verifying the live serving and rollback artifacts."""

import argparse
from datetime import datetime
import json
from pathlib import Path
import time

from scripts.apply_observation_sample_retention_handoff import verify_policy
from scripts.apply_observation_writer_handoff import verify_collector
from scripts.provision_observation_heartbeat_retention import INSTALLER, verify_projected_keys
from scripts.provision_observation_worker_database import Provision, ProvisionError, ProvisionLockBusy
from scripts.provision_quality_evidence_retention import worker_binding_sql
from scripts.verify_observation_heartbeat_standby import HEARTBEAT_SCRAPE
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, RELEASE_SCHEMA, load_release, matches, verify_workload


SCHEMA = "fugue.signed-heartbeat-retention-handoff/v1"
ACTIVATION = INSTALLER.with_name("heartbeat_retention_activate.sql")
OWNER_KEY = "observation-retention/heartbeat-writer/v1"
FENCE = """EXISTS (SELECT FROM pg_trigger
WHERE tgrelid = 'public.fugue_audit_events'::regclass
  AND tgname = 'fugue_heartbeat_retention_delete_fence_v1' AND tgenabled = 'A' AND tgtype = 11
  AND tgfoid = 'fugue_observation_maintenance.fence_heartbeat_retention_delete_v1()'::regprocedure)"""
RETRY_DELAYS = (2, 3, 5, 8, 13)


def load_declaration(raw):
    if not (isinstance(raw, dict) and raw.keys() == {"schema", "api", "worker", "apiRollback", "workerRollback"}
            and raw["schema"] == SCHEMA):
        raise ProvisionError("invalid signed heartbeat retention handoff declaration")
    workloads = load_release({"schema": RELEASE_SCHEMA, "api": raw["api"], "worker": raw["worker"]})
    for field, component in (("apiRollback", "api"), ("workerRollback", "worker")):
        rollback = raw[field]
        if (not isinstance(rollback, dict) or rollback.keys() != {"revision", "image"}
                or not matches(rollback["revision"], COMMIT) or not matches(rollback["image"], IMAGE)
                or rollback["revision"] == workloads[component]["revision"]
                or rollback["image"].partition("@")[0] != workloads[component]["image"].partition("@")[0]):
            raise ProvisionError("invalid signed heartbeat retention rollback declaration")
    return {**workloads, "apiRollback": raw["apiRollback"], "workerRollback": raw["workerRollback"]}


def check_workloads(provision, release):
    evidence = {}
    for component, key in (("api", "api"), ("observation-worker", "worker")):
        workload = release[key]
        live = verify_workload(provision, workload)
        rollback = checked_rollback(provision, component, workload)
        declared = release[key + "Rollback"]
        if rollback != (declared["revision"], declared["image"]):
            raise ProvisionError("signed heartbeat retention release monitor has an unexpected rollback artifact")
        evidence[key] = {"live": live, "rollback": declared}
    return evidence


def read_progress(provision, primary):
    proof, record = provision.sql(primary, f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT json_build_object('owner', owner, 'completedAt', completed_at, 'completedPasses', completed_passes,
    'totalDeleted', total_deleted, 'integrityFailures', integrity_failures, 'fence', {FENCE},
    'hasChainCursor', COALESCE((SELECT value <> '' FROM public.fugue_meta
        WHERE key = 'observation-retention/heartbeat-chain-cursor/v1'), false),
    'chainCount', (SELECT count(*) FROM public.fugue_security_audit_chain_state
        WHERE chain_id LIKE 'platform-consumer-heartbeat:%'),
    'transferAt', (SELECT updated_at FROM public.fugue_meta WHERE key = '{OWNER_KEY}'))
FROM fugue_observation_maintenance.heartbeat_retention_worker_progress;
COMMIT;
""").splitlines()
    if proof != "1":
        raise ProvisionError("heartbeat retention database identity was not observed")
    return json.loads(record)


def eligible(progress):
    if progress.get("fence") is not True:
        return False
    if progress["owner"] == "api":
        return progress["transferAt"] is None and progress["completedPasses"] == 0 and progress["completedAt"] is None
    return progress["owner"] == "worker" and bool(progress["transferAt"])


def activation_sql(provision, secret_uid):
    role = provision.config["role"]
    return f"""
BEGIN;
SET LOCAL statement_timeout = '5s';
SET LOCAL lock_timeout = '250ms';
{worker_binding_sql(provision, secret_uid)}
DO $heartbeat_role$
BEGIN
    IF NOT has_function_privilege('{role}', 'fugue_observation_maintenance.read_heartbeat_retention_v1(integer)', 'EXECUTE')
       OR NOT has_function_privilege('{role}', 'fugue_observation_maintenance.finish_heartbeat_retention_v1(text,text[],integer,integer,boolean)', 'EXECUTE')
       OR NOT has_table_privilege('{role}', 'fugue_observation_maintenance.heartbeat_retention_worker_progress', 'SELECT')
       OR EXISTS (SELECT FROM pg_database d JOIN pg_roles r ON r.oid=d.datdba
                  WHERE d.datname=current_database() AND r.rolsuper) THEN
        RAISE EXCEPTION 'signed heartbeat retention database role or worker capability is invalid';
    END IF;
END;
$heartbeat_role$;
{ACTIVATION.read_text()}
COMMIT;
"""


def wait_progress(provision, primary, before, wait_seconds, *, minimum_passes=1):
    deadline = time.monotonic() + wait_seconds
    while True:
        if provision.find_primary() != primary:
            raise ProvisionError("CNPG primary changed after signed heartbeat retention handoff")
        after = read_progress(provision, primary[0])
        if after["owner"] != "worker" or not eligible(after):
            raise ProvisionError("signed heartbeat retention owner or fence is missing")
        if before["owner"] == "worker" and after["transferAt"] != before["transferAt"]:
            raise ProvisionError("signed heartbeat retention ownership epoch changed")
        if after["integrityFailures"] != before["integrityFailures"]:
            raise ProvisionError("worker observed a new signed heartbeat integrity failure")
        if (after["completedPasses"] >= before["completedPasses"] + minimum_passes
                and after["completedAt"] and after["hasChainCursor"]
                and datetime.fromisoformat(after["completedAt"]) >= datetime.fromisoformat(after["transferAt"])):
            return after
        if time.monotonic() >= deadline:
            raise ProvisionError("worker has yet to commit signed heartbeat retention progress")
        time.sleep(5)


def apply(provision, release, scrape, policy):
    workloads = check_workloads(provision, release)
    pods = [name for name, _ in workloads["worker"]["live"][2]]
    verify_collector(provision, scrape, pods, HEARTBEAT_SCRAPE)
    key_versions = verify_projected_keys(provision)
    policy_version = verify_policy(provision, policy)
    if policy.get("observationRetention", {}).get("enabled") is not True:
        raise ProvisionError("signed heartbeat retention policy is disabled")
    primary = provision.find_primary()
    uid, _ = provision.credential(provision.get("secret", provision.config["secret"]))
    for delay in (*RETRY_DELAYS, None):
        if (check_workloads(provision, release) != workloads or verify_projected_keys(provision) != key_versions
                or verify_policy(provision, policy) != policy_version or provision.find_primary() != primary
                or provision.credential(provision.get("secret", provision.config["secret"]))[0] != uid):
            raise ProvisionError("signed heartbeat retention inputs changed during admission")
        before = read_progress(provision, primary[0])
        if not eligible(before):
            raise ProvisionError("signed heartbeat retention owner or fence outside the admitted transition")
        try:
            provision.sql(primary[0], activation_sql(provision, uid), busy_messages=())
            break
        except ProvisionLockBusy:
            if delay is None:
                raise ProvisionError("signed heartbeat retention lock did not clear within budget") from None
            time.sleep(delay)
    # Observe a complete traversal, including wrap and sufficient room to
    # revisit a briefly locked chain. An arbitrary first batch is weak proof.
    minimum_passes = max(1, before["chainCount"] + 2)
    after = wait_progress(provision, primary, before, min(480, 90 + 6 * minimum_passes), minimum_passes=minimum_passes)
    verify_collector(provision, scrape, pods, HEARTBEAT_SCRAPE)
    if check_workloads(provision, release) != workloads:
        raise ProvisionError("workload changed before signed heartbeat retention verification")
    return {"workloads": workloads, "before": before, "after": after}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "declaration", "scrape", "policy"):
        parser.add_argument(name, type=Path)
    parser.add_argument("--apply", action="store_true", required=True)
    args = parser.parse_args()
    try:
        provision = Provision(json.loads(args.database.read_text()))
        release = load_declaration(json.loads(args.declaration.read_text()))
        print(json.dumps(apply(provision, release, json.loads(args.scrape.read_text()), json.loads(args.policy.read_text()))))
    except ProvisionError as err:
        parser.exit(1, f"signed heartbeat retention handoff stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "signed heartbeat retention handoff stopped on missing or malformed evidence\n")


if __name__ == "__main__":
    main()
