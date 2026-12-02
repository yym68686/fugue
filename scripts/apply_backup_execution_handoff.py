"""Transfer backup execution only after checking both online and rollback executors."""

import argparse
import json
import selectors
import subprocess
import time
from pathlib import Path

from scripts.apply_quality_evidence_retention_handoff import check_source
from scripts.prepare_backup_inventory_credentials import BACKUP_ENV, observe_credentials, verify_api_key
from scripts.provision_backup_execution import ExecutionProvision, SECRET as EXECUTION_SECRET
from scripts.provision_backup_execution_source import SECRET as SOURCE_SECRET, SourceProvision, source_config
from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, RELEASE_SCHEMA, load_release, matches, verify_workload


SCHEMA = "fugue.backup-execution-writer-handoff/v1"
COMPONENT = "backup-execution-worker"
LEASE = "fugue-fugue-control-plane-db-backup"
OWNER = "backup-execution/owner/v1"
SCAN = "backup-execution/scan/v1"
LOCKS = (OWNER, "fugue-backup-artifact-physical-gc-v1", "fugue-backup-failed-run-object-gc-v1",
         "fugue-backup-longhorn-error-gc-v1")
API_PATHS = ("cmd/fugue-api/main.go", "internal/api/backup.go", "internal/api/backup_lease.go",
             "internal/api/backup_retirement.go", "internal/api/longhorn_backup.go", "internal/api/longhorn_backup_coordination.go",
             "internal/api/longhorn_cleanup.go", "internal/api/longhorn_error_gc.go", "internal/api/storage_maintenance.go",
             "internal/backupworker", "internal/store/backup.go", "internal/store/backup_execution_owner.go",
             "internal/store/contract/backup.go", "internal/store/internal/backupfence")
WORKER_PATHS = ("Dockerfile.backup-execution-worker", "cmd/fugue-backup-execution-worker", "internal/backupworker",
                "internal/store/backup.go", "internal/store/backup_execution_worker.go",
                "internal/store/backup_execution_cleanup_worker.go", "internal/store/backup_execution_source.go",
                "internal/store/backupexecutionpg", "internal/store/internal/appstatuspg/deletion.go",
                "internal/store/internal/backuppg", "internal/store/internal/workspacetransfer/snapshots.go",
                "internal/store/contract/backup.go", "internal/store/internal/backupfence",
                "internal/schemamigrate/backup_execution_worker.sql", "internal/schemamigrate/backup_execution_cleanup_worker.sql")


def declaration(raw):
    floors = ("apiForwardFloor", "apiRollbackFloor", "workerFloor")
    if (not isinstance(raw, dict) or raw.keys() != {"schema", "api", "worker", "leaseUID", *floors}
            or raw["schema"] != SCHEMA or not all(matches(raw[key], COMMIT) for key in floors)
            or not matches(raw["leaseUID"], UID)):
        raise ProvisionError("invalid backup execution handoff declaration")
    release = load_release({"schema": RELEASE_SCHEMA, "api": raw["api"], "worker": raw["worker"]})
    for name, expected in (("api", ("fugue-fugue-api", "api", 2, "ghcr.io/yym68686/fugue-api")),
                           ("worker", ("fugue-" + COMPONENT, COMPONENT, 1, "ghcr.io/yym68686/fugue-" + COMPONENT))):
        target = release[name]
        if (target["deployment"], target["container"], target["replicas"], target["image"].split("@", 1)[0]) != expected:
            raise ProvisionError("backup execution handoff must address the declared executors")
    return raw


def verify_worker_template(template, target):
    [container] = template["spec"]["containers"]
    if container["name"] != target["container"]:
        raise ProvisionError("backup execution uses a different runtime container")
    env = {entry["name"]: entry for entry in container["env"]}
    if (len(env) != len(container["env"]) or env.get("FUGUE_BACKUP_EXECUTION_MODE", {}).get("value") != "enabled"
            or env.get("FUGUE_BACKUP_EXECUTION_POD_UID", {}).get("valueFrom", {}).get("fieldRef", {}).get("fieldPath") != "metadata.uid"
            or env.get("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAME", {}).get("value") != LEASE
            or env.get("FUGUE_CONTROL_PLANE_BACKUP_COORDINATION_LEASE_NAMESPACE", {}).get("value") != "fugue-system"):
        raise ProvisionError("backup execution or its rollback cannot own work under the shared Lease")
    for variable, secret in (("FUGUE_BACKUP_EXECUTION_DATABASE_URL", EXECUTION_SECRET),
                             ("FUGUE_CONTROL_PLANE_BACKUP_SOURCE_DATABASE_URL", SOURCE_SECRET)):
        if env.get(variable) != {"name": variable, "valueFrom": {"secretKeyRef": {"name": secret, "key": "database-url"}}}:
            raise ProvisionError("backup execution does not use the dedicated database credentials")
    if env.get(BACKUP_ENV["name"]) != BACKUP_ENV:
        raise ProvisionError("backup execution does not use the bound backup credential envelope")


def verify_executors(provision, release):
    api, worker = release["api"], release["worker"]
    live_api = verify_workload(provision, api, verify_template=verify_api_key)
    live_worker = verify_workload(provision, worker, verify_template=verify_worker_template)
    api_rollback = checked_rollback(provision, "api", api, verify_template=verify_api_key)
    worker_rollback = checked_rollback(provision, COMPONENT, worker, verify_template=verify_worker_template)
    check_source(release["apiForwardFloor"], api["revision"], API_PATHS)
    check_source(release["apiRollbackFloor"], api_rollback[0], API_PATHS)
    for revision in (worker["revision"], worker_rollback[0]):
        check_source(release["workerFloor"], revision, WORKER_PATHS)
    pod, _ = live_worker[2][0]
    if provision.kube("get", "--raw", f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy/readyz") != "ok":
        raise ProvisionError("backup execution worker readiness endpoint failed")
    return {"api": live_api, "worker": live_worker, "apiRollback": api_rollback, "workerRollback": worker_rollback}


def observe(provision, primary):
    result = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout='3s';
{provision.identity_sql()}
SELECT json_build_object('owner',fugue_backup_execution.owner_v1(),
    'transferredAt',(SELECT updated_at FROM public.fugue_meta WHERE key='{OWNER}' AND value='worker'),
    'scanAt',(SELECT updated_at FROM public.fugue_meta WHERE key='{SCAN}'),
    'scanPod',(SELECT value FROM public.fugue_meta WHERE key='{SCAN}'),
    'scanAfterTransfer',COALESCE((SELECT scan.updated_at >= own.updated_at
       FROM public.fugue_meta scan CROSS JOIN public.fugue_meta own WHERE scan.key='{SCAN}' AND own.key='{OWNER}'),false));
COMMIT;
""").splitlines()
    if len(result) != 2 or result[0] != "1":
        raise ProvisionError("backup execution ownership evidence could not be read")
    value = json.loads(result[1])
    if (value["owner"] == "api" and value["transferredAt"] is None and value["scanAt"] is None
            or value["owner"] == "worker" and value["transferredAt"] is not None):
        return value
    raise ProvisionError("backup execution ownership evidence is invalid")


def locked_sql(provision):
    locks = "\n".join(rf"""
SELECT pg_try_advisory_xact_lock(hashtextextended('{key}',0)) AS acquired \gset
\if :acquired
\else
\echo draining
\quit
\endif""" for key in LOCKS)
    return rf"""BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL statement_timeout='5s';
SET LOCAL idle_in_transaction_session_timeout='25s';
SET LOCAL search_path=pg_catalog;
{provision.identity_sql()}
{locks}
SELECT fugue_backup_execution.owner_v1()='api' AND NOT EXISTS (
    SELECT FROM public.fugue_backup_runs WHERE status='running') AS drained \gset
\if :drained
\echo admission-locked
\else
\echo draining
\quit
\endif
""".encode()


COMMIT_SQL = rf"""
INSERT INTO public.fugue_meta(key,value,updated_at) VALUES('{OWNER}','worker',clock_timestamp())
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=EXCLUDED.updated_at
WHERE fugue_meta.value='api';
COMMIT;
\echo committed
""".encode()


def require_clear_lease(provision, uid):
    lease = provision.get("lease", LEASE)
    meta = lease.get("metadata", {})
    if meta.get("uid") != uid or meta.get("deletionTimestamp") or not meta.get("resourceVersion"):
        raise ProvisionError("shared backup Lease identity changed")
    return meta["resourceVersion"] if lease["spec"].get("holderIdentity") in (None, "") else None


def psql_command(provision, primary):
    return [provision.kubectl, "--request-timeout=25s", "-n", provision.config["namespace"],
            "exec", "-i", primary[0], "-c", "postgres", "--", "psql", "-XAtqw", "-v", "ON_ERROR_STOP=1",
            "-U", "postgres", "-d", provision.config["database"]]


def try_transfer(provision, primary, lease_uid, *, command=psql_command):
    # Keep PostgreSQL's admission and cleanup locks held during the Kubernetes
    # Lease read. Closing the pipe before COMMIT rolls the transaction back.
    args = command(provision, primary)
    with subprocess.Popen(args, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, bufsize=0) as process:
        try:
            process.stdin.write(locked_sql(provision))
            with selectors.DefaultSelector() as events:
                events.register(process.stdout, selectors.EVENT_READ)
                deadline = time.monotonic() + 10
                evidence = b""
                while time.monotonic() < deadline and events.select(max(0, deadline - time.monotonic())):
                    data = process.stdout.read(128)
                    if not data:
                        break
                    evidence += data
                    if evidence == b"1\ndraining\n":
                        return None
                    if evidence == b"1\nadmission-locked\n":
                        break
                    if len(evidence) > 128:
                        break
                if evidence != b"1\nadmission-locked\n":
                    raise ProvisionError("database did not confirm the locked backup admission")
            resource_version = require_clear_lease(provision, lease_uid)
            if resource_version is None:
                return None
            process.stdin.write(COMMIT_SQL)
            out, _ = process.communicate(timeout=10)
            if process.returncode != 0 or out != b"committed\n":
                raise ProvisionError("backup execution owner commit could not be confirmed")
            return resource_version
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=2)
                except subprocess.TimeoutExpired:
                    process.kill()


def apply(provision, release):
    executors = verify_executors(provision, release)
    primary = provision.find_primary()
    source = SourceProvision(source_config(provision.config), kubectl=provision.kubectl)
    credential_ids = lambda: (provision.credential(provision.get("secret", EXECUTION_SECRET))[0],
                              source.credential(source.get("secret", SOURCE_SECRET))[0])
    credentials = credential_ids()
    before = observe(provision, primary)
    if provision.enabled_state() != before["owner"]:
        raise ProvisionError("backup execution capabilities changed before admission")
    lease_version = None
    drain_until = time.monotonic() + 240
    while before["owner"] == "api":
        envelope = observe_credentials(provision, primary)
        if envelope["outstanding"]:
            raise ProvisionError("backup execution has unmigrated storage credentials")
        if (provision.find_primary() != primary or verify_executors(provision, release) != executors
                or credential_ids() != credentials):
            raise ProvisionError("backup execution releases or database changed during admission")
        lease_version = try_transfer(provision, primary, release["leaseUID"])
        if lease_version is not None:
            break
        if time.monotonic() >= drain_until:
            raise ProvisionError("backup work did not drain with the API still owning execution")
        time.sleep(5)
        before = observe(provision, primary)
    scan_until = time.monotonic() + 180
    while True:
        state = observe(provision, primary)
        if state["owner"] != "worker" or provision.find_primary() != primary:
            raise ProvisionError("backup execution ownership or database changed after transfer")
        if state["scanAfterTransfer"] and any(state["scanPod"] == uid for _, uid in executors["worker"][2]):
            if verify_executors(provision, release) != executors:
                raise ProvisionError("backup executors changed before confirming persisted worker work")
            return {"before": before, "after": state, "database": primary, "executors": executors, "leaseVersion": lease_version}
        if time.monotonic() >= scan_until:
            raise ProvisionError("backup execution owner is worker but a committed queue scan is missing")
        time.sleep(5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("handoff", type=Path)
    args = parser.parse_args()
    try:
        provision = ExecutionProvision(json.loads(args.database.read_text()))
        print(json.dumps(apply(provision, declaration(json.loads(args.handoff.read_text()))), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup execution handoff stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        parser.exit(1, "backup execution handoff received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
