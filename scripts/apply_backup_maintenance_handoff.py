"""Transfer backup maintenance and verify a completed read-only storage job."""

import argparse
import hashlib
import json
from pathlib import Path
import secrets
import subprocess
import time

from scripts.apply_backup_execution_handoff import COMPONENT, verify_worker_template
from scripts.apply_quality_evidence_retention_handoff import check_source
from scripts.provision_backup_execution import MAINTENANCE_INSTALLER, MAINTENANCE_MARKER_FUNCTION, SCHEMA as DATABASE_SCHEMA, ExecutionProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_backup_execution_continuity import verify_api_execution_disabled
from scripts.verify_backup_execution_rollout import TARGETS, verify_maintenance_template
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, RELEASE_SCHEMA, load_release, matches, verify_workload


SCHEMA = "fugue.backup-maintenance-handoff/v1"
OWNER = "backup-maintenance-writer/v1"
EXECUTION_OWNER = "backup-execution/owner/v1"
LEGACY_LOCK = "fugue-storage-maintenance-v1"
PROBE = "backup-maintenance-handoff/job/v1"
API_PATHS = (
    "cmd/fugue-api/main.go", "internal/api/storage_maintenance.go", "internal/api/longhorn_reconcile.go",
    "internal/store/storage_maintenance.go", "internal/store/storage_maintenance_owner.go",
    "internal/store/backup_retention_reconcile.go", "internal/store/backup.go", "internal/storagemaintenance",
)
WORKER_PATHS = ("cmd/fugue-backup-execution-worker", "internal/backupworker", "internal/storagemaintenance",
                "internal/store/backup_maintenance_worker.go", "internal/store/backup_execution_worker.go",
                "internal/store/backupexecutionpg", "internal/store/internal/backupfence",
                "internal/store/internal/backuppg", "internal/schemamigrate/backup_maintenance_worker.sql")


def declaration(raw):
    floors = {"apiFloor", "workerFloor", "workerRollbackFloor"}
    if (not isinstance(raw, dict) or raw.keys() != {"schema", "api", "worker"} | floors
            or raw["schema"] != SCHEMA or not all(matches(raw[field], COMMIT) for field in floors)):
        raise ProvisionError("invalid backup maintenance handoff declaration")
    release = load_release({"schema": RELEASE_SCHEMA, "api": raw["api"], "worker": raw["worker"]})
    for name, component in (("api", "api"), ("worker", COMPONENT)):
        target = release[name]
        deployment, container, replicas, repository = TARGETS[component]
        if (target["deployment"], target["container"], target["replicas"], target["image"].split("@", 1)[0]) != (
                deployment, container, replicas, f"ghcr.io/yym68686/{repository}"):
            raise ProvisionError("maintenance handoff addresses a different executor")
    return raw


def worker_template(template, target):
    verify_worker_template(template, target)
    verify_maintenance_template(template, target)


def executors(provision, release):
    result = {}
    for name, component, paths, check in (
            ("api", "api", API_PATHS, verify_api_execution_disabled),
            ("worker", COMPONENT, WORKER_PATHS, worker_template)):
        target = release[name]
        live = verify_workload(provision, target, verify_template=check)
        rollback = checked_rollback(provision, component, target, verify_template=check)
        check_source(release[f"{name}Floor"], target["revision"], paths)
        rollback_floor = release["workerRollbackFloor"] if name == "worker" else release["apiFloor"]
        check_source(rollback_floor, rollback[0], paths)
        result[name] = {"live": live, "rollback": rollback}
    [(pod, _)] = result["worker"]["live"][2]
    path = f"/api/v1/namespaces/{provision.config['namespace']}/pods/{pod}:9090/proxy/readyz"
    if provision.kube("get", "--raw", path) != "ok":
        raise ProvisionError("backup worker readiness endpoint failed")
    return result


def transfer_sql(provision):
    marker = f"{DATABASE_SCHEMA}:maintenance:{hashlib.sha256(MAINTENANCE_INSTALLER.read_bytes()).hexdigest()}"
    suffix = secrets.token_hex(6)
    return rf"""BEGIN;
SET LOCAL statement_timeout='5s';
SET LOCAL lock_timeout='250ms';
SET LOCAL search_path=pg_catalog;
{provision.identity_sql()}
SELECT pg_try_advisory_xact_lock(hashtextextended('{LEGACY_LOCK}',0))
   AND pg_try_advisory_xact_lock(hashtextextended('{OWNER}',0))
   AND pg_try_advisory_xact_lock_shared(hashtextextended('{EXECUTION_OWNER}',0)) AS drained \gset
\if :drained
DO $transfer$
DECLARE
    moment timestamptz := clock_timestamp();
    job_id text := 'storage_job_' || extract(epoch FROM moment)::bigint || '_{suffix}';
    existing text := fugue_backup_execution.maintenance_owner_v1();
BEGIN
    IF fugue_backup_execution.owner_v1() <> 'worker'
        OR obj_description(to_regprocedure('{MAINTENANCE_MARKER_FUNCTION}'),'pg_proc') IS DISTINCT FROM '{marker}'
        OR COALESCE((SELECT value FROM public.fugue_meta WHERE key='storage-maintenance-writer/v1'),'api') <> 'api' THEN
        RAISE EXCEPTION 'incompatible backup maintenance ownership or installed capability';
    END IF;
    IF existing = 'worker' AND EXISTS (SELECT FROM public.fugue_meta WHERE key='{PROBE}') THEN
        RETURN;
    END IF;
    IF existing <> 'api' OR EXISTS (SELECT FROM public.fugue_meta WHERE key='{PROBE}') THEN
        RAISE EXCEPTION 'unexpected prior backup maintenance handoff';
    END IF;
    INSERT INTO public.fugue_meta(key,value,updated_at) VALUES ('{OWNER}','worker',moment)
    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=EXCLUDED.updated_at
    WHERE fugue_meta.value='api';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'backup maintenance owner changed';
    END IF;
    INSERT INTO public.fugue_storage_maintenance_jobs(id,kind,scope_id,status,updated_at,body)
    VALUES(job_id,'retention','','queued',moment,jsonb_build_object('id',job_id,'kind','retention','execute',false,
           'status','queued','attempts',0,'created_at',moment,'updated_at',moment));
    INSERT INTO public.fugue_meta(key,value,updated_at) VALUES ('{PROBE}',job_id,moment);
END
$transfer$;
COMMIT;
\echo committed
\else
ROLLBACK;
\echo busy
\endif
"""


def observe(provision, primary):
    lines = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout='3s';
{provision.identity_sql()}
SELECT json_build_object('owner',fugue_backup_execution.maintenance_owner_v1(),
    'executionOwner',fugue_backup_execution.owner_v1(),'transferredAt',owner.updated_at,
    'jobId',job.id,'status',job.status,'attempts',job.body->'attempts',
    'preview',job.body->'result'->'preview','jobUpdatedAt',job.updated_at,
    'boundPreview',COALESCE(job.kind='retention' AND job.scope_id='' AND job.body->>'execute'='false'
        AND (job.body->>'created_at')::timestamptz=owner.updated_at AND probe.updated_at=owner.updated_at,false))
FROM (SELECT 1) source
LEFT JOIN public.fugue_meta owner ON owner.key='{OWNER}' AND owner.value='worker'
LEFT JOIN public.fugue_meta probe ON probe.key='{PROBE}'
LEFT JOIN public.fugue_storage_maintenance_jobs job ON job.id=probe.value;
COMMIT;
""").splitlines()
    if len(lines) != 2 or lines[0] != "1":
        raise ProvisionError("backup maintenance status could not be read")
    return json.loads(lines[1])


def apply(provision, release, *, drain_seconds=240, witness_seconds=300):
    live = executors(provision, release)
    primary = provision.find_primary()
    if provision.enabled_state() != "worker":
        raise ProvisionError("backup execution must remain worker-owned")
    before = observe(provision, primary)
    if before["owner"] not in ("api", "worker") or before["executionOwner"] != "worker":
        raise ProvisionError("backup maintenance has an unexpected owner")

    def same_production():
        if provision.find_primary() != primary or executors(provision, release) != live:
            raise ProvisionError("database or backup workloads changed during maintenance handoff")

    drain_until = time.monotonic() + drain_seconds
    while before["owner"] == "api":
        same_production()
        result = provision.sql(primary[0], transfer_sql(provision)).splitlines()
        if result == ["1", "committed"]:
            break
        if result != ["1", "busy"] or time.monotonic() >= drain_until:
            raise ProvisionError("backup maintenance did not drain or transfer status is unknown")
        time.sleep(4)
    witness_until = time.monotonic() + witness_seconds
    while True:
        if provision.find_primary() != primary:
            raise ProvisionError("database primary changed after maintenance transfer")
        status = observe(provision, primary)
        if (status["owner"] != "worker" or status["executionOwner"] != "worker"
                or not status["boundPreview"] or status["status"] == "failed"):
            raise ProvisionError("maintenance ownership or the durable preview is invalid; inspect the live owner before retrying")
        if status["status"] == "succeeded" and status["preview"] is True and status["attempts"] >= 1:
            same_production()
            return {"schema": SCHEMA, "before": before, "after": status, "database": primary, "executors": live}
        if time.monotonic() >= witness_until:
            raise ProvisionError("worker owns maintenance but has not finished the durable preview")
        time.sleep(5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("handoff", type=Path)
    args = parser.parse_args()
    try:
        provision = ExecutionProvision(json.loads(args.database.read_text()))
        release = declaration(json.loads(args.handoff.read_text()))
        print(json.dumps(apply(provision, release), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup maintenance handoff stopped: {err}\n")
    except (AttributeError, IndexError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        parser.exit(1, "backup maintenance handoff received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
