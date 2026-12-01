"""Observe the live database import boundary and rollback artifacts read-only."""

import argparse
import json
from pathlib import Path
import subprocess

from scripts.provision_database_import_worker import ImportProvision
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_database_import_standby import component_from_receipt, verify_standby, verify_template
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload


RUNTIMES = {
    "api": ("fugue-fugue-api", "api", 2),
    "controller": ("fugue-fugue-controller", "controller", 2),
    "ssh-control": ("fugue-ssh-control", "ssh-control", 1),
}
SCHEMA_PATHS = (
    "internal/store/postgres.go", "internal/store/app_database_import_indexes.go",
    "internal/store/internal/appstatuspg", "internal/store/internal/managedpostgrespg",
    "internal/store/internal/runtimepg",
)
REGISTRY_GC = "fugue-fugue-registry-gc"


def schema_replay_compatible(floor, revision):
    if not matches(floor, COMMIT) or not matches(revision, COMMIT):
        raise ProvisionError("invalid schema replay revision")
    for arguments in (("merge-base", "--is-ancestor", floor, revision),
                      ("diff", "--quiet", floor, revision, "--", *SCHEMA_PATHS)):
        result = subprocess.run(["git", *arguments], capture_output=True, timeout=10)
        if result.returncode == 1:
            return False
        if result.returncode != 0:
            raise ProvisionError("schema replay source could not be verified")
    return True


def observe_runtimes(provision, floor):
    result = {}
    for component, (deployment, container, replicas) in RUNTIMES.items():
        template = provision.get("deployment", deployment)["spec"]["template"]
        revision = template["metadata"]["annotations"]["fugue.pro/oci-revision"]
        images = [item["image"] for item in template["spec"]["containers"] if item["name"] == container]
        if len(images) != 1 or not matches(images[0], IMAGE) or not matches(revision, COMMIT):
            raise ProvisionError(f"{component} has no pinned deployment artifact")
        workload = {"deployment": deployment, "container": container, "replicas": replicas,
                    "image": images[0], "revision": revision}
        live = verify_workload(provision, workload)
        rollback_sha, rollback_image = checked_rollback(provision, component, workload)
        result[component] = {
            "live": {"revision": revision, "image": images[0], "pods": live[2],
                     "schemaReplayCompatible": schema_replay_compatible(floor, revision)},
            "rollback": {"revision": rollback_sha, "image": rollback_image,
                         "schemaReplayCompatible": schema_replay_compatible(floor, rollback_sha)},
        }
    return result


def observe_registry_gc(provision):
    cron = provision.get("cronjob", REGISTRY_GC, optional=True)
    if cron is None:
        return {"present": False}
    if cron["metadata"].get("deletionTimestamp"):
        raise ProvisionError("registry GC is being removed during database import admission")
    container = [item for item in cron["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"]
                 if item["name"] == "registry-gc"]
    if len(container) != 1:
        raise ProvisionError("registry GC container identity changed")
    return {"present": True, "uid": cron["metadata"]["uid"], "generation": cron["metadata"]["generation"],
            "image": container[0]["image"], "suspended": cron["spec"].get("suspend", False),
            "runsStoreMaintenance": any("fugue-registry-maintenance active-imports" in value
                                        for value in container[0].get("command", []) + container[0].get("args", []))}


def observe_database(provision, primary):
    raw = provision.sql(primary[0], f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '250ms';
{provision.identity_sql()}
SELECT json_build_object(
    'owner', fugue_app_db_import_worker.owner_v1(),
    'runtimeRole', pg_get_userbyid(d.datdba),
    'runtimeRoleRestricted', r.rolcanlogin AND NOT (r.rolsuper OR r.rolcreaterole OR r.rolbypassrls)
        AND NOT pg_has_role(d.datdba, current_user, 'MEMBER')
        AND NOT pg_has_role(d.datdba, 'fugue_app_db_import_definer', 'MEMBER'),
    'queueOwner', pg_get_userbyid(q.relowner),
    'metadataOwner', pg_get_userbyid(m.relowner),
    'hasRunningImport', EXISTS (SELECT FROM public.fugue_app_database_import_jobs WHERE status='running'),
    'hasLegacyFence', to_regnamespace('fugue_app_db_import_fence') IS NOT NULL)
FROM pg_database d JOIN pg_roles r ON r.oid=d.datdba
JOIN pg_class q ON q.oid='public.fugue_app_database_import_jobs'::regclass
JOIN pg_class m ON m.oid='public.fugue_meta'::regclass
WHERE d.datname=current_database();
COMMIT;
""").splitlines()
    if len(raw) != 2 or raw[0] != "1":
        raise ProvisionError("database import evidence has no primary identity")
    report = json.loads(raw[1])
    if report["owner"] != "api" or report["hasLegacyFence"] is not False:
        raise ProvisionError("database import is no longer in API-owned standby")
    return report


def observe_handoff(provision, worker, floor):
    primary = provision.find_primary()
    standby = verify_standby(provision, worker)
    rollback_sha, rollback_image = checked_rollback(provision, "database-import-worker", worker,
                                                    verify_template=verify_template)
    runtimes = observe_runtimes(provision, floor)
    registry = observe_registry_gc(provision)
    database = observe_database(provision, primary)
    if (provision.find_primary() != primary or tuple(standby["primary"]) != primary
            or verify_standby(provision, worker) != standby or observe_runtimes(provision, floor) != runtimes
            or observe_registry_gc(provision) != registry
            or checked_rollback(provision, "database-import-worker", worker, verify_template=verify_template)
            != (rollback_sha, rollback_image)):
        raise ProvisionError("database import deployment or primary changed during observation")
    return {"standby": standby, "workerRollback": {"revision": rollback_sha, "image": rollback_image},
            "runtimes": runtimes, "registryGC": registry, "database": database, "writerTransferred": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("worker_receipt", type=Path)
    parser.add_argument("worker_revision")
    parser.add_argument("schema_replay_floor")
    args = parser.parse_args()
    try:
        provision = ImportProvision(json.loads(args.database.read_text()))
        worker = component_from_receipt(json.loads(args.worker_receipt.read_text()), args.worker_revision)
        print(json.dumps(observe_handoff(provision, worker, args.schema_replay_floor), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"database import handoff observation refused: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        parser.exit(1, "database import handoff observation received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
