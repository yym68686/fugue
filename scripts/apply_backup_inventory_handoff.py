"""Transfer backup inventory after checking live and rollback releases."""

import argparse
from datetime import datetime
import hashlib
import json
from pathlib import Path
import subprocess
import time

from scripts.apply_quality_evidence_retention_handoff import check_source
from scripts.prepare_backup_inventory_credentials import observe_credentials, verify_api_key
from scripts.provision_backup_inventory import INSTALLER, InventoryProvision, KEY_SECRET, ROLE, SCHEMA as ROLE_SCHEMA
from scripts.provision_observation_worker_database import ProvisionError, ProvisionLockBusy, UID
from scripts.verify_backup_inventory_worker import COMPONENT, DEPLOYMENT, REPOSITORY, verify_standby, verify_template
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, RELEASE_SCHEMA, load_release, matches, verify_workload


SCHEMA = "fugue.backup-inventory-writer-handoff/v1"
OWNER = "backup-inventory-writer/v1"
KEY = "observation/v1/" + hashlib.sha256(OWNER.encode()).hexdigest()
API_PATHS = ("internal/api/backup_usage.go", "internal/api/backup_inventory.go",
             "internal/store/backup_inventory_checkpoints.go", "internal/store/backup_worker_credentials.go",
             "internal/store/backup.go", "internal/backupcredential", "internal/backupinventory/service.go",
             "internal/backupusage/inventoryscan")
WORKER_PATHS = ("Dockerfile.backup-inventory-worker", "cmd/fugue-backup-inventory-worker", "internal/backupcredential",
                "internal/backupinventory", "internal/backupusage/inventoryscan", "internal/schemamigrate/backup_inventory_worker.sql")


def parse_declaration(value):
    if (not isinstance(value, dict) or value.keys() != {"schema", "api", "worker", "apiFloor", "workerFloor"}
            or value["schema"] != SCHEMA or not all(matches(value[key], COMMIT) for key in ("apiFloor", "workerFloor"))):
        raise ProvisionError("invalid backup inventory handoff declaration")
    release = load_release({"schema": RELEASE_SCHEMA, "api": value["api"], "worker": value["worker"]})
    for name, expected in (("api", ("fugue-fugue-api", "api", 2, "ghcr.io/yym68686/fugue-api")),
                           ("worker", (DEPLOYMENT, COMPONENT, 1, REPOSITORY))):
        target = release[name]
        actual = (target["deployment"], target["container"], target["replicas"], target["image"].split("@", 1)[0])
        if actual != expected:
            raise ProvisionError("backup inventory handoff must address the declared executors")
    return value


def require_compatible_api_launcher(revision):
    source = subprocess.check_output(["git", "show", f"{revision}:cmd/fugue-api/main.go"], text=True, timeout=10)
    if [line.strip() for line in source.splitlines()].count("go server.StartBackgroundBackupInventory(ctx)") != 1:
        raise ProvisionError("admitted API or its rollback does not launch the fenced legacy inventory")


def check_executors(provision, release, names=("api", "worker")):
    targets = (("api", "api", API_PATHS, verify_api_key), ("worker", COMPONENT, WORKER_PATHS, verify_template))
    result = {}
    for name, component, paths, template in targets:
        if name not in names:
            continue
        target = release[name]
        workload = verify_workload(provision, target, verify_template=template)
        rollback = checked_rollback(provision, component, target, verify_template=template)
        for revision in (target["revision"], rollback[0]):
            check_source(release[name + "Floor"], revision, paths)
            if component == "api":
                require_compatible_api_launcher(revision)
        result[name] = {"workload": workload, "rollback": rollback}
    return result


def observe(provision, primary):
    lines = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT json_build_object('owner',fugue_backup_inventory.owner_v1(),
    'transferAt',(SELECT updated_at FROM public.fugue_meta WHERE key='{KEY}' AND value='worker'),
    'progress',(SELECT row_to_json(p) FROM fugue_backup_inventory.progress p));
COMMIT;
""").splitlines()
    if len(lines) != 2 or lines[0] != "1":
        raise ProvisionError("backup inventory owner could not be observed")
    state = json.loads(lines[1])
    if ((state["owner"] == "api" and state["transferAt"] is None and state["progress"] is None)
            or (state["owner"] == "worker" and state["transferAt"] is not None)):
        return state
    raise ProvisionError("backup inventory owner or progress is invalid")


def activation_sql(provision, uid):
    if not matches(uid, UID):
        raise ProvisionError("invalid backup inventory database Secret identity")
    marker = f"{ROLE_SCHEMA}:{uid}:{hashlib.sha256(INSTALLER.read_bytes()).hexdigest()}"
    return f"""
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL statement_timeout = '18s';
SET LOCAL lock_timeout = '16s';
{provision.identity_sql()}
DO $activate$
BEGIN
    -- Queue the exclusive request so new shared page claims cannot overtake
    -- it. The lock timeout bounds the wait on an existing page.
    PERFORM pg_advisory_xact_lock(hashtextextended('{OWNER}',0));
    IF fugue_backup_inventory.owner_v1()<>'api'
       OR EXISTS (SELECT FROM fugue_backup_inventory.progress)
       OR NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname='{ROLE}' AND r.rolcanlogin AND r.rolconnlimit=6
           AND shobj_description(r.oid,'pg_authid')='{marker}'
           AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
           AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member))) THEN
        RAISE EXCEPTION 'backup inventory standby ownership or database capability changed';
    END IF;
    INSERT INTO public.fugue_meta(key,value,updated_at) VALUES('{KEY}','worker',clock_timestamp())
    ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=EXCLUDED.updated_at WHERE fugue_meta.value='api';
    IF NOT FOUND THEN
        RAISE EXCEPTION 'backup inventory owner changed';
    END IF;
END
$activate$;
COMMIT;
"""


def apply(provision, release, wait_seconds=1020):
    executors = check_executors(provision, release)
    primary = provision.find_primary()
    secret = lambda: provision.credential(provision.get("secret", provision.config["secret"]))[0]
    uid = secret()
    backup_key = provision.get("secret", KEY_SECRET)
    provision.require_backup_key(backup_key)
    deadline = time.monotonic() + 60
    while True:
        before = observe(provision, primary)
        credentials = observe_credentials(provision, primary)
        if credentials["outstanding"] or credentials["backends"] < 1:
            raise ProvisionError("backup inventory handoff needs configured, migrated backends")
        if before["owner"] == "api":
            verify_standby(provision, release["worker"])
        if (secret() != uid or provision.find_primary() != primary or check_executors(provision, release) != executors
                or provision.get("secret", KEY_SECRET)["metadata"]["uid"] != backup_key["metadata"]["uid"]):
            raise ProvisionError("backup inventory workload or credentials changed during handoff admission")
        if before["owner"] == "worker":
            break
        try:
            provision.sql(primary[0], activation_sql(provision, uid), busy_messages=())
            break
        except ProvisionLockBusy:
            if time.monotonic() >= deadline:
                raise ProvisionError("backup inventory did not release its in-flight page") from None
            time.sleep(3)
    deadline = time.monotonic() + wait_seconds
    while True:
        state = observe(provision, primary)
        if state["owner"] != "worker" or provision.find_primary() != primary:
            raise ProvisionError("backup inventory ownership or database changed after handoff")
        progress = state["progress"]
        if (progress and progress["committed_pages"] >= 1
                and datetime.fromisoformat(progress["first_page_at"]) >= datetime.fromisoformat(state["transferAt"])):
            if check_executors(provision, release) != executors:
                raise ProvisionError("backup inventory workload changed before confirming committed progress")
            return {"database": primary, "executors": executors, "state": state, "backends": credentials["backends"]}
        if time.monotonic() >= deadline:
            raise ProvisionError("backup inventory transfer persisted; no successful worker page observed yet")
        time.sleep(10)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("handoff", type=Path)
    args = parser.parse_args()
    try:
        provision = InventoryProvision(json.loads(args.database.read_text()))
        release = parse_declaration(json.loads(args.handoff.read_text()))
        print(json.dumps(apply(provision, release), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"backup inventory handoff stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError, subprocess.SubprocessError):
        parser.exit(1, "backup inventory handoff received missing or malformed evidence\n")


if __name__ == "__main__":
    main()
