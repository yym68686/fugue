"""Pause database import claims around a declarative worker replacement."""

import argparse
import json
from pathlib import Path
import re
import time

from scripts.apply_database_import_handoff import read_active_boundary
from scripts.provision_database_import_worker import ImportProvision, INSTALLER
from scripts.provision_observation_worker_database import ProvisionError, ProvisionLockBusy


DRAIN_INSTALLER = INSTALLER.with_name("app_database_import_rollout_drain.sql")
DRAIN_TABLE = "fugue_app_db_import_fence.rollout_drain_v1"
WRITER_LOCK = "hashtextextended('app-database-import/v1/writer', 0)"


def checked_run(release):
    if not re.fullmatch(r"[1-9][0-9]{0,19}:[1-9][0-9]{0,5}", release):
        raise ProvisionError("invalid worker rollout identity")
    return release


def start(provision, primary, release):
    release = checked_run(release)
    if read_active_boundary(provision, primary) is None:
        raise ProvisionError("database import worker is not the active executor")
    sql = DRAIN_INSTALLER.read_text()
    setup = "SET LOCAL search_path = pg_catalog;"
    if sql.count(setup) != 1:
        raise ProvisionError("invalid database import drain installer")
    provision.sql(primary[0], sql.replace(setup, setup + "\n" + provision.identity_sql(), 1), busy_messages=())
    records = provision.sql(primary[0], f"""
BEGIN ISOLATION LEVEL READ COMMITTED;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '250ms';
{provision.identity_sql()}
DO $lock$
BEGIN
    IF NOT pg_try_advisory_xact_lock({WRITER_LOCK}) THEN
        RAISE EXCEPTION 'database import claim gate is busy' USING ERRCODE = '55P03';
    END IF;
END
$lock$;
INSERT INTO {DRAIN_TABLE} AS drain(singleton, release_id, expires_at)
VALUES (true, '{release}', clock_timestamp() + interval '20 minutes')
ON CONFLICT(singleton) DO UPDATE SET release_id = EXCLUDED.release_id, expires_at = EXCLUDED.expires_at
WHERE drain.expires_at <= clock_timestamp()
RETURNING 1;
COMMIT;
""", busy_messages=()).splitlines()
    if records != ["1", "1"]:
        raise ProvisionError("database import claim drain is already held")


def assert_drained(provision, primary, release, minimum=0):
    release = checked_run(release)
    if provision.find_primary() != primary:
        raise ProvisionError("database primary changed during import drain")
    records = provision.sql(primary[0], f"""
BEGIN READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT d.expires_at > clock_timestamp() + make_interval(secs => {int(minimum)}),
    NOT EXISTS (SELECT FROM public.fugue_app_database_import_jobs WHERE status = 'running')
FROM {DRAIN_TABLE} d
WHERE d.release_id = '{release}' AND d.singleton;
COMMIT;
""").splitlines()
    if len(records) != 2 or records[0] != "1" or records[1] not in {"t|t", "t|f"}:
        raise ProvisionError("database import claim drain expired or changed")
    return records[1] == "t|t"


def wait_for_drain(provision, primary, release):
    deadline = time.monotonic() + 90
    while not assert_drained(provision, primary, release, minimum=16 * 60):
        if time.monotonic() >= deadline:
            raise ProvisionError("an import is still running; the worker was not replaced")
        time.sleep(3)


def release_drain(provision, primary, release):
    release = checked_run(release)
    state = read_active_boundary(provision, primary)
    if state is None:
        raise ProvisionError("database import ownership could not be confirmed for drain cleanup")
    present = provision.sql(primary[0], f"""
BEGIN READ ONLY;
{provision.identity_sql()}
SELECT to_regclass('{DRAIN_TABLE}') IS NOT NULL;
COMMIT;
""").splitlines()
    if present == ["1", "f"]:
        return {**state, "claimsPaused": False}
    if present != ["1", "t"]:
        raise ProvisionError("database import claim drain table could not be confirmed")
    records = provision.sql(primary[0], f"""
BEGIN;
SET LOCAL statement_timeout = '3s';
SET LOCAL lock_timeout = '250ms';
{provision.identity_sql()}
DELETE FROM {DRAIN_TABLE} WHERE release_id = '{release}';
SELECT NOT EXISTS (SELECT FROM {DRAIN_TABLE} WHERE expires_at > clock_timestamp());
COMMIT;
""").splitlines()
    if records != ["1", "t"]:
        raise ProvisionError("database import claims are still paused by another rollout")
    if provision.find_primary() != primary or read_active_boundary(provision, primary) != state:
        raise ProvisionError("database import ownership changed during drain cleanup")
    return {**state, "claimsPaused": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("database", type=Path)
    parser.add_argument("release")
    parser.add_argument("mode", choices=("pause", "check", "resume"))
    args = parser.parse_args()
    try:
        provision = ImportProvision(json.loads(args.database.read_text()))
        primary = provision.find_primary()
        if args.mode == "pause":
            for attempt in range(5):
                try:
                    start(provision, primary, args.release)
                except ProvisionLockBusy:
                    if attempt == 4:
                        raise
                    time.sleep(2)
                else:
                    break
            wait_for_drain(provision, primary, args.release)
        elif args.mode == "check":
            if not assert_drained(provision, primary, args.release, minimum=15 * 60):
                raise ProvisionError("an import is still running; the worker was not replaced")
        else:
            print(json.dumps(release_drain(provision, primary, args.release), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"database import rollout drain stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "database import rollout drain received invalid evidence\n")


if __name__ == "__main__":
    main()
