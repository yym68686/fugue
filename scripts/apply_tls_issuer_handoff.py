"""Transfer automatic certificate issuance after verifying both live and rollback workloads."""

import argparse
import hashlib
import json
from pathlib import Path
import subprocess
import time

from scripts.provision_observation_worker_database import ProvisionError, ProvisionLockBusy, UID
from scripts.provision_tls_issuer import CAPABILITIES, INSTALLER, ROLE, SCHEMA, SECRET, SQL_SCHEMA, TLSProvision
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, IMAGE, matches, verify_workload
from scripts.verify_tls_issuer import COMPONENT, component_from_receipt, observe_owner, observe_release, verify_template


ACTIVATION = INSTALLER.with_name("tls_issuer_activate.sql")


def activation_sql(provision, uid):
    if not matches(uid, UID):
        raise ProvisionError("invalid TLS issuer credential UID")
    marker = f"{SCHEMA}:{uid}:{hashlib.sha256(INSTALLER.read_bytes()).hexdigest()}"
    capabilities = ", ".join(f"'{signature}'" for signature in CAPABILITIES)
    source = ACTIVATION.read_text()
    setup = "SET LOCAL search_path = pg_catalog;"
    if source.count(setup) != 1:
        raise ProvisionError("invalid TLS issuer transfer transaction")
    guard = f"""
{provision.identity_sql()}
SELECT 1 / CASE WHEN EXISTS (
    SELECT FROM pg_namespace n JOIN pg_roles r ON r.oid=n.nspowner
    WHERE n.nspname='{SQL_SCHEMA}' AND r.rolsuper AND obj_description(n.oid,'pg_namespace')='{marker}'
) AND EXISTS (
    SELECT FROM pg_roles r WHERE r.rolname='{ROLE}' AND shobj_description(r.oid,'pg_authid')='{marker}'
        AND r.rolcanlogin AND NOT (r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication)
        AND NOT EXISTS (SELECT FROM pg_auth_members m WHERE r.oid IN (m.roleid,m.member))
) AND NOT EXISTS (
    SELECT FROM unnest(ARRAY[{capabilities}]) AS capability(signature)
    WHERE NOT COALESCE(has_function_privilege('{ROLE}', to_regprocedure('{SQL_SCHEMA}.' || capability.signature), 'EXECUTE'), false)
) THEN 1 ELSE 0 END;
"""
    return source.replace(setup, setup + "\n" + guard, 1)


def verify_api(provision, floor):
    deployment = "fugue-fugue-api"
    template = provision.get("deployment", deployment)["spec"]["template"]
    source = template["metadata"]["annotations"]["fugue.pro/oci-revision"]
    images = [item["image"] for item in template["spec"]["containers"] if item["name"] == "api"]
    if len(images) != 1 or not matches(images[0], IMAGE) or not matches(source, COMMIT):
        raise ProvisionError("API workload is missing a pinned revision or image")
    workload = {"deployment": deployment, "container": "api", "replicas": 2, "revision": source, "image": images[0]}
    running = verify_workload(provision, workload)
    rollback_revision, rollback_image = checked_rollback(provision, "api", workload)
    for revision in (source, rollback_revision):
        if not matches(floor, COMMIT) or not matches(revision, COMMIT):
            raise ProvisionError("invalid API TLS compatibility revision")
        result = subprocess.run(["git", "merge-base", "--is-ancestor", floor, revision], capture_output=True, timeout=10)
        if result.returncode != 0:
            raise ProvisionError("the API or its actual rollback predates the TLS transaction fence")
    return {"image": images[0], "revision": source, "pods": running[2],
            "rollback": {"image": rollback_image, "revision": rollback_revision}}


def verify_worker_rollback(provision, worker, rollback):
    expected = rollback["revision"], rollback["image"]
    if checked_rollback(provision, COMPONENT, worker, verify_template=verify_template) != expected:
        raise ProvisionError("the exact rollback worker is unavailable")
    if worker["revision"] == rollback["revision"] or worker["image"] == rollback["image"]:
        raise ProvisionError("the standby and rollback TLS artifacts are identical")


def transfer(provision, worker, rollback, api_floor, *, record_boundary):
    primary = provision.find_primary()
    api = verify_api(provision, api_floor)
    verify_worker_rollback(provision, worker, rollback)
    state = observe_owner(provision, primary)
    if state["owner"] == "api":
        standby = observe_release(provision, worker, expected_owner="api")
        uid, _ = provision.credential(provision.get("secret", SECRET))
        body = activation_sql(provision, uid)
        for attempt in range(12):
            if (provision.find_primary() != primary or verify_api(provision, api_floor) != api
                    or verify_workload(provision, worker, verify_template=verify_template)[2] != standby["pods"]):
                raise ProvisionError("the admitted API, worker or database primary changed during transfer")
            verify_worker_rollback(provision, worker, rollback)
            try:
                provision.sql(primary[0], body, busy_messages=())
            except ProvisionLockBusy:
                if attempt == 11:
                    raise ProvisionError("a TLS issuance transaction or reservation is still active") from None
                time.sleep(5)
            else:
                break
        state = observe_owner(provision, primary)
    if state["owner"] != "worker" or not state["fenced"] or not state["transferUnix"]:
        raise ProvisionError("TLS ownership and the metadata fence do not agree")
    report = {**state, "api": api, "worker": worker, "workerRollback": rollback,
              "writerTransferred": True, "activePassObserved": False}
    record_boundary(report)
    active = observe_release(provision, worker, expected_owner="worker", after=state["transferUnix"])
    if (provision.find_primary() != primary or verify_api(provision, api_floor) != api
            or any(active[key] != value for key, value in state.items())):
        raise ProvisionError("the API, database or ownership changed after transfer")
    verify_worker_rollback(provision, worker, rollback)
    return {**report, **active, "activePassObserved": True}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("database", "receipt", "rollback_receipt", "boundary"):
        parser.add_argument(name, type=Path)
    for name in ("source", "rollback_source", "api_floor"):
        parser.add_argument(name)
    args = parser.parse_args()
    try:
        provision = TLSProvision(json.loads(args.database.read_text()))
        worker = component_from_receipt(json.loads(args.receipt.read_text()), args.source)
        rollback = component_from_receipt(json.loads(args.rollback_receipt.read_text()), args.rollback_source)

        def record_boundary(report):
            args.boundary.write_text(json.dumps(report, sort_keys=True) + "\n")

        print(json.dumps(transfer(provision, worker, rollback, args.api_floor, record_boundary=record_boundary), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"TLS issuer transfer stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError, subprocess.TimeoutExpired):
        parser.exit(1, "TLS issuer transfer received malformed or unavailable evidence\n")


if __name__ == "__main__":
    main()
