"""Validate one already-observed, read-only Passive ASN comparison snapshot."""

import argparse
import json
from pathlib import Path
import time

from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import passive_asn_serving_evidence as serving
from scripts import verify_observation_worker_enrollment as enrolled
from scripts.passive_asn_comparison_access import (
    COLUMN_PRIVILEGES, READ_FUNCTIONS, SCHEMA, TABLE_PRIVILEGES, direct_table_privilege_sql,
)
from scripts.provision_observation_worker_database import ProvisionError
from scripts.verify_observation_worker_enrollment import parse_passive_metrics


def verify_snapshot(raw, now, *, owner, expected_counts=None):
    if owner != "api":
        raise ProvisionError("API must retain the Passive ASN checkpoint")
    rows = parse_passive_metrics(raw)

    def fresh(key, age):
        value = rows.get(key, 0)
        if value <= 0 or not -5 <= now - value <= age:
            raise ProvisionError("Passive ASN comparison metrics are missing or stale")
        return value

    def backend(role, state):
        return rows.get(f'backends{{role="{role}",state="{state}"}}', -1)

    if rows.get('status{status="complete"}') != 1 or rows.get('classification{status="matched"}') != 1:
        raise ProvisionError("Passive ASN has not completed a meaningful comparison")
    front, dns = backend("front", "expected"), backend("dns", "expected")
    wire, asn = backend("dns", "wire_verified"), backend("dns", "asn_verified")
    # These are the maximum admitted route and policy projection sizes.
    if (not 1 <= front <= 32 or not 1 <= dns <= 8 or backend("front", "read") != front or backend("dns", "read") != dns
            or not 0 <= asn <= wire <= dns):
        raise ProvisionError("Passive ASN did not read all expected DNS and Front backends")
    if expected_counts is not None and (front, dns) != expected_counts:
        raise ProvisionError("Passive ASN comparison does not cover the independently observed serving fleet")
    complete_at = fresh("last_complete_timestamp_seconds", 65)
    reference_at = fresh("reference_timestamp_seconds", serving.COMPARISON_REFERENCE_MAX_AGE_SECONDS)
    checked_at = fresh("credential_checked_timestamp_seconds", 65)
    if (not reference_at <= checked_at <= complete_at <= checked_at + 25
            or rows.get("credential_usable") != 1 or len(rows) != 12):
        raise ProvisionError("Passive ASN comparison snapshot is not internally consistent")
    return {"owner": owner, "completedAt": complete_at, "referenceAt": reference_at,
            "frontReads": front, "dnsReads": dns, "dnsWireVerified": wire, "dnsASNVerified": asn,
            "classification": "matched", "dnsDecisionParity": "not_checked",
            "continuousCredentialRenewal": "not_checked"}


def observe_access(provision, primary, *, enabled=True):
    if type(enabled) is not bool:
        raise ProvisionError("expected explicit Passive ASN comparison access mode")
    role = provision.config["role"]
    admitted = ", ".join(f"to_regprocedure('{SCHEMA}.{name}')" for name in READ_FUNCTIONS)
    expected = "true" if enabled else "false"
    records = provision.sql(primary[0], f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
WITH required AS (SELECT unnest(ARRAY[{admitted}]) AS oid)
SELECT fugue_passive_asn.owner_v1()
WHERE has_schema_privilege('{role}', '{SCHEMA}', 'USAGE') IS NOT DISTINCT FROM {expected}
  AND NOT has_schema_privilege('{role}', '{SCHEMA}', 'CREATE')
  AND NOT {direct_table_privilege_sql(role)}
  AND NOT EXISTS (SELECT FROM required WHERE oid IS NULL
        OR has_function_privilege('{role}', oid, 'EXECUTE') IS DISTINCT FROM {expected})
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_proc p WHERE p.pronamespace=to_regnamespace('{SCHEMA}')
      AND p.oid NOT IN (SELECT oid FROM required) AND has_function_privilege('{role}', p.oid, 'EXECUTE'))
  AND NOT EXISTS (SELECT FROM pg_catalog.pg_class c
      WHERE c.relnamespace=to_regnamespace('{SCHEMA}') AND c.relkind IN ('r','p','m','v','f')
        AND (has_table_privilege('{role}', c.oid, '{TABLE_PRIVILEGES}')
          OR has_any_column_privilege('{role}', c.oid, '{COLUMN_PRIVILEGES}')));
COMMIT;
""").splitlines()
    if records != ["1", "api"]:
        raise ProvisionError("Passive ASN reader permissions or API custody do not match")
    return records[1]


def observe_current(provision, rendered, release, candidate, helper_image, check_rollback, *,
                    backends, approved_dns_nodes, observe_serving=serving.discover, clock=time.time):
    """Capture one real snapshot from a pinned comparison Pod, not a renewal run."""
    gate.verify_cluster(provision, release)
    primary = provision.find_primary()

    def check_worker():
        live = enrolled.verify_workload(
            provision, candidate, verify_template=lambda obj, _: enrolled.verify_template(obj, rendered, inventory=True))
        metadata = provision.get("deployment", enrolled.wiring.WORKER)["metadata"]
        if (live[0] != release["worker"]["workloadUID"] or (metadata["uid"], metadata["generation"]) != live[:2]
                or metadata.get("annotations", {}).get("fugue.pro/production-config-sha") != candidate["revision"]):
            raise ProvisionError("observation Worker workload incarnation or config changed")
        pod_name, pod_uid = live[2][0]
        pod = provision.get("pod", pod_name)
        if pod["metadata"]["uid"] != pod_uid or pod["metadata"].get("deletionTimestamp"):
            raise ProvisionError("observation Worker Pod changed")
        enrolled.verify_template(pod, rendered, inventory=True)
        enrolled.verify_running_images(pod, candidate["image"], helper_image)
        account = provision.get("serviceaccount", enrolled.wiring.WORKER)
        if (account["metadata"]["uid"] != release["worker"]["accountUID"]
                or account["metadata"].get("deletionTimestamp") or account.get("secrets") or account.get("imagePullSecrets")
                or account.get("automountServiceAccountToken") is not False):
            raise ProvisionError("observation Worker account changed")
        statuses = enrolled.by_name(pod["status"]["containerStatuses"])
        runtime = {name: (status["containerID"], status["restartCount"], status["state"]["running"]["startedAt"])
                   for name, status in statuses.items()}
        return live, runtime

    before, runtime = check_worker()
    check_rollback()
    owner = observe_access(provision, primary)
    # The production release supplies an independent, exact Service and Pod
    # snapshot. The worker must not define its own required coverage.
    def serving_snapshot(reference_at):
        fleet = observe_serving(provision, primary[0], reference_at, backends, approved_dns_nodes=approved_dns_nodes)
        if (not isinstance(fleet, dict) or fleet.keys() != {"front", "dns"}
                or any(not isinstance(pods, tuple) or not pods or len(set(pods)) != len(pods)
                       for pods in fleet.values()) or not set(fleet["front"]).isdisjoint(fleet["dns"])):
            raise ProvisionError("Passive ASN serving fleet evidence is missing or ambiguous")
        return tuple(tuple(sorted(fleet[role])) for role in ("front", "dns"))

    name, uid = before[2][0]
    path = f"/api/v1/namespaces/{gate.NAMESPACE}/pods/{name}:9090/proxy/passive-asn-shadow/metrics"
    # The first GET identifies the witness; only accept a second GET bracketed
    # by independent fleet snapshots made for that same witness. A later pass
    # that saw a different witness needs a new observation, not the old fleet.
    seed = verify_snapshot(provision.kube("get", "--raw", path), int(clock()), owner=owner)
    fleet = serving_snapshot(seed["referenceAt"])
    raw = provision.kube("get", "--raw", path)
    counts = tuple(len(role) for role in fleet)
    result = verify_snapshot(raw, int(clock()), owner=owner, expected_counts=counts)
    if result["referenceAt"] != seed["referenceAt"]:
        raise ProvisionError("Passive ASN comparison reference changed while gathering evidence")
    if (check_worker() != (before, runtime) or provision.find_primary() != primary
            or observe_access(provision, primary) != owner or serving_snapshot(result["referenceAt"]) != fleet):
        raise ProvisionError("Passive ASN comparison inputs changed while gathering evidence")
    gate.verify_cluster(provision, release)
    check_rollback()
    verify_snapshot(raw, int(clock()), owner=owner, expected_counts=counts)
    return {**result, "podUID": uid, "generation": before[1], "revision": candidate["revision"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("metrics", type=Path)
    parser.add_argument("--observed-owner", required=True, help="owner independently read from the same production check")
    args = parser.parse_args()
    try:
        with args.metrics.open("rb") as snapshot:
            raw = snapshot.read(16_385).decode("ascii")
        print(json.dumps(verify_snapshot(raw, int(time.time()), owner=args.observed_owner), sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"Passive ASN comparison refused: {err}\n")
    except (OSError, UnicodeError):
        parser.exit(1, "Passive ASN comparison snapshot is unreadable\n")


if __name__ == "__main__":
    main()
