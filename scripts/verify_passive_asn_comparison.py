"""Validate one already-observed, read-only Passive ASN comparison snapshot."""

import argparse
import json
from pathlib import Path
import sys
import time

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import passive_asn_inventory_access as inventory
from scripts import passive_asn_serving_evidence as serving
from scripts import verify_observation_worker_enrollment as enrolled
from scripts import verify_passive_asn_worker_binding as binding
from scripts.passive_asn_comparison_access import (
    COLUMN_PRIVILEGES, READ_FUNCTIONS, SCHEMA, TABLE_PRIVILEGES, direct_table_privilege_sql,
)
from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_worker_enrollment import parse_passive_metrics
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches


# The staged Worker starts a pass every 30s with a 24s collection budget.
POST_GRANT_WAIT_SECONDS = 60
POST_GRANT_POLL_SECONDS = 2


def verify_snapshot(raw, now, *, owner, expected_counts=None, started_after=None):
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
    if started_after is not None and (type(started_after) is not int or not 0 < started_after < checked_at <= now):
        raise ProvisionError("Passive ASN comparison did not start after the current access grant")
    return {"owner": owner, "completedAt": complete_at, "referenceAt": reference_at,
            "collectionStartedAt": checked_at,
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


def require_closed_trial_acl(provision, primary):
    """Check the durable ACL fence without taking authority or closing a trial."""
    def read(query):
        return provision.sql(primary[0], f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL search_path = pg_catalog;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
{query}
COMMIT;
""").splitlines()

    # Probe the catalog first to distinguish a schema rollout that has not
    # reached production from a fence present but held by an existing trial.
    if read(f"""SELECT 'ready' FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE c.oid = to_regclass('{SCHEMA}.comparison_trial_acl')
  AND c.relkind = 'r' AND c.relpersistence = 'p' AND c.relowner = n.nspowner;""") != ["1", "ready"]:
        raise ProvisionError("Passive ASN trial ACL fence is not installed on the bound database")

    role = provision.config["role"]
    if read(f"""SELECT 'closed' WHERE NOT EXISTS (
    SELECT FROM {SCHEMA}.comparison_trial_acl WHERE reader_role = '{role}' AND NOT closed
);""") != ["1", "closed"]:
        raise ProvisionError("an existing Passive ASN trial ACL requires recovery before comparison")


def worker_snapshot(provision, rendered, release, candidate, helper_image):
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


def worker_metrics(provision, name):
    path = f"/api/v1/namespaces/{gate.NAMESPACE}/pods/{name}:9090/proxy/passive-asn-shadow/metrics"
    return provision.kube("get", "--raw", path)


def verify_denied_snapshot(raw, now, *, expect_usable):
    """Observe the comparison binary with no data authority, not enrollment mode."""
    rows = parse_passive_metrics(raw)
    checked_at = rows.pop("credential_checked_timestamp_seconds", 0)
    expected = {
        'status{status="input_unavailable"}': 1,
        'classification{status="not_compared"}': 1,
        "last_complete_timestamp_seconds": 0,
        "reference_timestamp_seconds": 0,
        "credential_usable": int(expect_usable),
        **{f'backends{{role="{role}",state="{state}"}}': 0
           for role, states in (("front", ("expected", "read")), ("dns", ("expected", "read", "wire_verified", "asn_verified")))
           for state in states},
    }
    if rows != expected or checked_at <= 0 or not -5 <= now - checked_at <= 65:
        raise ProvisionError("comparison Worker did not report fresh, denied input and zero backend reads")
    return {"checkedAt": checked_at, "credentialUsable": expect_usable}


def observe_denied_current(provision, rendered, release, candidate, helper_image, check_rollback, *,
                           check_inventory_denied, expect_usable, clock=time.time):
    """Verify the staged comparison Pod while both authority grants are absent."""
    if type(expect_usable) is not bool:
        raise ProvisionError("expected explicit comparison credential usability")
    gate.verify_cluster(provision, release)
    primary = provision.find_primary()
    args = provision, rendered, release, candidate, helper_image
    before = worker_snapshot(*args)
    live, _ = before
    name, uid = live[2][0]
    check_rollback()
    check_inventory_denied()
    owner = observe_access(provision, primary, enabled=False)
    raw = worker_metrics(provision, name)
    verify_denied_snapshot(raw, int(clock()), expect_usable=expect_usable)
    if (worker_snapshot(*args) != before or provision.find_primary() != primary
            or observe_access(provision, primary, enabled=False) != owner):
        raise ProvisionError("comparison Worker or authority changed during denied observation")
    check_inventory_denied()
    check_rollback()
    gate.verify_cluster(provision, release)
    # The access and rollback checks can outlast a metric's freshness
    # budget. Take a new point-in-time measurement after those checks,
    # rather than extending the budget on the old sample.
    raw = worker_metrics(provision, name)
    if worker_snapshot(*args) != before or provision.find_primary() != primary:
        raise ProvisionError("comparison Worker or primary changed at denied observation readback")
    return {**verify_denied_snapshot(raw, int(clock()), expect_usable=expect_usable),
            "owner": owner, "podUID": uid, "generation": live[1], "revision": candidate["revision"]}


def staged_candidate(receipt, revision, incumbent):
    if (not isinstance(receipt, dict) or not matches(revision, COMMIT) or revision == incumbent["revision"]
            or receipt.get("apiVersion") != "release.fugue.dev/v2"
            or receipt.get("kind") != "ImmutableComponentArtifactReceipt"
            or receipt.get("component") != "observation-worker"
            or any(receipt.get(key) != revision for key in ("sourceSha", "configSha", "ociRevision"))
            or not matches(receipt.get("immutableRef"), gate.IMAGE)
            or receipt["immutableRef"].split("@") != [receipt.get("repository"), receipt.get("topDigest")]
            or receipt["immutableRef"] == incumbent["image"]):
        raise ProvisionError("staged comparison must identify a distinct exact Observation Worker build")
    return {**incumbent, "revision": revision, "image": receipt["immutableRef"]}


def staging_inputs(standby_manifest, enrolled_manifest, comparison_manifest, release, admission, helper_image):
    enrollment = gate.load_declaration(release)
    admission = binding.load_declaration(admission)
    incumbent = binding.exact_worker(enrollment, admission)
    enrolled_template = enrolled.verify_manifest(standby_manifest, enrolled_manifest, helper_image)
    rendered = enrolled.verify_comparison_manifest(standby_manifest, enrolled_manifest, comparison_manifest, helper_image)
    return enrollment, incumbent, enrolled_template, rendered


def verify_no_inventory(provision, account_uid, dns_nodes):
    def review(request):
        # SubjectAccessReview does not persist state or issue a credential.
        return json.loads(provision.kube("create", "-f", "-", "-o", "json", body=json.dumps(request)))

    account = provision.get("serviceaccount", enrolled.wiring.WORKER)
    inventory.verify_permissions(gate.NAMESPACE, account, account_uid, dns_nodes, enabled=False, review=review)


def preflight_stage(provision, *, standby_manifest, enrolled_manifest, comparison_manifest, release,
                    admission, intent, helper_image, dns_nodes):
    """Check the enrolled predecessor and denied privileges before staging."""
    enrollment, incumbent, template, _ = staging_inputs(
        standby_manifest, enrolled_manifest, comparison_manifest, release, admission, helper_image)
    if (intent.get("component") != "observation-worker" or intent.get("expectedPreviousPresent") is not True
            or intent.get("supersedesFailedConfigSha") or intent.get("rollback") != "previous-git-lkg"
            or any(intent.get(field) != incumbent["revision"] for field in (
                    "expectedPreviousConfigSha", "expectedPreviousManifestSha", "expectedPreviousOciRevision"))
            or intent.get("expectedPreviousImageDigest") != incumbent["image"].split("@", 1)[1]):
        raise ProvisionError("comparison stage must name the exact enrolled Worker as its rollback")
    primary = provision.find_primary()
    owner = observe_access(provision, primary, enabled=False)
    verify_no_inventory(provision, enrollment["worker"]["accountUID"], dns_nodes)
    worker = enrolled.observe(provision, template, enrollment, incumbent, helper_image, "", expect_usable=True)
    verify_no_inventory(provision, enrollment["worker"]["accountUID"], dns_nodes)
    if provision.find_primary() != primary or observe_access(provision, primary, enabled=False) != owner:
        raise ProvisionError("Passive ASN primary or authority changed during staging preflight")
    return {"owner": owner, "worker": worker, "comparisonRead": False, "checkpointWrite": False,
            "continuousCredentialRenewal": "not_checked"}


def observe_staged(provision, *, standby_manifest, enrolled_manifest, comparison_manifest, release,
                   admission, receipt, revision, helper_image, dns_nodes, expect_usable, before):
    """Verify the exact comparison image and rollback template with no grants."""
    enrollment, incumbent, enrolled_template, rendered = staging_inputs(
        standby_manifest, enrolled_manifest, comparison_manifest, release, admission, helper_image)
    candidate = staged_candidate(receipt, revision, incumbent)
    prior = before["worker"]
    if (before["owner"] != "api" or prior["workerRevision"] != incumbent["revision"]
            or prior["workerImage"] != incumbent["image"] or prior["renewerImage"] != helper_image
            or prior["deploymentUID"] != enrollment["worker"]["workloadUID"]
            or not matches(prior["podUID"], UID) or type(prior["generation"]) is not int or prior["generation"] < 1):
        raise ProvisionError("staged comparison requires current preflight evidence for the enrolled Worker")

    def rollback():
        floor = checked_rollback(
            provision, "observation-worker", candidate,
            verify_template=lambda obj, _: enrolled.verify_template(obj, rendered, inventory=True),
            verify_lkg_template=lambda obj, _: enrolled.verify_template(obj, enrolled_template),
        )
        if floor != (incumbent["revision"], incumbent["image"]):
            raise ProvisionError("staged comparison does not roll back to the exact enrolled Worker")

    def inventory_denied():
        verify_no_inventory(provision, enrollment["worker"]["accountUID"], dns_nodes)

    result = observe_denied_current(provision, rendered, enrollment, candidate, helper_image, rollback,
                                    check_inventory_denied=inventory_denied, expect_usable=expect_usable)
    if result["podUID"] == prior["podUID"] or result["generation"] <= prior["generation"]:
        raise ProvisionError("staged comparison did not replace the enrolled Worker Pod")
    return {**result, "image": candidate["image"], "rollbackRevision": incumbent["revision"],
            "rollbackImage": incumbent["image"], "comparisonRead": False, "checkpointWrite": False,
            "continuousCredentialRenewal": "not_checked"}


def comparison_seed(read_metrics, *, owner, started_after, clock, monotonic, sleep):
    """Wait for the first published pass from this grant, never retry a fresh refusal."""
    if started_after is None:
        return verify_snapshot(read_metrics(), int(clock()), owner=owner)
    if type(started_after) is not int or not 0 < started_after <= int(clock()):
        raise ProvisionError("Passive ASN comparison needs the current access grant timestamp")
    deadline = monotonic() + POST_GRANT_WAIT_SECONDS
    while monotonic() < deadline:
        raw = read_metrics()
        now = int(clock())
        checked = parse_passive_metrics(raw).get("credential_checked_timestamp_seconds", 0)
        if not 0 < checked <= now:
            raise ProvisionError("Passive ASN comparison pass timestamp is missing or invalid")
        remaining = deadline - monotonic()
        if remaining <= 0:
            break
        if checked > started_after:
            return verify_snapshot(raw, now, owner=owner, started_after=started_after)
        sleep(min(POST_GRANT_POLL_SECONDS, remaining))
    raise ProvisionError("Passive ASN did not publish a pass after the current access grant within 60 seconds")


def observe_current(provision, rendered, release, candidate, helper_image, check_rollback, *,
                    backends, approved_dns_nodes, started_after=None, observe_serving=serving.discover,
                    clock=time.time, monotonic=time.monotonic, sleep=time.sleep):
    """Capture one real snapshot from a pinned comparison Pod, not a renewal run."""
    gate.verify_cluster(provision, release)
    primary = provision.find_primary()
    args = provision, rendered, release, candidate, helper_image

    before, runtime = worker_snapshot(*args)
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
    # Poll only until the Worker publishes a pass started after the grant.
    # Its pre-grant, denied result can still be served while collecting.
    # Keep this distinct from the independent fleet check and verify the same
    # process on both sides. A different witness needs a new observation.
    seed = comparison_seed(lambda: worker_metrics(provision, name), owner=owner, started_after=started_after,
                           clock=clock, monotonic=monotonic, sleep=sleep)
    fleet = serving_snapshot(seed["referenceAt"])
    raw = worker_metrics(provision, name)
    counts = tuple(len(role) for role in fleet)
    result = verify_snapshot(raw, int(clock()), owner=owner, expected_counts=counts, started_after=started_after)
    if result["referenceAt"] != seed["referenceAt"]:
        raise ProvisionError("Passive ASN comparison reference changed while gathering evidence")
    if (worker_snapshot(*args) != (before, runtime) or provision.find_primary() != primary
            or observe_access(provision, primary) != owner or serving_snapshot(result["referenceAt"]) != fleet):
        raise ProvisionError("Passive ASN comparison inputs changed while gathering evidence")
    gate.verify_cluster(provision, release)
    check_rollback()
    verify_snapshot(raw, int(clock()), owner=owner, expected_counts=counts, started_after=started_after)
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


def staged_main(argv, *, preflight=False):
    parser = argparse.ArgumentParser(description=(preflight_stage if preflight else observe_staged).__doc__)
    for name in ("database", "standby-manifest", "enrolled-manifest", "comparison-manifest",
                 "release", "admission", "intent" if preflight else "receipt"):
        parser.add_argument("--" + name, required=True, type=Path)
    parser.add_argument("--helper-image", required=True)
    parser.add_argument("--dns-node", required=True, action="append")
    if not preflight:
        parser.add_argument("--before", required=True, type=Path)
        parser.add_argument("--revision", required=True)
        parser.add_argument("--credential", required=True, choices=("usable", "unavailable"))
    args = parser.parse_args(argv)

    def read(path):
        return json.loads(path.read_text())

    try:
        provision = issuer.EnrollmentProvision(read(args.database))
        common = dict(
            standby_manifest=read(args.standby_manifest), enrolled_manifest=read(args.enrolled_manifest),
            comparison_manifest=read(args.comparison_manifest), release=read(args.release),
            admission=read(args.admission), helper_image=args.helper_image, dns_nodes=args.dns_node,
        )
        if preflight:
            result = preflight_stage(provision, **common, intent=read(args.intent))
        else:
            result = observe_staged(provision, **common, receipt=read(args.receipt), revision=args.revision,
                                    expect_usable=args.credential == "usable", before=read(args.before))
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"Passive ASN staging observation refused: {err}\n")
    except (AttributeError, KeyError, OSError, TypeError, ValueError):
        parser.exit(1, "Passive ASN staging observation received missing or malformed evidence\n")


if __name__ == "__main__":
    if sys.argv[1:2] in (["stage-preflight"], ["staged"]):
        staged_main(sys.argv[2:], preflight=sys.argv[1] == "stage-preflight")
    else:
        main()
