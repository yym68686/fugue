"""Verify enrollment-only Pods without granting them inventory or data access."""

import argparse
import json
from pathlib import Path
import re
import time

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import prepare_observation_worker_diagnostic_wiring as wiring
from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


HELPER = r"ghcr\.io/yym68686/fugue-observation-identity@sha256:[0-9a-f]{64}"


def by_name(rows):
    result = {row["name"]: row for row in rows}
    if len(result) != len(rows):
        raise ProvisionError("duplicate named Worker configuration")
    return result


def probe_defaults(config):
    if config is None:
        return None
    # These are the Kubernetes API defaults on the existing worker.
    result = {"timeoutSeconds": 1, "periodSeconds": 10, "successThreshold": 1, "failureThreshold": 3, **config}
    if "httpGet" in result:
        result["httpGet"] = {"scheme": "HTTP", **result["httpGet"]}
    return result


def volume_defaults(config):
    # Kubernetes defaults file modes for the two inherited Worker volumes.
    # Normalize only omitted API defaults; preserve all explicit source fields.
    for source in ("configMap", "secret", "projected"):
        if source in config:
            return {**config, source: {"defaultMode": 420, **config[source]}}
    return config


def verify_template(template, rendered):
    """Check the applied Pod as well as its Deployment (admission may differ)."""
    spec, expected = template["spec"], rendered["spec"]
    if (spec.get("serviceAccountName") != wiring.WORKER or spec.get("automountServiceAccountToken") is not False
            or any(spec.get(k) for k in ("hostNetwork", "hostPID", "hostIPC", "shareProcessNamespace",
                                        "initContainers", "ephemeralContainers", "imagePullSecrets"))):
        raise ProvisionError("enrollment Worker is outside its declared isolation")
    security = spec["securityContext"]
    if any(security.get(k) != expected["securityContext"].get(k) for k in
           ("runAsNonRoot", "runAsUser", "runAsGroup", "fsGroup", "seccompProfile")):
        raise ProvisionError("enrollment Worker runtime identity differs")

    actual_volumes = by_name(spec["volumes"])
    declared_volumes = by_name(expected["volumes"])
    if ({n: volume_defaults(v) for n, v in actual_volumes.items()}
            != {n: volume_defaults(v) for n, v in declared_volumes.items()}):
        raise ProvisionError("enrollment Worker has undeclared credential volumes")
    token_sources = [name for name, volume in actual_volumes.items()
                     for source in volume.get("projected", {}).get("sources", []) if "serviceAccountToken" in source]
    if token_sources != ["passive-asn-enrollment"]:
        raise ProvisionError("enrollment Worker projects an undeclared token")

    actual_containers = by_name(spec["containers"])
    declared_containers = by_name(expected["containers"])
    if actual_containers.keys() != declared_containers.keys() or actual_containers.keys() != {wiring.CONTAINER, wiring.RENEWER}:
        raise ProvisionError("enrollment Worker has unexpected containers")
    for name, container in actual_containers.items():
        expected_container = declared_containers[name]
        fields = ("args", "command", "env", "envFrom", "securityContext")
        if (any(container.get(k) != expected_container.get(k) for k in fields)
                or any(probe_defaults(container.get(k)) != probe_defaults(expected_container.get(k))
                       for k in ("readinessProbe", "livenessProbe", "startupProbe"))
                or container.get("volumeDevices") or container.get("securityContext", {}).get("privileged")
                or name == wiring.RENEWER and container.get("image") != expected_container["image"]):
            raise ProvisionError("enrollment Worker process or permissions differ")
        def mounts(config):
            return by_name([{"readOnly": False, **item} for item in config.get("volumeMounts", [])])
        if mounts(container) != mounts(expected_container):
            raise ProvisionError("enrollment Worker mounts do not match the declared credential recipients")


def verify_running_images(pod, worker_image, helper_image):
    declared = {wiring.CONTAINER: worker_image, wiring.RENEWER: helper_image}
    actual = by_name(pod["status"].get("containerStatuses", []))
    if (actual.keys() != declared.keys() or any(
            c.get("ready") is not True or not c.get("containerID") or c.get("state", {}).get("running") is None
            or c.get("imageID", "").removeprefix("docker-pullable://") != declared[name]
            for name, c in actual.items())):
        raise ProvisionError("the pinned Worker and renewal images are not both running")


def read_enrollment_metrics(raw, now, *, expect_usable):
    if len(raw) > 16_384:
        raise ProvisionError("enrollment metrics exceeded the expected response bound")
    prefix = "fugue_passive_asn_shadow_"
    rows = {}
    for line in raw.splitlines():
        if not line.startswith(prefix):
            continue
        full_metric, _, value = line.partition(" ")
        metric = full_metric.removeprefix(prefix)
        if metric in rows or not re.fullmatch(r"(0|[1-9][0-9]{0,12})\.0{6}", value):
            raise ProvisionError("malformed or duplicate enrollment metric")
        rows[metric] = int(value.partition(".")[0])
    required = {
        'status{status="enrollment_only"}': 1,
        'classification{status="not_compared"}': 1,
        "last_complete_timestamp_seconds": 0,
        "reference_timestamp_seconds": 0,
        "credential_usable": int(expect_usable),
        **{f'backends{{role="{role}",state="{state}"}}': 0
           for role, states in (("front", ("expected", "read")), ("dns", ("expected", "read", "wire_verified", "asn_verified")))
           for state in states},
    }
    checked_at = rows.pop("credential_checked_timestamp_seconds", 0)
    if rows != required or checked_at == 0 or not -5 <= now - checked_at <= 65:
        raise ProvisionError("Worker did not report fresh enrollment-only evidence")
    return {"credentialUsable": expect_usable, "checkedAt": checked_at, "collectionEnabled": False}


def verify_manifest(before, forward, helper_image):
    if not matches(helper_image, HELPER):
        raise ProvisionError("renewal helper is not pinned to the isolated issuer repository")
    expected = wiring.prepare(before, renewer_image=helper_image, trust="fugue-observation-identity-r1",
                              origin=f"https://fugue-observation-identity.{gate.NAMESPACE}.svc:8443")
    if expected != forward:
        raise ProvisionError("Worker enrollment release changes more than the credential-only projection")
    return next(item for item in expected["items"] if item["kind"] == "Deployment")["spec"]["template"]


def verify_no_shadow_grants(provision, primary):
    gate.observe_custody(provision, primary)
    role = provision.config["role"]
    results = provision.sql(primary[0], f"""
BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY;
SET LOCAL statement_timeout = '3s';
{provision.identity_sql()}
SELECT 1 / CASE WHEN fugue_passive_asn.owner_v1() = 'api'
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.route_inventory_v1()', 'EXECUTE')
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.client_mapping_v1()', 'EXECUTE')
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.dns_candidates_v1(text)', 'EXECUTE')
  AND NOT has_function_privilege('{role}', 'fugue_passive_asn.claim_checkpoint_v1()', 'EXECUTE')
  THEN 1 ELSE 0 END;
COMMIT;
""").splitlines()
    if results != ["1", "1"]:
        raise ProvisionError("Worker acquired a Passive ASN inventory or coordination capability")


def verify_issuer(provision, release, network, helper_image, revision):
    if not matches(revision, COMMIT):
        raise ProvisionError("enrollment requires an exact released renewal image")
    workload = {"deployment": issuer.WORKLOAD, "container": issuer.standby.COMPONENT,
                "revision": revision, "replicas": 1, "image": helper_image}
    issuer.verify_network_peer(provision, network)
    live = issuer.active_identity(provision, release, network, workload)
    deployment = provision.get("deployment", issuer.WORKLOAD)
    metadata = deployment["metadata"]
    if (metadata["uid"], metadata["generation"]) != tuple(live[:2]) or metadata.get("annotations", {}).get("fugue.pro/production-config-sha") != revision:
        raise ProvisionError("verified issuer config or workload changed")
    issuer.verified_public_trust(provision)
    return live


def observe(provision, rendered, release, candidate, helper_image, previous_pod_uid, *, expect_usable=False):
    gate.verify_cluster(provision, release)
    primary = provision.find_primary()

    def check_pods():
        live = verify_workload(provision, candidate, verify_template=lambda obj, _: verify_template(obj, rendered))
        pod_name, pod_uid = live[2][0]
        if live[0] != release["worker"]["workloadUID"] or pod_uid == previous_pod_uid:
            raise ProvisionError("the intended observation Worker Pod was not replaced")
        deployment = provision.get("deployment", wiring.WORKER)
        metadata = deployment["metadata"]
        if (metadata["uid"], metadata["generation"]) != tuple(live[:2]) or metadata.get("annotations", {}).get("fugue.pro/production-config-sha") != candidate["revision"]:
            raise ProvisionError("enrollment Worker config or workload changed")
        pod = provision.get("pod", pod_name)
        if pod["metadata"]["uid"] != pod_uid or pod["metadata"].get("deletionTimestamp"):
            raise ProvisionError("the observed enrollment-only Pod changed")
        verify_template(pod, rendered)
        verify_running_images(pod, candidate["image"], helper_image)
        account = provision.get("serviceaccount", wiring.WORKER)
        meta = account["metadata"]
        if (meta["uid"] != release["worker"]["accountUID"] or meta.get("deletionTimestamp")
                or account.get("automountServiceAccountToken") is not False
                or account.get("secrets") or account.get("imagePullSecrets")):
            raise ProvisionError("the worker service account has an implicit credential or changed incarnation")
        return live

    live = check_pods()
    previous = release["worker"]
    if checked_rollback(provision, "observation-worker", candidate) != (previous["revision"], previous["image"]):
        raise ProvisionError("enrollment-only release does not preserve the exact verified standby rollback")
    name, uid = live[2][0]
    path = f"/api/v1/namespaces/{gate.NAMESPACE}/pods/{name}:9090/proxy/passive-asn-shadow/metrics"
    metrics = read_enrollment_metrics(provision.kube("get", "--raw", path), int(time.time()), expect_usable=expect_usable)
    verify_no_shadow_grants(provision, primary)
    gate.verify_cluster(provision, release)
    if check_pods() != live or provision.find_primary() != primary:
        raise ProvisionError("enrollment Worker or database changed while gathering evidence")
    return {**metrics, "podUID": uid, "deploymentUID": live[0], "workerRevision": candidate["revision"],
            "workerImage": candidate["image"], "renewerImage": helper_image, "passiveASNOwner": "api"}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("before_manifest", type=Path)
    parser.add_argument("forward_manifest", type=Path)
    parser.add_argument("--helper-image", required=True)
    parser.add_argument("--phase", choices=("manifest", "preflight", "verify"), default="manifest")
    parser.add_argument("--database", type=Path)
    parser.add_argument("--enrollment", type=Path)
    parser.add_argument("--network", type=Path)
    parser.add_argument("--issuer-revision")
    parser.add_argument("--before", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--revision")
    args = parser.parse_args()
    try:
        rendered = verify_manifest(json.loads(args.before_manifest.read_text()), json.loads(args.forward_manifest.read_text()),
                                   args.helper_image)
        if args.phase == "manifest":
            return
        provision = issuer.EnrollmentProvision(json.loads(args.database.read_text()))
        release = gate.load_declaration(json.loads(args.enrollment.read_text()))
        network = issuer.load_network(json.loads(args.network.read_text()))
        issuer_before = verify_issuer(provision, release, network, args.helper_image, args.issuer_revision)
        if args.phase == "preflight":
            worker_before = gate.observe(provision, release)["worker"]
            primary = provision.find_primary()
            verify_no_shadow_grants(provision, primary)
            if provision.find_primary() != primary or verify_issuer(provision, release, network, args.helper_image, args.issuer_revision) != issuer_before:
                raise ProvisionError("issuer or primary changed while gathering rollout prerequisites")
            print(json.dumps({"previousPodUID": worker_before["podUID"], "issuerPodUID": issuer_before[2][0][1]}, sort_keys=True))
            return
        receipt = json.loads(args.receipt.read_text())
        before = json.loads(args.before.read_text())
        if (not matches(args.revision, COMMIT) or receipt["component"] != "observation-worker"
                or receipt["configSha"] != args.revision or receipt["ociRevision"] != args.revision
                or not matches(receipt["immutableRef"], gate.IMAGE) or not matches(before["previousPodUID"], UID)
                or before["issuerPodUID"] != issuer_before[2][0][1]):
            raise ProvisionError("enrollment Worker evidence lacks the exact build and previously active Pod")
        candidate = {"deployment": wiring.WORKER, "container": wiring.CONTAINER, "replicas": 1,
                     "revision": args.revision, "image": receipt["immutableRef"]}
        output = observe(provision, rendered, release, candidate, args.helper_image, before["previousPodUID"])
        if verify_issuer(provision, release, network, args.helper_image, args.issuer_revision) != issuer_before:
            raise ProvisionError("issuer changed during Worker enrollment verification")
        print(json.dumps(output, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"enrollment Worker verification stopped: {err}\n")
    except (AttributeError, KeyError, TypeError, ValueError, OSError):
        parser.exit(1, "enrollment Worker verification could not prove exact inputs or runtime\n")


if __name__ == "__main__":
    main()
