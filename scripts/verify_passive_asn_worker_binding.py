"""Proof for a binding-only release of an already-running observation Worker."""

import argparse
from copy import deepcopy
import hashlib
from ipaddress import IPv4Address
import json
from pathlib import Path
import subprocess
import time

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import verify_observation_worker_enrollment as worker
from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_rollback_floor import checked_rollback
from scripts.verify_observation_writer_handoff import COMMIT, controlled_by, matches


def load_declaration(value):
    required = {"schema", "workerRevision", "workerImage", "workerReleasePodUID"}
    if (not isinstance(value, dict)
            or not required <= value.keys() <= required | {"continuousRenewalObservation"}
            or value.get("continuousRenewalObservation", "required") not in ("required", "skipped")
            or value["schema"] != "fugue.passive-asn-worker-binding/v1"
            or not matches(value["workerRevision"], COMMIT)
            or not matches(value["workerImage"], gate.IMAGE)
            or not matches(value["workerReleasePodUID"], UID)):
        raise ProvisionError("Worker binding does not identify a verified rollout")
    return value


def requires_continuous_renewal(admission):
    return admission.get("continuousRenewalObservation", "required") == "required"


def exact_worker(standby, admission):
    old = standby["worker"]
    for key, declared in (("revision", "workerRevision"), ("image", "workerImage")):
        if old[key] == admission[declared]:
            raise ProvisionError("new binding must not admit the replaced Worker")
    return {"deployment": gate.WORKER, "container": worker.wiring.CONTAINER, "replicas": 1,
            "revision": admission["workerRevision"], "image": admission["workerImage"]}


def binding_release(standby, admission):
    target = exact_worker(standby, admission)
    return {**standby, "worker": {**standby["worker"], "revision": target["revision"], "image": target["image"]}}


def render(previous, standby, network, admission):
    """Change only the binding projection; retain the old immutable ConfigMap."""
    issuer.check_manifest(previous, standby, network)
    result = deepcopy(previous)
    resources = {(obj["kind"], obj["metadata"]["name"]): obj for obj in result["items"]}
    spec = resources["Deployment", issuer.WORKLOAD]["spec"]["template"]["spec"]
    mount = next(v for v in spec["volumes"] if v["name"] == "bindings")
    mount["configMap"]["name"] = issuer.WORKER_V2_BINDINGS
    next_binding = deepcopy(resources["ConfigMap", issuer.BINDINGS])
    next_binding["metadata"]["name"] = issuer.WORKER_V2_BINDINGS
    next_binding["data"]["bindings.json"] = json.dumps(issuer.binding_map(binding_release(standby, admission)),
                                                        sort_keys=True, separators=(",", ":"))
    old_index = next(i for i, item in enumerate(result["items"])
                     if item["kind"] == "ConfigMap" and item["metadata"]["name"] == issuer.BINDINGS)
    result["items"].insert(old_index + 1, next_binding)
    return result


def verify_manifest(previous, forward, standby, network, admission):
    if forward != render(previous, standby, network, admission):
        raise ProvisionError("issuer binding rollout changes dependencies beyond the exact Worker enrollment")


def verify_transition(previous, forward, standby, network, admission, origin=None):
    if origin is None:
        verify_manifest(previous, forward, standby, network, admission)
        return False
    if previous != forward:
        raise ProvisionError("binary-only issuer release must preserve the entire binding resource set")
    verify_manifest(origin, forward, standby, network, admission)
    return True


def read_binding_origin(rollback_revision):
    if not matches(rollback_revision, COMMIT):
        raise ProvisionError("binary-only issuer release requires an exact Git predecessor")
    resources = str(issuer.BASE / "resources.json")
    installed = subprocess.check_output(
        ["git", "log", "-1", "--format=%H", rollback_revision, "--", resources], text=True, timeout=10,
    ).strip()
    if not matches(installed, COMMIT):
        raise ProvisionError("cannot locate the installed issuer binding declaration")
    intent = json.loads(subprocess.check_output(
        ["git", "show", f"{installed}:{issuer.BASE / 'intent.json'}"], timeout=10,
    ))
    original = issuer.standby_predecessor(intent)["revision"]
    return json.loads(subprocess.check_output(["git", "show", f"{original}:{resources}"], timeout=10))


def verify_service_endpoint(provision, service, pod):
    slices = json.loads(provision.kube("get", "endpointslices", "-l", "kubernetes.io/service-name=" + issuer.WORKLOAD,
                                      "-o", "json"))["items"]
    service_uid = service["metadata"]["uid"]
    if service["metadata"].get("deletionTimestamp") or len(slices) != 1:
        raise ProvisionError("issuer Service is not settled on one endpoint slice")
    slice_ = slices[0]
    if (not controlled_by(slice_, "Service", service_uid) or slice_["metadata"].get("deletionTimestamp")
            or slice_["addressType"] != "IPv4"
            or slice_["ports"] != [{"name": "https", "port": 8443, "protocol": "TCP"}]
            or len(slice_["endpoints"]) != 1):
        raise ProvisionError("issuer Service endpoint identity is not exact")
    endpoint = slice_["endpoints"][0]
    name, uid = pod
    expected_ref = {"kind": "Pod", "namespace": gate.NAMESPACE, "name": name, "uid": uid}
    bound = provision.get("pod", name)
    address = str(IPv4Address(bound["status"]["podIP"]))
    if (endpoint["conditions"] != {"ready": True, "serving": True, "terminating": False}
            or not all(endpoint["targetRef"].get(k) == v for k, v in expected_ref.items())
            or bound["metadata"]["uid"] != uid or bound["metadata"].get("deletionTimestamp")
            or endpoint["addresses"] != [address]):
        raise ProvisionError("issuer Service does not exclusively select the exact active Pod")
    return service_uid


def verify_active(provision, standby, network, admission, workload, *, new):
    issuer.verify_network_peer(provision, network)
    binding = issuer.WORKER_V2_BINDINGS if new else issuer.BINDINGS
    keys = issuer.KEYS | {("ConfigMap", binding)}
    objects = {(kind, name): provision.get(kind.lower(), name) for kind, name in keys}
    original = objects["ConfigMap", issuer.BINDINGS]
    mounted = objects["ConfigMap", binding]
    if any(obj["metadata"].get("deletionTimestamp") for obj in (original, mounted)):
        raise ProvisionError("issuer binding was being replaced during verification")
    issuer.check_binding(original, standby)
    release = binding_release(standby, admission) if new else standby
    issuer.check_objects(objects, release, network, live=True, binding_name=binding)
    template = lambda pod, unused: issuer.active_template(pod, unused, binding_name=binding)
    live = issuer.running_identity(provision, workload, template)
    metadata = objects["Deployment", issuer.WORKLOAD]["metadata"]
    if ((metadata["uid"], metadata["generation"]) != tuple(live[:2])
            or metadata.get("annotations", {}).get("fugue.pro/production-config-sha") != workload["revision"]):
        raise ProvisionError("issuer config or deployment changed during binding proof")
    root = issuer.verified_public_trust_object(provision)
    return {"deploymentUID": live[0], "generation": live[1], "podUID": live[2][0][1],
            "originalBindingUID": original["metadata"]["uid"], "activeBindingUID": mounted["metadata"]["uid"],
            "trustUID": root["metadata"]["uid"],
            "serviceUID": verify_service_endpoint(provision, objects["Service", issuer.WORKLOAD], live[2][0])}


def observe_worker(provision, rendered, standby, admission, helper, *, usable):
    target = exact_worker(standby, admission)
    evidence = worker.observe(provision, rendered, standby, target, helper, "", expect_usable=usable)
    if evidence["podUID"] != admission["workerReleasePodUID"]:
        raise ProvisionError("Worker restarted or was replaced before binding proof")
    pod = get_worker_pod(provision, evidence)
    worker.verify_template(pod, rendered)
    return {**evidence, "runtimeFingerprint": runtime_fingerprint(pod)}


LEAF_LIFETIME_SECONDS = 600
MAX_CHECK_GAP_SECONDS = 65


def wait_for_renewal(read, *, clock=time.monotonic, sleep=time.sleep):
    """Require fresh usable checks across more than one full leaf lifetime."""
    deadline = clock() + 780
    first = last = None
    while clock() < deadline:
        metrics = read()
        checked_at = metrics["checkedAt"]
        if metrics["credentialUsable"]:
            if first is None:
                first = checked_at
            elif not last <= checked_at <= last + MAX_CHECK_GAP_SECONDS:
                raise ProvisionError("Worker certificate checks lost continuity")
            last = checked_at
            if last - first > LEAF_LIFETIME_SECONDS:
                return {"initialUsableCheckAt": first, "renewedUsableCheckAt": last}
        elif first is not None:
            raise ProvisionError("Worker lost its valid certificate during continuous renewal proof")
        sleep(12)
    raise ProvisionError("Worker did not prove renewal across a full leaf lifetime")


def get_worker_pod(provision, before):
    pod_name = before["podName"]
    pod = provision.get("pod", pod_name)
    if pod["metadata"]["uid"] != before["podUID"] or pod["metadata"].get("deletionTimestamp"):
        raise ProvisionError("Worker Pod changed during continuous renewal proof")
    worker.verify_running_images(pod, before["workerImage"], before["renewerImage"])
    return pod


def runtime_fingerprint(pod):
    states = pod["status"]["containerStatuses"]
    if any(type(s.get("restartCount")) is not int or s["restartCount"] < 0 for s in states):
        raise ProvisionError("Worker restart count is missing from its runtime identity")
    ids = sorted((s["name"], s["containerID"], s["restartCount"]) for s in states)
    return hashlib.sha256(json.dumps(ids, separators=(",", ":")).encode()).hexdigest()


def worker_metrics(provision, before):
    if runtime_fingerprint(get_worker_pod(provision, before)) != before["runtimeFingerprint"]:
        raise ProvisionError("Worker process restarted during continuous renewal proof")
    pod_name = before["podName"]
    path = f"/api/v1/namespaces/{gate.NAMESPACE}/pods/{pod_name}:9090/proxy/passive-asn-shadow/metrics"
    return worker.read_enrollment_metrics(provision.kube("get", "--raw", path), int(time.time()), expect_usable=None)


def preflight(provision, standby, network, admission, predecessor, rendered, helper, *, retained=False):
    before = verify_active(provision, standby, network, admission, predecessor, new=retained)
    if not retained and provision.get("configmap", issuer.WORKER_V2_BINDINGS, optional=True) is not None:
        raise ProvisionError("candidate binding already exists outside the verified predecessor")
    active = observe_worker(provision, rendered, standby, admission, helper, usable=retained)
    if verify_active(provision, standby, network, admission, predecessor, new=retained) != before:
        raise ProvisionError("issuer changed during Worker binding preflight")
    return {"issuer": before, "worker": active, "issuerRollback": [predecessor["revision"], predecessor["image"]],
            "continuousRenewalObservation": "required" if requires_continuous_renewal(admission) else "skipped"}


def check_issuer_rollback(provision, candidate, expected, *, retained=False):
    def forward(obj, workload):
        issuer.active_template(obj, workload, binding_name=issuer.WORKER_V2_BINDINGS)
    actual = checked_rollback(provision, issuer.standby.COMPONENT, candidate,
                              verify_template=forward, verify_lkg_template=forward if retained else issuer.active_template)
    if list(actual) != expected:
        raise ProvisionError("issuer binding does not roll back to the verified original admission")


def verify_after(provision, standby, network, admission, candidate, rendered, helper, before, *, retained=False):
    active = verify_active(provision, standby, network, admission, candidate, new=True)
    prior = before["issuer"]
    if (any(active[k] != prior[k] for k in ("deploymentUID", "originalBindingUID", "trustUID", "serviceUID"))
            or active["generation"] <= prior["generation"] or active["podUID"] == prior["podUID"]
            or (active["activeBindingUID"] == prior["activeBindingUID"]) != retained):
        raise ProvisionError("issuer replacement, trust or binding identity does not match the declared transition")
    current = observe_worker(provision, rendered, standby, admission, helper, usable=True if retained else None)
    old = before["worker"]
    if any(current[k] != old[k] for k in ("podUID", "deploymentUID", "workerRevision", "workerImage", "renewerImage",
                                         "runtimeFingerprint")):
        raise ProvisionError("binding release changed the observation Worker")
    check_issuer_rollback(provision, candidate, before["issuerRollback"], retained=retained)
    return {"issuer": active, "worker": current, "issuerRollback": before["issuerRollback"],
            "continuousCredentialRenewal": "not_checked" if requires_continuous_renewal(admission) else "skipped"}


def continue_after(provision, standby, network, admission, candidate, rendered, helper, before, *, retained=False):
    if not requires_continuous_renewal(admission):
        raise ProvisionError("continuous renewal observation was skipped for this declared Worker rollout")

    def read():
        return worker_metrics(provision, before["worker"])
    renewal = wait_for_renewal(read)
    active = verify_active(provision, standby, network, admission, candidate, new=True)
    current = observe_worker(provision, rendered, standby, admission, helper, usable=True)
    if (active != before["issuer"] or any(current[k] != before["worker"][k] for k in ("podUID", "runtimeFingerprint"))):
        raise ProvisionError("issuer or Worker changed during the renewal window")
    check_issuer_rollback(provision, candidate, before["issuerRollback"], retained=retained)
    return {"issuer": active, "worker": {k: v for k, v in current.items() if k != "runtimeFingerprint"},
            "renewal": renewal, "workerProcessesUnchanged": True, "issuerRollback": before["issuerRollback"]}


def read(path):
    return json.loads(Path(path).read_text())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("validate", "render", "preflight", "verify", "renewal"))
    parser.add_argument("--rollback-manifest", required=True)
    parser.add_argument("--worker-rollback-manifest")
    parser.add_argument("--before")
    parser.add_argument("--receipt")
    parser.add_argument("--revision")
    args = parser.parse_args()
    try:
        admission = load_declaration(read(issuer.BASE / "worker-binding-v2.json"))
        standby = gate.load_declaration(read(issuer.BASE / "enrollment-observation.json"))
        network = issuer.load_network(read(issuer.BASE / "enrollment-network.json"))
        previous = read(args.rollback_manifest)
        if args.mode == "render":
            print(json.dumps(render(previous, standby, network, admission), indent=2))
            return
        forward = read(issuer.BASE / "resources.json")
        intent = read(issuer.BASE / "intent.json")
        predecessor = issuer.standby_predecessor(intent)
        origin = read_binding_origin(predecessor["revision"]) if previous == forward else None
        retained = verify_transition(previous, forward, standby, network, admission, origin)
        if args.mode == "validate":
            return
        worker_dir = Path("deploy/releases/observation-worker")
        helper = read(worker_dir / "enrollment-only.json")["issuerImage"]
        rendered = worker.verify_manifest(read(args.worker_rollback_manifest), read(worker_dir / "resources.json"), helper)
        provision = issuer.EnrollmentProvision(read(worker_dir / "database.json"))
        if args.mode == "preflight":
            result = preflight(provision, standby, network, admission, predecessor, rendered, helper, retained=retained)
        else:
            candidate = issuer.standby.exact_component(read(args.receipt), args.revision)
            before = read(args.before)
            verify = verify_after if args.mode == "verify" else continue_after
            result = verify(provision, standby, network, admission, candidate, rendered, helper, before, retained=retained)
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"observation Worker binding proof stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, AttributeError, subprocess.SubprocessError):
        parser.exit(1, "observation Worker binding evidence is missing or malformed\n")


if __name__ == "__main__":
    main()
