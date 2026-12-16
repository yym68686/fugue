"""Prepare exact backend admission without changing enrollment or write authority."""

import argparse
from copy import deepcopy
import hashlib
import json
from pathlib import Path
import re
import subprocess

from scripts import deploy_passive_asn_enrollment as issuer
from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import passive_asn_backend_policy as backend_network
from scripts import prestage_passive_asn_front_accounts as accounts
from scripts import verify_passive_asn_worker_binding as existing
from scripts.prepare_observation_worker_diagnostic_wiring import DNS_NAME, PINNED_IMAGE, RENEWER
from scripts.provision_observation_worker_database import ProvisionError, UID
from scripts.verify_observation_rollback_floor import checked_rollback, verified_artifact
from scripts.verify_observation_worker_enrollment import HELPER, by_name, verify_manifest as verify_worker_manifest
from scripts.verify_observation_writer_handoff import COMMIT, matches


BACKEND_FIELDS = {"namespace", "serviceAccount", "serviceAccountUID", "kind", "name", "uid", "container", "image", "role"}
CONTAINERS = {"front": "edge-front", "dns": "dns"}
DECLARATION = "backend-admission.json"
MAX_PRIOR_ADMISSIONS = 32
LEGACY = "fugue.passive-asn-backend-admission/v1"
POD_BOUND = "fugue.passive-asn-backend-admission/v2"
COMPARISON_BINDING_PREFIX = issuer.WORKER_V2_BINDINGS + "-compare-"


def valid_backend(binding, selector, namespace):
    if (not isinstance(binding, dict) or binding.keys() != BACKEND_FIELDS
            or not all(isinstance(value, str) for value in binding.values()) or binding["namespace"] != namespace
            or binding["kind"] != "DaemonSet" or binding["role"] not in CONTAINERS
            or binding["container"] != CONTAINERS[binding["role"]]
            or binding["serviceAccount"] == "default" or not DNS_NAME.fullmatch(binding["serviceAccount"])
            or not DNS_NAME.fullmatch(binding["name"]) or not re.fullmatch(UID, binding["serviceAccountUID"])
            or not re.fullmatch(UID, binding["uid"]) or not PINNED_IMAGE.fullmatch(binding["image"])
            or not isinstance(selector, dict) or selector.keys() != {"matchLabels"}):
        raise ProvisionError("invalid exact backend declaration")
    labels = selector["matchLabels"]
    if (not isinstance(labels, dict) or not labels.get("app.kubernetes.io/component")
            or not all(isinstance(key, str) and isinstance(v, str) and v for key, v in labels.items())):
        raise ProvisionError("diagnostic issuer requires a narrow backend selector")


def overlaps(left, right):
    """Two conjunctions overlap unless a shared label requires different values."""
    left, right = left["matchLabels"], right["matchLabels"]
    return all(left[key] == right[key] for key in left.keys() & right.keys())


def load_declaration(raw):
    if not isinstance(raw, dict) or raw.get("schema") not in (LEGACY, POD_BOUND):
        raise ProvisionError("invalid exact diagnostic backend admission declaration")
    legacy = raw["schema"] == LEGACY
    source = "bindingName" if legacy else "anchorRevision"
    if (raw.keys() - {"rotation"} != {"schema", source, "renewerImage", "backends"}
            or ("rotation" in raw and not isinstance(raw["rotation"], dict))
            or not matches(raw[source], DNS_NAME if legacy else COMMIT)
            or not matches(raw["renewerImage"], HELPER)
            or not isinstance(raw["backends"], list) or not 2 <= len(raw["backends"]) <= 62):
        raise ProvisionError("invalid exact diagnostic backend admission declaration")
    entries = []
    for row in raw["backends"]:
        if not isinstance(row, dict) or row.keys() != {"binding", "selector"}:
            raise ProvisionError("backend admission must identify an exact workload and selector")
        valid_backend(row["binding"], row["selector"], issuer.NAMESPACE)
        entries.append((row["binding"], row["selector"]))
    return raw.get("bindingName"), raw["renewerImage"], entries


def verify_running_backend(binding, selector, namespace, account, daemonset, pods, renewer_image):
    """Check a fresh namespaced inventory before widening issuer admission.

    A staged backend can be ready before enrolling. Its serving endpoints and
    successful mTLS reads are verified separately before enabling comparison.
    """
    valid_backend(binding, selector, namespace)
    if not isinstance(renewer_image, str) or not PINNED_IMAGE.fullmatch(renewer_image):
        raise ProvisionError("diagnostic backend renewer image is not pinned")
    identity = account["metadata"]
    if (account.get("kind") != "ServiceAccount" or identity["namespace"] != namespace
            or identity["name"] != binding["serviceAccount"] or identity["uid"] != binding["serviceAccountUID"]
            or identity.get("deletionTimestamp") or account.get("automountServiceAccountToken") is not False
            or account.get("secrets") or account.get("imagePullSecrets")):
        raise ProvisionError("diagnostic backend is not using its exact credential-free account")
    meta, spec, status = (daemonset[k] for k in ("metadata", "spec", "status"))
    owner = {"apiVersion": "apps/v1", "kind": "DaemonSet", "name": binding["name"], "uid": binding["uid"]}
    generation, count = meta["generation"], status.get("desiredNumberScheduled", 0)
    if (daemonset.get("kind") != "DaemonSet" or meta["name"] != owner["name"] or meta["uid"] != owner["uid"]
            or meta["namespace"] != namespace or meta.get("deletionTimestamp") or spec["selector"] != selector
            or type(generation) is not int or generation < 1 or status.get("observedGeneration") != generation
            or type(count) is not int or count != 1 or status.get("numberMisscheduled", 0) != 0
            or any(status.get(k) != count for k in ("currentNumberScheduled", "updatedNumberScheduled", "numberReady"))):
        raise ProvisionError("diagnostic backend rollout or selector differs from the admission")

    images = {binding["container"]: binding["image"], RENEWER: renewer_image}
    expected_labels = selector["matchLabels"]

    def selected(obj):
        labels = obj["metadata"].get("labels", {})
        return all(labels.get(k) == v for k, v in expected_labels.items())

    def verify_spec(obj):
        settings = obj["spec"]
        containers = by_name(settings["containers"])
        if (not selected(obj) or settings.get("serviceAccountName") != binding["serviceAccount"]
                or settings.get("automountServiceAccountToken") is not False or settings.get("hostNetwork")
                or {k: v.get("image") for k, v in containers.items()} != images):
            raise ProvisionError("diagnostic backend Pod spec differs from the admission")

    verify_spec(spec["template"])
    pod_uids = set()
    processes = {}
    for pod in pods:
        p = pod["metadata"]
        controllers = [ref for ref in p.get("ownerReferences", ()) if ref.get("controller") is True]
        if not selected(pod) and not any(ref.get("uid") == owner["uid"] for ref in controllers):
            continue
        if (p["namespace"] != namespace or p.get("deletionTimestamp")
                or not isinstance(p.get("uid"), str) or not re.fullmatch(UID, p["uid"])
                or p["uid"] in pod_uids or len(controllers) != 1
                or any(controllers[0].get(k) != v for k, v in owner.items())):
            raise ProvisionError("unexpected Pod in diagnostic backend selector")
        verify_spec(pod)
        running = by_name(pod["status"].get("containerStatuses", []))
        if (pod["status"].get("phase") != "Running" or running.keys() != images.keys()
                or any(c.get("ready") is not True or not c.get("containerID") or c.get("state", {}).get("running") is None
                       or c.get("imageID", "").removeprefix("docker-pullable://") != images[name]
                       for name, c in running.items())):
            raise ProvisionError("diagnostic backend images are not both running")
        pod_uids.add(p["uid"])
        processes[p["uid"]] = {name: status["containerID"] for name, status in sorted(running.items())}
    if len(pod_uids) != count:
        raise ProvisionError("diagnostic backend Pod inventory is incomplete")
    return {"accountUID": identity["uid"], "daemonSetUID": meta["uid"], "generation": generation,
            "podUIDs": sorted(pod_uids), "processes": processes}


def verify_backend_network(binding, daemonset, pods, policies):
    """Refuse admission if the reviewed private listener became reachable more widely."""
    name, namespace = binding["name"] + "-asn-observation", binding["namespace"]
    owned, others = [], []
    for policy in policies:
        meta = policy["metadata"]
        if meta["namespace"] != namespace:
            raise ProvisionError("diagnostic policy inventory contains an unexpected namespace")
        (owned if meta["name"] == name else others).append(policy)
    if len(owned) != 1 or owned[0]["metadata"].get("deletionTimestamp"):
        raise ProvisionError("exact diagnostic backend NetworkPolicy is not installed")
    # The same planner fences the running listeners and any overlapping policy.
    try:
        expected = backend_network.plan(daemonset, others, pods, role=binding["role"])
    except ValueError as exc:
        raise ProvisionError(f"unsafe diagnostic backend NetworkPolicy: {exc}") from None
    if owned[0]["spec"] != expected["spec"]:
        raise ProvisionError("diagnostic backend NetworkPolicy differs from the private listener boundary")
    policy_uid = owned[0]["metadata"].get("uid")
    if not isinstance(policy_uid, str) or not re.fullmatch(UID, policy_uid):
        raise ProvisionError("diagnostic backend NetworkPolicy lacks a valid identity")
    return policy_uid


def validate_rotation(rotation, retained, backends):
    """Rotate one existing image, never an identity, a network peer or a grant."""
    fields = {"component", "name", "previousImage", "revision", "receiptDigest", "planDigest", "generation"}
    if (not isinstance(rotation, dict) or rotation.keys() != fields
            or not matches(rotation["component"], r"edge-client-[a-z0-9-]{1,63}")
            or not matches(rotation["revision"], COMMIT)
            or not all(matches(rotation[k], r"sha256:[0-9a-f]{64}") for k in ("receiptDigest", "planDigest"))
            or type(rotation["generation"]) is not int or rotation["generation"] < 1):
        raise ProvisionError("image rotation lacks exact release evidence")
    old = [pair for pair in retained if pair not in backends]
    new = [pair for pair in backends if pair not in retained]
    if len(old) != 1 or len(new) != 1 or len(retained) != len(backends):
        raise ProvisionError("image rotation must replace one registered backend")
    (before, selector), (after, target) = old[0], new[0]
    valid_backend(after, target, issuer.NAMESPACE)
    if (rotation["name"] != before["name"] or rotation["previousImage"] != before["image"]
            or selector != target or before != {**after, "image": before["image"]}
            or before["image"].split("@")[0] != after["image"].split("@")[0]):
        raise ProvisionError("image rotation changed a backend identity, repository or predecessor")
    return new[0]


def verify_rotation_release(rotation, binding, workload, pods, identity):
    expected = {"artifact-image": binding["image"], "artifact-receipt-digest": rotation["receiptDigest"],
                "release-plan-digest": rotation["planDigest"], "production-config-sha": rotation["revision"],
                "source-commit": rotation["revision"], "oci-revision": rotation["revision"]}
    if workload["metadata"]["generation"] != rotation["generation"] or binding["name"] != rotation["name"]:
        raise ProvisionError("image rotation workload generation changed")
    for obj in [workload, workload["spec"]["template"], *(p for p in pods if p["metadata"]["uid"] in identity["podUIDs"])]:
        annotations = obj["metadata"].get("annotations", {})
        for key, value in expected.items():
            if obj is workload and key in ("artifact-image", "source-commit", "oci-revision"):
                continue
            if annotations.get("fugue.pro/" + key) != value:
                raise ProvisionError("image rotation does not match the verified release")


def observe_serving_backends(provision, standby, backends, renewer_image, fleet, *, additions=()):
    """Every selected workload and every new admission must prove a live identity."""
    selected = {(role, pod.workload_uid) for role, pods in fleet.items() for pod in pods}
    required = selected | {(binding["role"], binding["uid"]) for binding, _ in additions}
    active = [(binding, selector) for binding, selector in backends
              if (binding["role"], binding["uid"]) in required]
    by_identity = {(binding["role"], binding["uid"]): binding["name"] for binding, _ in active}
    if (by_identity.keys() != required or len(active) != len(required)
            or any(entry not in active for entry in additions)):
        raise ProvisionError("Passive ASN serving workload admissions are missing or ambiguous")
    observations = observe_backends(provision, standby, active, renewer_image)
    for role, pods in fleet.items():
        for pod in pods:
            observed = observations.get(by_identity[role, pod.workload_uid], {})
            if observed.get("daemonSetUID") != pod.workload_uid or pod.pod_uid not in observed.get("podUIDs", ()):
                raise ProvisionError("Passive ASN diagnostic identities changed for a serving Pod")
    return observations


def observe_backends(provision, standby, backends, renewer_image, *, rotation=None):
    """Read only the reviewed namespace; reject an unstable fleet before delivery."""
    namespace = provision.config["namespace"]
    if (namespace != issuer.NAMESPACE or type(backends) not in (list, tuple)
            or not (len(backends) == 1 if rotation else 2 <= len(backends) <= 62)):
        raise ProvisionError("invalid diagnostic backend fleet scope")
    for binding, selector in backends:
        valid_backend(binding, selector, namespace)
    if (len({binding["name"] for binding, _ in backends}) != len(backends)
            or (not rotation and {binding["role"] for binding, _ in backends} != set(CONTAINERS))):
        raise ProvisionError("diagnostic backend fleet is ambiguous or incomplete")
    gate.verify_cluster(provision, standby)
    for binding, _ in backends:
        accounts.no_access(namespace, binding["serviceAccount"], accounts.kube)

    def snapshot():
        pods = json.loads(provision.kube("get", "pods", "-o", "json"))
        policy_inventory = json.loads(provision.kube("get", "networkpolicies", "-o", "json"))
        if any(obj.get("metadata", {}).get("continue") for obj in (pods, policy_inventory)):
            raise ProvisionError("incomplete diagnostic backend Pod or NetworkPolicy inventory")
        observations = {}
        for binding, selector in backends:
            account = provision.get("serviceaccount", binding["serviceAccount"])
            daemonset = provision.get("daemonset", binding["name"])
            identity = verify_running_backend(binding, selector, namespace, account, daemonset, pods["items"], renewer_image)
            if rotation:
                receipt = verified_artifact(provision, rotation["component"], rotation["revision"], binding["image"],
                                             binding=binding)
                if (receipt["receiptDigest"] != rotation["receiptDigest"] or receipt["planDigest"] != rotation["planDigest"]):
                    raise ProvisionError("image rotation receipt changed during admission")
                verify_rotation_release(rotation, binding, daemonset, pods["items"], identity)
            identity["networkPolicyUID"] = verify_backend_network(binding, daemonset, pods["items"], policy_inventory["items"])
            observations[binding["name"]] = identity
        return observations

    before = snapshot()
    if snapshot() != before:
        raise ProvisionError("diagnostic backends changed while gathering admission evidence")
    gate.verify_cluster(provision, standby)
    return before


def render(previous, original, standby, network, admission, *, binding_name, backends):
    """Render the first backend binding from the exact Worker-only manifest."""
    existing.verify_manifest(original, previous, standby, network, admission)
    return add_backends(previous, network, binding_name=binding_name, backends=backends)


def resource_index(manifest):
    return {(item["kind"], item["metadata"]["name"]): item for item in manifest["items"]}


def binding_source(manifest):
    indexed = resource_index(manifest)
    spec = indexed["Deployment", issuer.WORKLOAD]["spec"]["template"]["spec"]
    raw = issuer.inline_binding(spec)
    if raw is not None:
        return None, raw
    name = next(v for v in spec["volumes"] if v["name"] == "bindings")["configMap"]["name"]
    return name, indexed["ConfigMap", name]["data"]["bindings.json"]


def mounted_binding(manifest):
    return binding_source(manifest)[0]


def template_binding(manifest):
    name, raw = binding_source(manifest)
    return {"binding_name": name, "binding_json": raw if name is None else None}


def add_backends(previous, network, *, binding_name, backends, retained=(), rotation=None):
    """Retain every immutable binding. Admission and rotation are disjoint operations."""
    if rotation is not None:
        validate_rotation(rotation, retained, backends)
    elif len(backends) <= len(retained) or any(entry not in backends for entry in retained):
        raise ProvisionError("backend admission must retain existing identities and add at least one")
    return render_members(previous, network, binding_name, retained, backends)


def render_members(previous, network, binding_name, retained, backends):
    """Render a complete membership from an independently checked predecessor."""
    if binding_name is not None:
        if (not DNS_NAME.fullmatch(binding_name) or not binding_name.startswith(issuer.WORKER_V2_BINDINGS + "-")
                or binding_name.startswith(COMPARISON_BINDING_PREFIX) or mounted_binding(previous) is None):
            raise ProvisionError("backend admission requires a separate immutable binding")
    if type(backends) not in (list, tuple) or not 2 <= len(backends) <= 62:
        raise ProvisionError("backend admission requires a bounded fleet")
    forward = deepcopy(previous)
    by_key = resource_index(forward)
    ns = issuer.NAMESPACE
    baseline = by_key["ConfigMap", issuer.WORKER_V2_BINDINGS]
    document = json.loads(baseline["data"]["bindings.json"])
    incumbent = document["bindings"][0]
    installed = json.loads(binding_source(previous)[1])
    worker = installed["bindings"][0]
    expected_worker = incumbent
    if "rollbackImage" in worker:
        if (worker["rollbackImage"] != incumbent["image"] or worker["image"] == incumbent["image"]
                or not PINNED_IMAGE.fullmatch(worker["image"])):
            raise ProvisionError("backend admission cannot change the exact admitted Worker or its rollback")
        expected_worker = {**incumbent, "image": worker["image"], "rollbackImage": incumbent["image"]}
    if installed != {**document, "bindings": [
            expected_worker, *(binding for binding, _ in sorted(retained, key=lambda entry: entry[0]["name"]))]}:
        raise ProvisionError("active issuer binding differs from the reviewed Worker and backend history")
    document["bindings"] = [worker]

    if ("ConfigMap", binding_name) in by_key:
        raise ProvisionError("backend admission must use a new immutable binding name")
    policy = by_key["NetworkPolicy", issuer.WORKLOAD]["spec"] = issuer.policy(network)
    peers = policy["ingress"][0]["from"]
    binding_ids = {worker["uid"], worker["serviceAccountUID"]}
    backend_names, backend_accounts, roles = set(), {worker["serviceAccount"]}, set()
    for binding, selector in backends:
        valid_backend(binding, selector, ns)
    for binding, selector in sorted(backends, key=lambda entry: entry[0]["name"]):
        new_ids = {binding["uid"], binding["serviceAccountUID"]}
        if (binding["name"] in backend_names or binding["serviceAccount"] in backend_accounts
                or len(new_ids) != 2 or new_ids & binding_ids
                or any(overlaps(selector, peer["podSelector"]) for peer in peers)):
            raise ProvisionError("diagnostic backend declarations overlap another admitted identity")
        backend_names.add(binding["name"])
        backend_accounts.add(binding["serviceAccount"])
        binding_ids.update(new_ids)
        roles.add(binding["role"])
        document["bindings"].append(dict(binding))
        peers.append({"podSelector": deepcopy(selector)})
    if roles != set(CONTAINERS):
        raise ProvisionError("backend admission must include both Front and DNS roles")

    raw = json.dumps(document, separators=(",", ":"), sort_keys=True)
    spec = by_key["Deployment", issuer.WORKLOAD]["spec"]["template"]["spec"]
    if binding_name is None:
        signer = spec["containers"][0]
        spec["volumes"] = [v for v in spec["volumes"] if v["name"] != "bindings"]
        signer["volumeMounts"] = [m for m in signer["volumeMounts"] if m["name"] != "bindings"]
        signer["args"] = issuer.bound_args(raw)
        return forward

    replacement = deepcopy(baseline)
    replacement["metadata"]["name"] = binding_name
    replacement["data"]["bindings.json"] = raw
    forward["items"].append(replacement)
    forward["items"].sort(key=lambda obj: (obj["apiVersion"], obj["kind"], obj["metadata"].get("namespace", ""),
                                          obj["metadata"]["name"]))
    next(v for v in spec["volumes"] if v["name"] == "bindings")["configMap"]["name"] = binding_name
    return forward


def git_json(revision, path):
    return json.loads(subprocess.check_output(["git", "show", f"{revision}:{path}"], timeout=10))


def read_predecessor(revision, previous, standby, network, admission):
    """Replay exact prior admissions from the Worker-only release.

    Retry commits may change only intent. Resolve the intent that committed
    each manifest, not the retry's intent or the declaration at HEAD.
    """
    path = issuer.BASE / "resources.json"
    if not matches(revision, COMMIT) or git_json(revision, path) != previous:
        raise ProvisionError("issuer predecessor must match its exact Git manifest")
    if mounted_binding(previous) is None:
        # Only the finite, historical ConfigMap chain is replayed. Every Pod-bound
        # release is a full snapshot. New changes still validate one transition
        # against the exact verified live predecessor, including image receipts.
        raw = git_json(revision, issuer.BASE / DECLARATION)
        name, renewer, members = load_declaration(raw)
        if name is not None:
            raise ProvisionError("missing issuer snapshot anchor")
        anchor = raw["anchorRevision"]
        baseline = git_json(anchor, path)
        if mounted_binding(baseline) is None:
            raise ProvisionError("issuer anchor must be a legacy immutable binding")
        retained, helper = read_predecessor(anchor, baseline, standby, network, admission)
        by_uid = {b["uid"]: (b, selector) for b, selector in members}
        for old, selector in retained:
            binding, peer = by_uid.get(old["uid"], ({}, None))
            if (selector != peer or {**binding, "image": old["image"]} != old
                    or binding["image"].split("@")[0] != old["image"].split("@")[0]):
                raise ProvisionError("issuer snapshot lost a retained identity or peer")
        if helper != renewer or render_members(baseline, network, None, retained, members) != previous:
            raise ProvisionError("issuer snapshot exceeds its anchored declaration")
        return members, renewer

    history = []
    seen = set()
    manifest = previous
    while mounted_binding(manifest) != issuer.WORKER_V2_BINDINGS:
        if revision in seen or len(history) >= MAX_PRIOR_ADMISSIONS:
            raise ProvisionError("issuer admission history is cyclic or exceeds its bound")
        seen.add(revision)
        installed = subprocess.check_output(["git", "log", "-1", "--format=%H", revision, "--", str(path)],
                                            text=True, timeout=10).strip()
        if not matches(installed, COMMIT) or git_json(installed, path) != manifest:
            raise ProvisionError("issuer predecessor differs from its installed manifest")
        is_comparison = mounted_binding(manifest).startswith(COMPARISON_BINDING_PREFIX)
        history.append((manifest, installed, is_comparison))
        revision = issuer.standby_predecessor(git_json(installed, issuer.BASE / "intent.json"))["revision"]
        manifest = git_json(revision, path)
    original = existing.read_binding_origin(revision)
    existing.verify_manifest(original, manifest, standby, network, admission)
    retained, renewer, worker_admitted = [], None, False
    for expected, installed, is_comparison in reversed(history):
        if is_comparison:
            from scripts import prepare_passive_asn_comparison_worker_binding as worker_binding
            if worker_admitted or not retained:
                raise ProvisionError("comparison admission must follow the exact backend binding once")
            declaration = worker_binding.load_declaration(git_json(installed, issuer.BASE / worker_binding.DECLARATION))
            manifest = worker_binding.render(manifest, existing.binding_release(standby, admission), retained,
                                             name=declaration["bindingName"], image=declaration["workerImage"])
            worker_admitted = True
        else:
            raw = git_json(installed, issuer.BASE / DECLARATION)
            name, helper, backends = load_declaration(raw)
            if renewer is not None and helper != renewer:
                raise ProvisionError("an incremental admission cannot change the renewer image")
            manifest = add_backends(manifest, network, binding_name=name, backends=backends, retained=retained,
                                    rotation=raw.get("rotation"))
            retained, renewer = backends, helper
        if manifest != expected:
            raise ProvisionError("installed issuer predecessor exceeds its exact declaration")
    return retained, renewer


def hydrate_live(provision, previous, forward, standby, network, worker_admission, binding_name, candidate):
    """Recheck issuer isolation and all retained immutable maps byte-for-byte."""
    expected = resource_index(forward)
    objects = {(kind, name): provision.get(kind.lower(), name) for kind, name in sorted(expected)}
    if any(item["metadata"].get("deletionTimestamp") or not item["metadata"].get("uid") for item in objects.values()):
        raise ProvisionError("issuer resource was replaced during backend admission")
    binding_uids = {}
    for key, obj in objects.items():
        if key[0] != "ConfigMap":
            continue
        if obj.get("immutable") is not True or obj.get("binaryData") or obj.get("data") != expected[key]["data"]:
            raise ProvisionError("issuer binding differs from its exact immutable declaration")
        binding_uids[key[1]] = obj["metadata"]["uid"]
    policy_key, deploy_key = ("NetworkPolicy", issuer.WORKLOAD), ("Deployment", issuer.WORKLOAD)
    if objects[policy_key]["spec"] != expected[policy_key]["spec"]:
        raise ProvisionError("issuer NetworkPolicy admits peers outside the exact diagnostic declaration")

    active = template_binding(forward)
    if active["binding_name"] != binding_name:
        raise ProvisionError("issuer binding source differs from release")

    def bound_template(template, _):
        issuer.active_template(template, None, **active)

    deployment = objects[deploy_key]
    bound_template(deployment["spec"]["template"], candidate)
    original = objects["ConfigMap", issuer.BINDINGS]
    issuer.check_binding(original, standby)
    # Reuse the enrollment isolation proof for the baseline Worker, signer
    # inputs, service, account and RBAC after checking the expanded network.
    clean = {**objects, policy_key: {"spec": issuer.policy(network)}}
    issuer.check_objects(clean, existing.binding_release(standby, worker_admission), network,
                         live=True, binding_name=issuer.WORKER_V2_BINDINGS, active_binding=active)
    issuer.verify_network_peer(provision, network)
    live = issuer.running_identity(provision, candidate, bound_template)
    meta = deployment["metadata"]
    if ((meta["uid"], meta["generation"]) != tuple(live[:2])
            or meta.get("annotations", {}).get("fugue.pro/production-config-sha") != candidate["revision"]):
        raise ProvisionError("active issuer revision changed during backend admission")
    trust = issuer.verified_public_trust_object(provision)
    previous_name, previous_raw = binding_source(previous)
    _, raw = binding_source(forward)
    return {"deploymentUID": live[0], "generation": live[1], "podUID": live[2][0][1],
            "originalBindingUID": original["metadata"]["uid"], "previousBindingUID": binding_uids.get(previous_name),
            "previousBindingDigest": hashlib.sha256(previous_raw.encode()).hexdigest(),
            "activeBindingDigest": hashlib.sha256(raw.encode()).hexdigest(),
            "activeBindingUID": binding_uids.get(binding_name), "bindingUIDs": binding_uids, "trustUID": trust["metadata"]["uid"],
            "serviceUID": existing.verify_service_endpoint(provision, objects["Service", issuer.WORKLOAD], live[2][0])}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("render", "validate", "preflight", "verify"))
    parser.add_argument("--rollback-manifest", required=True)
    parser.add_argument("--worker-rollback-manifest")
    parser.add_argument("--before")
    parser.add_argument("--receipt")
    parser.add_argument("--revision")
    args = parser.parse_args()
    read = existing.read
    try:
        standby = gate.load_declaration(read(issuer.BASE / "enrollment-observation.json"))
        network = issuer.load_network(read(issuer.BASE / "enrollment-network.json"))
        worker_admission = existing.load_declaration(read(issuer.BASE / "worker-binding-v2.json"))
        raw = read(issuer.BASE / DECLARATION)
        name, renewer, backends = load_declaration(raw)
        if name is None:
            raise ProvisionError("Pod-bound releases require the comparison Worker admission lane")
        rotation = raw.get("rotation")
        predecessor = issuer.standby_predecessor(read(issuer.BASE / "intent.json"))
        previous = read(args.rollback_manifest)
        prior_name = mounted_binding(previous)
        retained, prior_helper = read_predecessor(predecessor["revision"], previous, standby, network, worker_admission)
        if prior_helper is not None and prior_helper != renewer:
            raise ProvisionError("an incremental admission cannot change the renewer image")
        forward = add_backends(previous, network, binding_name=name, backends=backends, retained=retained,
                               rotation=rotation)
        if args.mode == "render":
            print(json.dumps(forward, indent=2))
            return
        if forward != read(issuer.BASE / "resources.json"):
            raise ProvisionError("issuer backend admission changes resources beyond the reviewed binding")
        if args.mode == "validate":
            return
        worker_dir = Path("deploy/releases/observation-worker")
        helper = read(worker_dir / "enrollment-only.json")["issuerImage"]
        worker_template = verify_worker_manifest(read(args.worker_rollback_manifest),
                                                 read(worker_dir / "resources.json"), helper)
        provision = issuer.EnrollmentProvision(read(worker_dir / "database.json"))
        if existing.requires_continuous_renewal(worker_admission):
            raise ProvisionError("backend admission must not override the Worker renewal decision")
        changed = [validate_rotation(rotation, retained, backends)] if rotation else backends
        backend_evidence = observe_backends(provision, standby, changed, renewer, rotation=rotation)
        worker = existing.observe_worker(provision, worker_template, standby, worker_admission, helper, usable=True)
        if args.mode == "preflight":
            live = hydrate_live(provision, previous, previous, standby, network, worker_admission, prior_name, predecessor)
            if provision.get("configmap", name, optional=True) is not None:
                raise ProvisionError("new backend binding exists outside the verified issuer predecessor")
            result = {"issuer": live, "backends": backend_evidence, "worker": worker, "continuousRenewalObservation": "skipped",
                      "continuousCredentialRenewal": "skipped"}
        else:
            before = read(args.before)
            candidate = issuer.standby.exact_component(read(args.receipt), args.revision)
            live = hydrate_live(provision, previous, forward, standby, network, worker_admission, name, candidate)
            prior = before["issuer"]
            if (any(live[k] != prior[k] for k in ("deploymentUID", "originalBindingUID", "trustUID", "serviceUID"))
                    or live["previousBindingUID"] != prior["activeBindingUID"] or live["activeBindingUID"] == prior["activeBindingUID"]
                    or {k: v for k, v in live["bindingUIDs"].items() if k != name} != prior["bindingUIDs"]
                    or live["generation"] <= prior["generation"] or live["podUID"] == prior["podUID"]
                    or backend_evidence != before["backends"]
                    or any(worker[k] != before["worker"][k] for k in ("podUID", "deploymentUID", "generation",
                                                                     "workerRevision", "workerImage", "renewerImage",
                                                                     "runtimeFingerprint"))):
                raise ProvisionError("issuer replacement changed the Worker or its admitted backend fleet")
            rollback = checked_rollback(provision, issuer.standby.COMPONENT, candidate,
                                        verify_template=lambda obj, _: issuer.active_template(obj, None, binding_name=name),
                                        verify_lkg_template=lambda obj, _: issuer.active_template(
                                            obj, None, binding_name=prior_name))
            if rollback != (predecessor["revision"], predecessor["image"]):
                raise ProvisionError("backend admission did not retain the exact previous issuer binding as rollback")
            result = {"issuer": live, "backends": backend_evidence, "worker": worker,
                      "passiveASNOwner": "api", "continuousCredentialRenewal": "skipped",
                      "backendDiagnosticGET": "not_checked"}
        print(json.dumps(result, sort_keys=True))
    except ProvisionError as exc:
        parser.exit(1, f"diagnostic backend admission stopped: {exc}\n")
    except (KeyError, TypeError, ValueError, OSError, AttributeError, StopIteration, subprocess.SubprocessError):
        parser.exit(1, "diagnostic backend admission evidence is missing or malformed\n")


if __name__ == "__main__":
    main()
