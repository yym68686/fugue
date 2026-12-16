"""Verify the isolated issuer activation and rehearse enrollment without a worker rollout."""

import argparse
from ipaddress import IPv4Address
import json
from pathlib import Path
import re
import subprocess
from tempfile import TemporaryDirectory
import time

from scripts import observe_passive_asn_enrollment_prerequisites as gate
from scripts import verify_observation_identity_standby as standby
from scripts.provision_observation_worker_database import NAME, UID, Provision, ProvisionError
from scripts.verify_observation_writer_handoff import COMMIT, matches, verify_workload


BASE = Path("deploy/releases/observation-identity")
WORKLOAD = standby.WORKLOAD
NAMESPACE = gate.NAMESPACE
GENERATION = "r1"
TRUST = WORKLOAD + "-" + GENERATION
BINDINGS = WORKLOAD + "-bindings-" + GENERATION
WORKER_V2_BINDINGS = BINDINGS + "-worker-v2"
REVIEW = WORKLOAD + "-review"
READ = WORKLOAD + "-read"
ACTIVE_LABELS = {**standby.LABELS, "fugue.pro/diagnostic-enrollment": "active"}
SUBJECT = [{"kind": "ServiceAccount", "name": WORKLOAD, "namespace": NAMESPACE}]
WRONG_AUDIENCE = "passive-asn-negative-probe.fugue.internal"
AUDIENCE = "passive-asn-diagnostic-issuer.fugue.internal"
PORTS = [{"name": "https", "port": 8443, "targetPort": "https", "protocol": "TCP"}]
ROLES = {
    ("ClusterRole", REVIEW): {"rules": [{"apiGroups": ["authentication.k8s.io"], "resources": ["tokenreviews"], "verbs": ["create"]}]},
    ("ClusterRoleBinding", REVIEW): {"roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "ClusterRole", "name": REVIEW}, "subjects": SUBJECT},
    ("Role", READ): {"rules": [{"apiGroups": [""], "resources": ["pods"], "verbs": ["get"]},
                              {"apiGroups": ["apps"], "resources": ["replicasets"], "verbs": ["get"]}]},
    ("RoleBinding", READ): {"roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": "Role", "name": READ}, "subjects": SUBJECT},
}
ARGS = ["issuer", "--listen=:8443", "--bindings=/etc/diagnostic-bindings/bindings.json",
        "--tls-cert=/etc/diagnostic-signer/issuer-tls.crt", "--tls-key=/etc/diagnostic-signer/issuer-tls.key",
        "--signing-ca=/etc/diagnostic-signer/diagnostic-ca.crt", "--signing-key=/etc/diagnostic-signer/diagnostic-ca.key"]
PATHS = {"bindings": "/etc/diagnostic-bindings", "signer": "/etc/diagnostic-signer",
         "kubernetes": "/var/run/secrets/kubernetes.io/serviceaccount"}
FILES = {"bindings.json"}
SIGNER_FILES = {"issuer-tls.crt", "issuer-tls.key", "diagnostic-ca.crt", "diagnostic-ca.key"}
TRUST_FILES = {"issuer-tls-ca.crt", "diagnostic-ca.crt"}


def read_failure(stderr):
    error = stderr.lower()
    for category, markers, transient in (
        ("not authorized", ("forbidden", "unauthorized", "you must be logged in"), False),
        ("not found", ("notfound", "not found", "doesn't have a resource type"), False),
        ("temporarily unavailable", ("serviceunavailable", "service unavailable",
                                     "unable to handle the request", "too many requests",
                                     "toomanyrequests", "503 service"), True),
        ("timed out", ("deadline exceeded", "timeout", "timed out"), True),
        ("connection interrupted", ("connection reset", "connection refused", "unexpected eof"), True),
    ):
        if any(marker in error for marker in markers):
            return category, transient
    return "unclassified error", False


class EnrollmentProvision(Provision):
    """Only GET transport errors can be retried; identity and grants stay exact."""

    def kube(self, *args, body=None, busy_messages=None):
        if len(args) < 2 or args[0] != "get" or body is not None or busy_messages is not None:
            return super().kube(*args, body=body, busy_messages=busy_messages)
        resource = args[1] if re.fullmatch(r"[a-z][a-z0-9.]{0,63}", args[1]) else "resource"
        if resource == "configmap" and len(args) > 2 and args[2] in {TRUST, BINDINGS, WORKER_V2_BINDINGS}:
            resource += "/" + args[2]
        command = [self.kubectl, "--request-timeout=8s", "-n", self.config["namespace"], *args]
        for attempt in range(3):
            try:
                result = subprocess.run(command, capture_output=True, text=True, timeout=13)
            except subprocess.TimeoutExpired:
                category, transient = "timed out", True
            except OSError:
                category, transient = "kubectl unavailable", False
            else:
                if result.returncode == 0:
                    return result.stdout.strip()
                category, transient = read_failure(result.stderr)
            if not transient or attempt == 2:
                raise ProvisionError(f"Kubernetes read failed ({resource}): {category} after {attempt + 1} attempt(s)")
            time.sleep(attempt + 1)


def load_network(raw):
    if (not isinstance(raw, dict) or raw.keys() != {"serviceUID", "endpointUID", "serviceIP", "endpointIP"}
            or not all(matches(raw[key], UID) for key in ("serviceUID", "endpointUID"))
            or raw["serviceUID"] == raw["endpointUID"] or raw["serviceIP"] == raw["endpointIP"]):
        raise ProvisionError("invalid Kubernetes API network declaration")
    for key in ("serviceIP", "endpointIP"):
        address = IPv4Address(raw[key])
        if str(address) != raw[key] or address.is_loopback or address.is_multicast or address.is_unspecified:
            raise ProvisionError("Kubernetes API address is not a dedicated IPv4 peer")
    return raw


def policy(network):
    return {"podSelector": {"matchLabels": standby.LABELS}, "policyTypes": ["Ingress", "Egress"],
            "ingress": [{"from": [{"podSelector": {"matchLabels": {"app.kubernetes.io/name": gate.WORKER,
                                                                 "app.kubernetes.io/component": "observation-worker"}}}],
                         "ports": [{"protocol": "TCP", "port": 8443}]}],
            "egress": [{"to": [{"ipBlock": {"cidr": network[key] + "/32"}}], "ports": [{"protocol": "TCP", "port": port}]}
                       for key, port in (("serviceIP", 443), ("endpointIP", 6443))]}


def verify_network_peer(provision, network):
    service = json.loads(provision.kube("get", "service", "kubernetes", "-n", "default", "-o", "json"))
    endpoint_slices = json.loads(provision.kube("get", "endpointslices", "-n", "default", "-l",
                                               "kubernetes.io/service-name=kubernetes", "-o", "json"))["items"]
    ports = [{"name": "https", "port": 443, "protocol": "TCP", "targetPort": 6443}]
    if (service["metadata"]["uid"] != network["serviceUID"] or service["metadata"].get("deletionTimestamp")
            or service["spec"].get("clusterIPs") != [network["serviceIP"]] or service["spec"].get("ports") != ports
            or len(endpoint_slices) != 1):
        raise ProvisionError("the Kubernetes API Service identity or port changed")
    endpoint = endpoint_slices[0]
    if (endpoint["metadata"]["uid"] != network["endpointUID"] or endpoint["metadata"].get("deletionTimestamp")
            or endpoint["addressType"] != "IPv4" or endpoint["ports"] != [{"name": "https", "port": 6443, "protocol": "TCP"}]
            or len(endpoint["endpoints"]) != 1 or endpoint["endpoints"][0].get("conditions", {}).get("ready") is not True
            or endpoint["endpoints"][0].get("addresses") != [network["endpointIP"]]):
        raise ProvisionError("the exact Kubernetes API destination changed")


def binding_map(release):
    worker = release["worker"]
    # Binding an exact immutable image also excludes another revision using this account.
    return {"schema": "fugue.passive-asn-diagnostic-binding/v1", "bindings": [{
        "namespace": NAMESPACE, "serviceAccount": gate.WORKER, "serviceAccountUID": worker["accountUID"],
        "kind": "Deployment", "name": gate.WORKER, "uid": worker["workloadUID"], "container": "observation-worker",
        "image": worker["image"], "role": "worker",
    }]}


def exact_keys(items, files):
    return len(items) == len(files) and all(item.keys() == {"key", "path"} and item["key"] == item["path"] for item in items) and {item["key"] for item in items} == files


INLINE = "--bindings-json="


def bound_args(raw):
    # Only public identities go here. Kubelet expands $(...) in container args.
    if (not isinstance(raw, str) or not 0 < len(raw.encode()) <= 65536 or "$" in raw or "@@" in raw
            or json.dumps(json.loads(raw), sort_keys=True, separators=(",", ":")) != raw):
        raise ProvisionError("expected one bounded canonical public issuer binding")
    return [*ARGS[:2], INLINE + raw, *ARGS[3:]]


def inline_binding(spec):
    containers = spec.get("containers", [])
    values = [arg[len(INLINE):] for c in containers for arg in c.get("args", []) if arg.startswith(INLINE)]
    if not values:
        return None
    if (len(values) != 1 or len(containers) != 1 or containers[0]["args"] != bound_args(values[0])
            or any(v["name"] == "bindings" for v in spec.get("volumes", []))
            or any(m["name"] == "bindings" for m in containers[0].get("volumeMounts", []))):
        raise ProvisionError("issuer has ambiguous or unexpected binding inputs")
    return values[0]


def active_template(template, _, *, binding_name=BINDINGS, binding_json=None):
    spec = template["spec"]
    if (binding_name is None) != (binding_json is not None):
        raise ProvisionError("expected exactly one issuer binding source")
    args, paths = ARGS, PATHS
    sources = {"signer": "secret", "kubernetes": "projected"}
    if binding_json is None:
        sources["bindings"] = "configMap"
    else:
        args = bound_args(binding_json)
        paths = {k: PATHS[k] for k in sources}
    containers = spec["containers"]
    if (any(template["metadata"].get("labels", {}).get(k) != v for k, v in ACTIVE_LABELS.items())
            or spec.get("automountServiceAccountToken") is not False or spec.get("serviceAccountName") != WORKLOAD
            or any(spec.get(k) for k in ("initContainers", "ephemeralContainers", "hostNetwork", "hostPID", "hostIPC", "imagePullSecrets"))
            or len(containers) != 1 or len(spec["volumes"]) != len(paths)):
        raise ProvisionError("signer Pod does not have the declared isolation")
    container = containers[0]
    security = spec.get("securityContext", {})
    limits = container.get("securityContext", {})
    if (container.get("name") != standby.COMPONENT or container.get("args") != args
            or any(container.get(k) for k in ("command", "env", "envFrom", "volumeDevices"))
            or security.get("runAsNonRoot") is not True or any(security.get(k) != 65532 for k in ("runAsUser", "runAsGroup", "fsGroup"))
            or security.get("seccompProfile") != {"type": "RuntimeDefault"} or limits.get("privileged")
            or limits.get("allowPrivilegeEscalation") is not False or limits.get("readOnlyRootFilesystem") is not True
            or limits.get("capabilities") != {"drop": ["ALL"]}):
        raise ProvisionError("signer process receives an unexpected capability or credential")
    mounts = container.get("volumeMounts", [])
    if (len(mounts) != len(paths) or {m["name"] for m in mounts} != paths.keys()
            or any(m != {"name": m["name"], "mountPath": paths[m["name"]], "readOnly": True} for m in mounts)):
        raise ProvisionError("signer mounts must be exact, read-only and unshared")
    volumes = {v["name"]: v for v in spec["volumes"]}
    if set(volumes) != sources.keys() or any(volumes[name].keys() != {"name", kind} for name, kind in sources.items()):
        raise ProvisionError("signer has an undeclared volume")
    if binding_json is None:
        conf = volumes["bindings"]["configMap"]
        if conf.get("name") != binding_name or conf.get("optional") or not exact_keys(conf["items"], FILES):
            raise ProvisionError("signer must project only its exact public binding")
    secret, token = volumes["signer"]["secret"], volumes["kubernetes"]["projected"]
    if (secret.get("secretName") != TRUST or secret.get("optional") or secret.get("defaultMode") != 288
            or not exact_keys(secret["items"], SIGNER_FILES) or token != {"defaultMode": 288, "sources": [
                {"serviceAccountToken": {"expirationSeconds": 600, "path": "token"}},
                {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
            ]}):
        raise ProvisionError("signer must project only its CA, keys, binding and Kubernetes API identity")


def check_objects(resources, release, network, live=False, *, binding_name=BINDINGS, active_binding=None):
    for (kind, name), fields in ROLES.items():
        obj = resources[kind, name]
        if any(obj.get(k) != v for k, v in fields.items()) or obj.get("aggregationRule") is not None:
            raise ProvisionError("issuer receives unexpected Kubernetes resource privileges")
    service = resources["Service", WORKLOAD]["spec"]
    if (service.get("type") != "ClusterIP" or service.get("selector") != ACTIVE_LABELS or service.get("ports") != PORTS
            or any(service.get(k) for k in ("externalIPs", "externalName", "loadBalancerIP", "publishNotReadyAddresses"))
            or not live and any(service.get(k) for k in ("clusterIP", "clusterIPs"))):
        raise ProvisionError("issuer Service must only expose active internal TLS Pods")
    account = resources["ServiceAccount", WORKLOAD]
    if account.get("automountServiceAccountToken") is not False or account.get("secrets") or account.get("imagePullSecrets"):
        raise ProvisionError("issuer ServiceAccount contains an implicit credential")
    if resources["NetworkPolicy", WORKLOAD]["spec"] != policy(network):
        raise ProvisionError("issuer ingress or egress is outside the exact declared peers")
    check_binding(resources["ConfigMap", binding_name], release)
    active_template(resources["Deployment", WORKLOAD]["spec"]["template"], None,
                    **(active_binding or {"binding_name": binding_name}))


def check_binding(config, release):
    if (config.get("immutable") is not True or config.get("binaryData") or set(config["data"]) != FILES
            or json.loads(config["data"]["bindings.json"]) != binding_map(release)):
        raise ProvisionError("issuer must admit only the exact authorized worker runtime")


KEYS = {("Deployment", WORKLOAD), ("NetworkPolicy", WORKLOAD), ("ServiceAccount", WORKLOAD),
        ("ConfigMap", BINDINGS), ("Service", WORKLOAD), *ROLES}


def check_manifest(raw, release, network):
    items = raw["items"]
    resources = {(obj["kind"], obj["metadata"]["name"]): obj for obj in items}
    if (raw.get("apiVersion") != "release.fugue.dev/v2" or raw.get("kind") != "ComponentResourceSet"
            or set(resources) != KEYS or len(items) != len(KEYS)):
        raise ProvisionError("issuer release contains a missing, duplicate or unauthorized resource")
    for (kind, _), obj in resources.items():
        if obj["metadata"].get("namespace", "") != ("" if kind.startswith("ClusterRole") else NAMESPACE):
            raise ProvisionError("issuer resources are outside their original scope")
    check_objects(resources, release, network)


def verify_rollback_manifest(raw):
    items = raw["items"]
    resources = {(obj["kind"], obj["metadata"]["name"]): obj for obj in items}
    if len(items) != 3 or set(resources) != {("Deployment", WORKLOAD), ("ServiceAccount", WORKLOAD), ("NetworkPolicy", WORKLOAD)}:
        raise ProvisionError("issuer rollback must remove the signing Service, binding and RBAC")
    if any(obj["metadata"].get("namespace") != NAMESPACE for obj in items):
        raise ProvisionError("issuer rollback targets a different namespace")
    standby.verify_template(resources["Deployment", WORKLOAD]["spec"]["template"], None)
    class Expected:
        def get(self, kind, name):
            return resources[{"networkpolicy": "NetworkPolicy", "serviceaccount": "ServiceAccount"}[kind], name]
    standby.verify_isolation(Expected())


def predecessor_mode(previous, forward):
    # A binary-only renewal-helper update can use the already active
    # predecessor only when its full resource declaration is unchanged.
    # Changing bindings or network access still needs a separate handoff.
    if previous == forward:
        return "active"
    verify_rollback_manifest(previous)
    return "deny-all"


def running_identity(provision, workload, template):
    live = verify_workload(provision, workload, verify_template=template)
    pod_name, pod_uid = live[2][0]
    pod = provision.get("pod", pod_name)
    template(pod, workload)
    statuses = pod["status"].get("containerStatuses", [])
    if (pod["metadata"]["uid"] != pod_uid or pod["metadata"].get("deletionTimestamp") or len(statuses) != 1
            or statuses[0].get("name") != workload["container"] or statuses[0].get("ready") is not True
            or not statuses[0].get("containerID") or statuses[0].get("state", {}).get("running") is None
            or statuses[0].get("imageID", "").removeprefix("docker-pullable://") != workload["image"]):
        raise ProvisionError("the observed issuer image is not running on the exact settled Pod")
    return live


def standby_predecessor(intent):
    rev, image = intent["expectedPreviousOciRevision"], intent["expectedPreviousImageDigest"]
    if (intent["component"] != standby.COMPONENT or intent["expectedPreviousPresent"] is not True
            or not matches(rev, COMMIT) or intent["expectedPreviousManifestSha"] != rev or intent["expectedPreviousConfigSha"] != rev
            or not matches(image, r"sha256:[a-f0-9]{64}") or type(intent["generation"]) is not int
            or intent["generation"] < 3 or intent["rollback"] != "previous-git-lkg"):
        raise ProvisionError("enrollment requires the exact credential-free rollback revision")
    return {"deployment": WORKLOAD, "container": standby.COMPONENT, "revision": rev, "replicas": 1,
            "image": "ghcr.io/yym68686/" + WORKLOAD + "@" + image}


def active_identity(provision, release, network, workload):
    check_objects({(kind, name): provision.get(kind.lower(), name) for kind, name in KEYS}, release, network, live=True)
    return running_identity(provision, workload, active_template)


def preflight(provision, release, network, intent, predecessor="deny-all"):
    previous = standby_predecessor(intent)
    verify_network_peer(provision, network)
    custody = gate.observe(provision, release)
    if predecessor == "active":
        live = active_identity(provision, release, network, previous)
        verified_public_trust(provision)
    elif predecessor == "deny-all":
        standby.verify_isolation(provision)
        live = running_identity(provision, previous, standby.verify_template)
        for kind, name in [("service", WORKLOAD), ("configmap", BINDINGS), *ROLES]:
            if provision.get(kind.lower(), name, optional=True) is not None:
                raise ProvisionError("new enrollment resources unexpectedly existed before activation")
    else:
        raise ProvisionError("unknown issuer predecessor mode")
    deployment = provision.get("deployment", WORKLOAD)
    if (deployment["metadata"]["uid"], deployment["metadata"]["generation"]) != tuple(live[:2]) or deployment["metadata"].get("annotations", {}).get("fugue.pro/production-config-sha") != previous["revision"]:
        raise ProvisionError("the exact issuer predecessor changed during verification")
    return {"apiCustody": custody, "issuerDeploymentUID": live[0], "issuerGeneration": live[1], "previousPodUID": live[2][0][1]}


def verified_public_trust_object(provision):
    public = provision.get("configmap", TRUST)
    if (public.get("immutable") is not True or public.get("binaryData") or set(public["data"]) != TRUST_FILES
            or public.get("metadata", {}).get("deletionTimestamp")):
        raise ProvisionError("issuer public roots do not agree with the prepared generation")
    for data in public["data"].values():
        if not 1 <= len(data) <= 4096 or not data.startswith("-----BEGIN CERTIFICATE-----\n"):
            raise ProvisionError("issuer public roots are malformed")
    return public


def verified_public_trust(provision):
    return verified_public_trust_object(provision)["data"]


def probe(provision, worker, issuer_pod, tool):
    if not matches(worker["pod"], NAME) or not matches(worker["podUID"], UID):
        raise ProvisionError("unverified observer Pod for the enrollment probe")
    public = verified_public_trust(provision)
    with TemporaryDirectory(prefix="fugue-enrollment-public-") as tmp:
        directory = Path(tmp)
        for name, data in public.items():
            (directory / name).write_text(data)
        with standby.pod_tunnel(standby.Cluster(), issuer_pod) as port:
            def token(audience, bound):
                flags = [f"--bound-object-kind=Pod", f"--bound-object-name={worker['pod']}",
                         f"--bound-object-uid={worker['podUID']}"] if bound else []
                return provision.kube("create", "token", gate.WORKER, "--duration=10m", "--audience=" + audience, *flags)

            # TokenRequest output is held only in memory and delivered over
            # stdin. Neither a probe bearer nor any leaf/private key is written
            # to disk or included in the redacted proof.
            tokens = {"bound": token(AUDIENCE, True), "wrongAudience": token(WRONG_AUDIENCE, True), "unbound": token(AUDIENCE, False)}
            result = subprocess.run([str(tool), "verify-enrollment", "--tunnel-port", str(port),
                                     "--issuer-tls-ca", str(directory / "issuer-tls-ca.crt"),
                                     "--diagnostic-ca", str(directory / "diagnostic-ca.crt")],
                                    input=json.dumps(tokens), capture_output=True, text=True, timeout=42)
            if result.returncode:
                raise ProvisionError("scoped observer enrollment or rejection proof failed")


def verify_after(provision, release, network, before, candidate, tool):
    def verify_live():
        verify_network_peer(provision, network)
        return active_identity(provision, release, network, candidate)

    live = verify_live()
    if live[0] != before["issuerDeploymentUID"] or live[1] <= before["issuerGeneration"] or live[2][0][1] == before["previousPodUID"]:
        raise ProvisionError("enrollment Pod did not replace the isolated predecessor")
    custody = gate.observe(provision, release)
    if custody != before["apiCustody"]:
        raise ProvisionError("worker or custody changed while the issuer was rolled")
    probe(provision, custody["worker"], live[2][0][0], tool)
    if verify_live() != live or gate.observe(provision, release) != custody:
        raise ProvisionError("issuer or worker changed during the enrollment probe")
    return {"revision": candidate["revision"], "image": candidate["image"], "issuerPodUID": live[2][0][1],
            "workerPodUID": custody["worker"]["podUID"], "passiveASNOwner": custody["custody"],
            "scope": "exact-pod-tunnel", "boundObserverLeaf": True, "wrongAudienceDenied": True, "unboundDenied": True,
            "workerShadowEnabled": False}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("preflight", "verify", "validate-manifest"))
    parser.add_argument("--before", type=Path)
    parser.add_argument("--receipt", type=Path)
    parser.add_argument("--rollback-manifest", type=Path)
    parser.add_argument("--revision")
    parser.add_argument("--identity-tool", type=Path)
    args = parser.parse_args()
    try:
        release = gate.load_declaration(json.loads((BASE / "enrollment-observation.json").read_text()))
        network = load_network(json.loads((BASE / "enrollment-network.json").read_text()))
        forward = json.loads((BASE / "resources.json").read_text())
        check_manifest(forward, release, network)
        previous = None
        if args.rollback_manifest:
            previous = predecessor_mode(json.loads(args.rollback_manifest.read_text()), forward)
        if args.mode == "validate-manifest":
            return
        provision = EnrollmentProvision(json.loads(Path("deploy/releases/observation-worker/database.json").read_text()))
        if args.mode == "preflight":
            if previous is None:
                raise ProvisionError("the exact Git predecessor resource set is required")
            output = preflight(provision, release, network, json.loads((BASE / "intent.json").read_text()), previous)
        else:
            if not args.before or not args.receipt or not args.revision or not args.identity_tool or not args.identity_tool.is_absolute():
                raise ProvisionError("exact preflight, artifact receipt, revision and probe tool are required")
            candidate = standby.exact_component(json.loads(args.receipt.read_text()), args.revision)
            output = verify_after(provision, release, network, json.loads(args.before.read_text()), candidate, args.identity_tool)
        print(json.dumps(output, sort_keys=True))
    except ProvisionError as err:
        parser.exit(1, f"diagnostic issuer release stopped: {err}\n")
    except (KeyError, TypeError, ValueError, OSError, AttributeError, subprocess.SubprocessError):
        parser.exit(1, "diagnostic issuer release could not prove exact inputs or runtime\n")


if __name__ == "__main__":
    main()
