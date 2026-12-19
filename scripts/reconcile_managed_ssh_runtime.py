import argparse
import base64
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import ssl
import subprocess
import tempfile
import urllib.request

from scripts.reconcile_agent_edge_trust import canonical, kubectl, strict_json


MANAGER = "fugue-managed-ssh-runtime"
GENERATION = "ssh.fugue.dev/runtime-generation"
DIGEST = "ssh.fugue.dev/runtime-digest"
LOCAL_NODE = "unix:/run/fugue/node-transport/exec.sock"
RETIRE_EDGE = "retire-suspended-edge"


def verify_artifact_run(config, repository, token, request=None, job_name="managed_ssh_artifact"):
    if job_name not in {"managed_ssh_artifact", "managed_ssh_front_artifact"}:
        raise ValueError("reviewed SSH artifact acceptance job required")
    if not re.fullmatch(r"[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+", repository or "") or not token:
        raise ValueError("authenticated repository identity required")
    if type(config.get("artifactRunID")) is not int or config["artifactRunID"] < 1 or not re.fullmatch(r"[a-f0-9]{40}", config.get("artifactSourceCommit", "")):
        raise ValueError("exact artifact run and source required")
    if request is None:
        def request(path):
            query = urllib.request.Request("https://api.github.com/repos/"+repository+path, headers={"Authorization":"Bearer "+token,"Accept":"application/vnd.github+json","X-GitHub-Api-Version":"2022-11-28"})
            try:
                with urllib.request.urlopen(query, timeout=30) as response:
                    raw = response.read(2*1024*1024+1)
            except Exception:
                raise ValueError("GitHub artifact provenance request failed") from None
            if len(raw)>2*1024*1024:
                raise ValueError("GitHub artifact provenance exceeds bound")
            return strict_json(raw)
    prefix = "/actions/runs/"+str(config["artifactRunID"])
    run = request(prefix)
    if run.get("head_sha") != config["artifactSourceCommit"] or run.get("event") != "push" or run.get("head_branch") != "main" or run.get("path") != ".github/workflows/ci.yml" or run.get("repository",{}).get("full_name") != repository:
        raise ValueError("artifact source differs from reviewed main workflow")
    for page in range(1,11):
        jobs = request(prefix+"/jobs?filter=latest&per_page=100&page="+str(page)).get("jobs",[])
        for job in jobs:
            if job.get("name") == job_name:
                if job.get("status") != "completed" or job.get("conclusion") != "success":
                    raise ValueError("managed SSH artifact acceptance did not succeed")
                return {"verified":True,"run_id":config["artifactRunID"],"source_commit":config["artifactSourceCommit"]}
        if len(jobs)<100:
            break
    raise ValueError("managed SSH artifact acceptance job missing")


def digest(value):
    return "sha256:"+hashlib.sha256(canonical(value).encode()).hexdigest()


def name(value):
    if not isinstance(value, str) or not re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", value):
        raise ValueError("canonical Kubernetes name required")


def validate(config, receipt):
    expected = {"apiVersion", "kind", "generation", "expectedPreviousGeneration", "expectedPreviousDigest", "controllerNamespace", "controllerAccount", "runtimeConfigMap", "tenantNamespaces", "runtime", "artifactReceiptDigest", "artifactSourceCommit", "artifactRunID"}
    if config.get("artifactScope") in ("general-image", RETIRE_EDGE):
        expected.add("artifactScope")
    if set(config) != expected or config["apiVersion"] != "ssh.fugue.dev/v1" or config["kind"] != "ManagedSSHRuntimeIntent":
        raise ValueError("invalid managed SSH runtime declaration")
    previous, generation = config["expectedPreviousGeneration"], config["generation"]
    if type(previous) is not int or type(generation) is not int or not 0 <= previous < generation <= 2**53-1:
        raise ValueError("explicit runtime generation predecessor required")
    if (previous == 0 and config["expectedPreviousDigest"] != "") or (previous > 0 and not re.fullmatch(r"sha256:[a-f0-9]{64}", config["expectedPreviousDigest"])):
        raise ValueError("runtime predecessor digest required")
    for field in ["controllerNamespace", "controllerAccount", "runtimeConfigMap"]:
        name(config[field])
    options = config["runtime"]
    option_fields = {"schema", "namespace", "runtime_ids", "releases", "state_storage_class", "api_servers", "ingress_namespace", "ingress_pod_labels", "controller_namespace", "controller_pod_labels", "ingress_cidrs", "required_edges", "rollback_retention_seconds"}
    if not isinstance(options, dict) or not option_fields.issubset(options) or set(options) - option_fields - {"node_executors", "local_node_releases"} or options["schema"] != "fugue.managed-ssh-runtime/v1":
        raise ValueError("complete runtime configuration required")
    for field in ["namespace", "state_storage_class", "ingress_namespace", "controller_namespace"]:
        name(options[field])
    if options["namespace"] == config["controllerNamespace"] or options["controller_namespace"] != config["controllerNamespace"]:
        raise ValueError("dedicated SSH serving namespace required")
    tenants = config["tenantNamespaces"]
    if not isinstance(tenants, list) or not 1 <= len(tenants) <= 32 or len(set(tenants)) != len(tenants):
        raise ValueError("bounded explicit tenant namespace enrollment required")
    for namespace in tenants:
        name(namespace)
        if namespace in {options["namespace"], config["controllerNamespace"], "default", "kube-system", "kube-public", "kube-node-lease"}:
            raise ValueError("platform namespaces cannot be enrolled for tenant execution")
    if not isinstance(options["runtime_ids"], list) or not 1 <= len(options["runtime_ids"]) <= 32 or any(not isinstance(identifier, str) or not re.fullmatch(r"runtime_[A-Za-z0-9_-]+", identifier) for identifier in options["runtime_ids"]):
        raise ValueError("explicit runtime identities required")
    if type(config["artifactRunID"]) is not int or config["artifactRunID"] < 1 or not re.fullmatch(r"[a-f0-9]{40}",config["artifactSourceCommit"]):
        raise ValueError("exact CI artifact run and source required")
    if receipt.get("schema") != "fugue.managed-ssh-image-receipt/v1" or receipt.get("verified") is not True or receipt.get("network_policy_enforced") is not True or digest(receipt) != config["artifactReceiptDigest"] or receipt.get("source_commit") != config["artifactSourceCommit"]:
        raise ValueError("exact verified network-policy image receipt required")
    required_checks = {"candidate-publication", "native-ssh", "native-scp", "authorization-refresh", "graceful-retirement", "network-policy-allow-and-deny", "unchanged-workload"}
    if not required_checks.issubset(receipt.get("checks", [])) or not re.fullmatch(r"[a-f0-9]{40}", receipt.get("source_commit", "")):
        raise ValueError("artifact receipt omits required acceptance")
    enrollments = options.get("node_executors", [])
    if not isinstance(enrollments, list) or len(enrollments) > 64:
        raise ValueError("bounded explicit node enrollment required")
    if enrollments and "direct-runtime-api-outage-60s" not in receipt["checks"]:
        raise ValueError("node transport requires verified API outage continuity")
    seen, secrets, activations = set(), set(), set()
    local_releases = options.get("local_node_releases")
    if local_releases is not None and "local-node-socket-api-outage-60s" not in receipt["checks"]:
        raise ValueError("local node release requires verified Unix socket outage continuity")
    target_keys = {"tenant_id", "app_id", "namespace", "pod_name", "pod_uid", "container", "container_id", "user", "working_directory"}
    for enrollment in enrollments:
        required_fields = {"target", "node", "address", "tls_identity"}
        if not isinstance(enrollment, dict) or not required_fields.issubset(enrollment):
            raise ValueError("complete node executor binding required")
        local = enrollment["address"] == LOCAL_NODE
        if local:
            if not local_releases or set(enrollment) - required_fields - {"activate_slot"}:
                raise ValueError("local executor requires its separately verified release")
            if "activate_slot" in enrollment:
                activation = enrollment["activate_slot"]
                if not isinstance(activation, str) or not re.fullmatch(r"ssh-[a-f0-9]{32}", activation) or activation in activations:
                    raise ValueError("activation must select a distinct staged slot")
                activations.add(activation)
        elif set(enrollment) != required_fields | {"tls_secret"}:
            raise ValueError("externally provisioned executor requires its TLS Secret")
        target = enrollment["target"]
        if not isinstance(target, dict) or set(target) != target_keys or any(not isinstance(value, str) or not value or len(value) > 512 or any(ord(c) < 32 for c in value) for value in target.values()):
            raise ValueError("exact workload identity required for node executor")
        if target["namespace"] not in tenants or not re.fullmatch(r"containerd://[a-f0-9]{64}", target["container_id"]) or not target["working_directory"].startswith("/"):
            raise ValueError("node executor must bind an enrolled tenant container")
        for field in ("namespace", "pod_name", "container"):
            name(target[field])
        for field in ("node", "tls_identity") if local else ("node", "tls_identity", "tls_secret"):
            if not isinstance(enrollment[field], str):
                raise ValueError("invalid node transport identity")
            labels = enrollment[field].split(".")
            if len(enrollment[field]) > 253:
                raise ValueError("invalid node transport identity")
            for label in labels:
                name(label)
        value = enrollment["address"]
        key = (target["tenant_id"], target["app_id"])
        if key in seen or (not local and enrollment["tls_secret"] in secrets):
            raise ValueError("node enrollment and client credentials must be target-specific")
        seen.add(key)
        if local:
            continue
        if not isinstance(value, str):
            raise ValueError("node transport requires a private address")
        host, sep, port = value.rpartition(":")
        if not sep or not re.fullmatch(r"[1-9][0-9]{0,4}", port) or not 1 <= int(port) <= 65535:
            raise ValueError("node transport requires an explicit port")
        address = ipaddress.ip_address(host[1:-1] if host.startswith("[") and host.endswith("]") else host)
        private = ("10.0.0.0/8", "172.16.0.0/12", "192.168.0.0/16", "fc00::/7")
        if (address.version == 6) != (host.startswith("[") and host.endswith("]")) or not any(address in ipaddress.ip_network(cidr) for cidr in private):
            raise ValueError("node transport requires a private numeric address")
        secrets.add(enrollment["tls_secret"])
    expected_release = {"image":receipt.get("image"), "helper_digest":receipt.get("helper_digest"), "architecture":receipt.get("architecture")}
    verified_release = options["releases"] if local_releases is None or config.get("artifactScope") in ("general-image", RETIRE_EDGE) else local_releases
    if verified_release != {receipt.get("architecture"):expected_release} or not re.fullmatch(r"[^\s]+@sha256:[a-f0-9]{64}", expected_release["image"]) or not re.fullmatch(r"sha256:[a-f0-9]{64}", expected_release["helper_digest"]):
        raise ValueError("runtime release differs from verified immutable artifact")
    if not isinstance(options["api_servers"], list) or not 1 <= len(options["api_servers"]) <= 16:
        raise ValueError("bounded API egress required")
    for peer in options["api_servers"]:
        if set(peer) != {"cidr", "port"} or type(peer["port"]) is not int or not 1 <= peer["port"] <= 65535:
            raise ValueError("invalid API egress peer")
        exact_address(peer["cidr"])
    for cidr in options["ingress_cidrs"]:
        exact_address(cidr)
    for field in ["ingress_pod_labels", "controller_pod_labels"]:
        if not isinstance(options[field], dict) or not options[field] or len(options[field]) > 16:
            raise ValueError("explicit traffic source selectors required")
    if type(options["rollback_retention_seconds"]) is not int or not 3600 <= options["rollback_retention_seconds"] <= 30*86400:
        raise ValueError("bounded rollback retention required")
    if not isinstance(options["required_edges"],list) or len(options["required_edges"])>64:
        raise ValueError("bounded edge consumers required")
    seen_edges=set()
    for edge in options["required_edges"]:
        if 'publication_suspended' in edge and type(edge['publication_suspended']) is not bool:
            raise ValueError('publication suspension must be explicit boolean intent')
        base_fields={"edge_id","edge_group_id","namespace","pod_labels","public_address"}
        service_fields={"public_service","service_uid","image"}
        if set(edge)-{'publication_suspended'} not in (base_fields,base_fields|service_fields,base_fields|service_fields|{'binding_publication'}) or edge["edge_id"] in seen_edges:
            raise ValueError("invalid or duplicated edge consumer")
        if "public_service" in edge:
            name(edge["public_service"])
            if not isinstance(edge["service_uid"],str) or not re.fullmatch(r'[A-Za-z0-9-]{1,128}',edge["service_uid"]) or not isinstance(edge["image"],str) or not re.fullmatch(r'[^\s]+@sha256:[a-f0-9]{64}',edge["image"]):
                raise ValueError("Service-backed consumer requires exact Service UID and immutable image")
        if 'binding_publication' in edge:
            policy=edge['binding_publication']
            if set(policy)!={'port_start','port_end','intent_digest'} or type(policy['port_start']) is not int or type(policy['port_end']) is not int or not 1024<=policy['port_start']<=policy['port_end']<=65535 or not re.fullmatch(r'sha256:[a-f0-9]{64}',policy['intent_digest']):
                raise ValueError('explicit bounded managed binding publication required')
        name(edge["namespace"])
        name(edge["edge_id"])
        name(edge["edge_group_id"])
        address=ipaddress.ip_address(edge["public_address"])
        if address.is_unspecified or address.is_loopback or not isinstance(edge["pod_labels"],dict) or not edge["pod_labels"]:
            raise ValueError("edge consumer lacks an exact public address and selector")
        seen_edges.add(edge["edge_id"])
    return config


def exact_address(cidr):
    network = ipaddress.ip_network(cidr, strict=True)
    if network.prefixlen != network.max_prefixlen or network.network_address.is_unspecified:
        raise ValueError("network access must be limited to exact addresses")


def get_enrollment_resource(kube, kind, resource, namespace=None):
    args = ["get", kind, resource, "--ignore-not-found", "-o", "json"]
    if namespace:
        args.extend(["-n", namespace])
    try:
        raw = kube(args)
        value = strict_json(raw) if raw.strip() else {}
    except (ValueError, RuntimeError, subprocess.SubprocessError):
        raise ValueError(f"node enrollment: could not read {kind} {resource}") from None
    if not isinstance(value, dict):
        raise ValueError(f"node enrollment: invalid {kind} {resource}")
    meta = value.get("metadata", {})
    if meta.get("name") != resource or (namespace and meta.get("namespace") != namespace) or meta.get("deletionTimestamp"):
        raise ValueError(f"node enrollment: {kind} {resource} is missing, mismatched or terminating")
    return value


def verify_gateway_certificate(secret):
    # Never include data, validation output or private file paths in workflow logs.
    identity = secret["metadata"]["name"]
    try:
        if secret.get("type") not in {"Opaque", "kubernetes.io/tls"}:
            raise ValueError
        data = secret.get("data", {})
        files = {}
        for key in ("ca.pem", "tls.crt", "tls.key"):
            encoded = data.get(key)
            if not isinstance(encoded, str) or not 1 <= len(encoded) <= 65536:
                raise ValueError
            files[key] = base64.b64decode(encoded, validate=True)
        first_certificate = re.search(rb"-----BEGIN CERTIFICATE-----\r?\n.*?-----END CERTIFICATE-----", files["tls.crt"], re.DOTALL)
        if first_certificate is None:
            raise ValueError
        leaf = ssl.PEM_cert_to_DER_cert(first_certificate[0].decode("ascii"))
        with tempfile.TemporaryDirectory(prefix="fugue-managed-ssh-tls-") as directory:
            paths = {key: Path(directory) / key for key in files}
            for key, payload in files.items():
                with os.fdopen(os.open(paths[key], os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "wb") as stream:
                    stream.write(payload)
            context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            context.load_cert_chain(paths["tls.crt"], paths["tls.key"], password=lambda: b"")
            # Explicit trust and client purpose, no trust inherited from the runner.
            subprocess.run(
                ["openssl", "verify", "-purpose", "sslclient", "-trusted", paths["ca.pem"],
                 "-untrusted", paths["tls.crt"], paths["tls.crt"]],
                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True, timeout=5,
            )
    except (OSError, ValueError, subprocess.SubprocessError):
        raise ValueError(f"node enrollment: invalid or unusable gateway TLS Secret {identity}") from None
    return hashlib.sha256(leaf).digest()


def node_candidate_ready(kube, namespace, enrollment, architecture, release):
    slot = enrollment["activate_slot"]
    target = enrollment["target"]
    expected_labels = {"fugue.pro/ssh-instance": slot, "fugue.pro/ssh-app-id": target["app_id"], "fugue.pro/ssh-tenant-id": target["tenant_id"]}
    for name, entrypoint, host_network in [(slot, None, False), (slot + "-agent", ["/usr/local/bin/fugue-ssh-node"], True)]:
        workload = get_enrollment_resource(kube, "deployment", name, namespace)
        meta, spec, status = (workload.get(field, {}) for field in ("metadata", "spec", "status"))
        pod = spec.get("template", {}).get("spec", {})
        containers = pod.get("containers", [])
        match_terms = pod.get("affinity", {}).get("nodeAffinity", {}).get("requiredDuringSchedulingIgnoredDuringExecution", {}).get("nodeSelectorTerms")
        want_terms = [{"matchFields": [{"key": "metadata.name", "operator": "In", "values": [enrollment["node"]]}]}]
        args = (containers[0].get("args", []) if len(containers) == 1 else [])
        arg = ("--listen=" if host_network else "--node-executor=") + LOCAL_NODE
        if (not all(meta.get("labels", {}).get(k) == v for k, v in expected_labels.items())
                or not isinstance(meta.get("generation"), int) or status.get("observedGeneration") != meta["generation"]
                or spec.get("replicas") != 1 or status.get("availableReplicas") != 1 or status.get("updatedReplicas") != 1
                or bool(pod.get("hostNetwork", False)) != host_network or match_terms != want_terms or len(containers) != 1
                or pod.get("nodeSelector", {}).get("kubernetes.io/arch") != architecture or containers[0].get("image") != release["image"]
                or containers[0].get("command") != entrypoint or arg not in args
                or "--helper-digest=" + release["helper_digest"] not in args
                or (not host_network and (pod.get("automountServiceAccountToken") is not False or "--node-executor-name=" + enrollment["tls_identity"] not in args))):
            raise ValueError(f"node enrollment: deployment {name} is not the ready staged local executor")
    secret = get_enrollment_resource(kube, "secret", slot + "-gateway-tls", namespace)
    if not all(secret["metadata"].get("labels", {}).get(k) == v for k, v in expected_labels.items()):
        raise ValueError("node enrollment: gateway Secret ownership differs from staged slot")
    return secret


def verify_node_enrollments(options, kube):
    nodes, client_certificates = {}, set()
    for enrollment in options.get("node_executors", []):
        target = enrollment["target"]
        pod = get_enrollment_resource(kube, "pod", target["pod_name"], target["namespace"])
        meta, spec, status = (pod.get(field, {}) for field in ("metadata", "spec", "status"))
        labels = meta.get("labels", {})
        containers = [container for container in spec.get("containers", []) if container.get("name") == target["container"]]
        matching_status = [entry for entry in status.get("containerStatuses", []) if entry.get("name") == target["container"]]
        if (meta.get("uid") != target["pod_uid"] or spec.get("nodeName") != enrollment["node"]
                or labels.get("fugue.pro/tenant-id") != target["tenant_id"] or labels.get("fugue.pro/app-id") != target["app_id"]
                or any(spec.get(field) for field in ("hostNetwork", "hostPID", "hostIPC"))
                or len(containers) != 1 or containers[0].get("securityContext", {}).get("privileged")
                or len(matching_status) != 1 or matching_status[0].get("containerID") != target["container_id"]
                or not isinstance(matching_status[0].get("state", {}).get("running"), dict)):
            raise ValueError(f"node enrollment: Pod {target['pod_name']} does not match the approved running incarnation")
        node_name = enrollment["node"]
        if node_name not in nodes:
            node = get_enrollment_resource(kube, "node", node_name)
            status = node.get("status", {})
            info = status.get("nodeInfo", {})
            if (info.get("operatingSystem") != "linux"
                    or not info.get("containerRuntimeVersion", "").startswith("containerd://")
                    or not any(condition.get("type") == "Ready" and condition.get("status") == "True" for condition in status.get("conditions", []))):
                raise ValueError(f"node enrollment: node {node_name} is not Ready with a supported Linux containerd runtime")
            nodes[node_name] = info.get("architecture")
        architecture = nodes[node_name]
        if enrollment["address"] == LOCAL_NODE:
            release = options["local_node_releases"].get(architecture)
            if release is None:
                raise ValueError("node enrollment: node has no matching local runtime artifact")
            if "activate_slot" not in enrollment:
                continue  # Only the controller may provision the stage's credentials.
            secret = node_candidate_ready(kube, options["namespace"], enrollment, architecture, release)
        else:
            if architecture not in options["releases"]:
                raise ValueError("node enrollment: node architecture has no matching runtime artifact")
            secret = get_enrollment_resource(kube, "secret", enrollment["tls_secret"], options["namespace"])
        fingerprint = verify_gateway_certificate(secret)
        if fingerprint in client_certificates:
            raise ValueError("node enrollment: gateway TLS leaf reused across targets")
        client_certificates.add(fingerprint)


def objects(config):
    options = config["runtime"]
    namespace, controller_namespace, account = options["namespace"], config["controllerNamespace"], config["controllerAccount"]
    labels = {"app.kubernetes.io/managed-by":MANAGER}
    resources = [{"apiVersion":"v1", "kind":"Namespace", "metadata":{"name":namespace, "labels":dict(labels, **{"fugue.pro/managed-ssh-control":"true"})}}, {"apiVersion":"networking.k8s.io/v1", "kind":"NetworkPolicy", "metadata":{"name":"managed-ssh-default-deny", "namespace":namespace, "labels":labels}, "spec":{"podSelector":{}, "policyTypes":["Ingress", "Egress"]}}]
    rules = [{"apiGroups":[""], "resources":["secrets", "serviceaccounts", "services", "persistentvolumeclaims"], "verbs":["get", "create", "update", "patch"]}, {"apiGroups":["apps"], "resources":["deployments"], "verbs":["get", "create", "update", "patch"]}, {"apiGroups":["networking.k8s.io"], "resources":["networkpolicies"], "verbs":["get", "create", "update", "patch"]}]
    assignments = [(namespace, rules)]
    for tenant in config["tenantNamespaces"]:
        assignments.append((tenant, [{"apiGroups":[""], "resources":["pods"], "verbs":["get", "list"]}, {"apiGroups":[""], "resources":["pods/exec"], "verbs":["get", "create"]}, {"apiGroups":["rbac.authorization.k8s.io"], "resources":["roles", "rolebindings"], "verbs":["get", "create", "update", "patch"]}]))
    for selected_namespace, permissions in assignments:
        metadata = {"name":"managed-ssh-controller", "namespace":selected_namespace, "labels":labels}
        resources.extend([{"apiVersion":"rbac.authorization.k8s.io/v1", "kind":"Role", "metadata":dict(metadata), "rules":permissions}, {"apiVersion":"rbac.authorization.k8s.io/v1", "kind":"RoleBinding", "metadata":dict(metadata), "roleRef":{"apiGroup":"rbac.authorization.k8s.io", "kind":"Role", "name":metadata["name"]}, "subjects":[{"kind":"ServiceAccount", "name":account, "namespace":controller_namespace}]}])
    publication_services={}
    for edge in options['required_edges']:
        if edge.get('binding_publication'):
            publication_services.setdefault(edge['namespace'],set()).add(edge['public_service'])
    for selected_namespace,names in sorted(publication_services.items()):
        metadata={'name':'managed-ssh-public-binding','namespace':selected_namespace,'labels':labels}
        rules=[{'apiGroups':[''],'resources':['services'],'resourceNames':sorted(names),'verbs':['get','patch']}]
        resources.extend([{'apiVersion':'rbac.authorization.k8s.io/v1','kind':'Role','metadata':dict(metadata),'rules':rules},{'apiVersion':'rbac.authorization.k8s.io/v1','kind':'RoleBinding','metadata':dict(metadata),'roleRef':{'apiGroup':'rbac.authorization.k8s.io','kind':'Role','name':metadata['name']},'subjects':[{'kind':'ServiceAccount','name':account,'namespace':controller_namespace}]}])
    return resources


def check_general_image(config, previous, runtime_json):
    """Only the general image and its helper may change under this receipt.

    Local executors select a separate release by exact workload identity.
    Their bindings, slots and authorization cannot be created or changed here.
    """
    old = previous["runtime"]
    runtime = config["runtime"]
    if runtime_json != canonical(old):
        raise ValueError("live runtime differs from its declaration")
    if (config["tenantNamespaces"] != previous["tenantNamespaces"] or
            runtime["releases"].keys() != old["releases"].keys() or
            dict(runtime, releases=old["releases"]) != old):
        raise ValueError("general image release cannot modify enrollment or policy")


def retirement_role(config, previous, runtime_json):
    """Only remove one suspended publication with a surviving peer.

    The data and grants of every executor stay byte-for-byte unchanged.
    A departed workload cannot authorize a new target or block a revocation.
    """
    old, new = previous["runtime"], config["runtime"]
    if runtime_json != canonical(old):
        raise ValueError("live runtime differs from its declaration")
    if previous == config:
        return None
    edges = new["required_edges"]
    removed = [edge for edge in old["required_edges"] if edge not in edges]
    if (len(removed) != 1 or not removed[0].get("binding_publication") or
            removed[0].get("publication_suspended") is not True or
            config["tenantNamespaces"] != previous["tenantNamespaces"] or
            edges != [edge for edge in old["required_edges"] if edge != removed[0]] or
            canonical(dict(old, required_edges=edges)) != canonical(new)):
        raise ValueError("only one suspended SSH publication may be retired")
    retiring = removed[0]
    if not any(edge["edge_group_id"] == retiring["edge_group_id"] and
               edge["namespace"] == retiring["namespace"] and edge.get("binding_publication") and
               edge["public_address"] != retiring["public_address"] and
               not edge.get("publication_suspended") for edge in edges):
        raise ValueError("retirement needs an active SSH publication in the same group")
    desired = objects(config)
    changed = [obj for obj in objects(previous) if obj not in desired]
    if (len(changed) != 1 or changed[0]["kind"] != "Role" or
            changed[0]["metadata"]["name"] != "managed-ssh-public-binding"):
        raise ValueError("retirement must narrow one public binding grant")
    return changed[0]


def reconcile(config, receipt, kube=kubectl):
    validate(config, receipt)
    configuration_digest = digest(config)
    namespace, configmap = config["controllerNamespace"], config["runtimeConfigMap"]
    raw = kube(["get", "configmap", configmap, "-n", namespace, "--ignore-not-found", "-o", "json"])
    current = strict_json(raw) if raw.strip() else None
    general_only = config.get("artifactScope") == "general-image"
    retiring = config.get("artifactScope") == RETIRE_EDGE
    prior_role = None
    if current:
        metadata = current.get("metadata", {})
        annotations = metadata.get("annotations", {})
        if metadata.get("labels", {}).get("app.kubernetes.io/managed-by") != MANAGER or metadata.get("deletionTimestamp"):
            raise ValueError("foreign runtime configuration")
        previous_declaration = strict_json(current.get("data",{}).get("declaration.json",""))
        if digest(previous_declaration) != annotations.get(DIGEST):
            raise ValueError("stored declaration failed integrity validation")
        for field in ["controllerNamespace","controllerAccount","runtimeConfigMap"]:
            if previous_declaration[field] != config[field]:
                raise ValueError("configuration update cannot transfer controller ownership")
        if previous_declaration["runtime"]["namespace"] != config["runtime"]["namespace"] or not set(previous_declaration["tenantNamespaces"]).issubset(config["tenantNamespaces"]):
            raise ValueError("namespace removal requires explicit authorization and serving retirement")
        if retiring:
            prior_role = retirement_role(config, previous_declaration, current["data"].get("runtime.json"))
        elif general_only:
            check_general_image(config, previous_declaration, current["data"].get("runtime.json"))
        elif "local_node_releases" in config["runtime"] and previous_declaration["runtime"]["releases"] != config["runtime"]["releases"]:
            raise ValueError("local node artifact publication cannot change the general runtime image")
        if annotations.get(GENERATION) == str(config["generation"]):
            if annotations.get(DIGEST) != configuration_digest or current.get("data", {}).get("runtime.json") != canonical(config["runtime"]):
                raise ValueError("same-generation runtime substitution")
        elif annotations.get(GENERATION) != str(config["expectedPreviousGeneration"]) or annotations.get(DIGEST) != config["expectedPreviousDigest"]:
            raise ValueError("runtime configuration predecessor changed")
    elif general_only or retiring or config["expectedPreviousGeneration"] != 0 or "local_node_releases" in config["runtime"]:
        raise ValueError("existing runtime configuration missing; explicit restoration required")
    # The controller can automatically select a verified successor. Reject bad
    # live enrollment inputs before touching RBAC or publishing any intent.
    consumers = config["runtime"]
    if general_only:
        # External node executors share the general release. Local ones
        # remain pinned and must never fall back to the general executor.
        consumers = dict(consumers, node_executors=[
            e for e in consumers.get("node_executors", []) if e["address"] != LOCAL_NODE])
    if not retiring:
        verify_node_enrollments(consumers, kube)
    for tenant in config["tenantNamespaces"]:
        metadata = strict_json(kube(["get", "namespace", tenant, "-o", "json"])).get("metadata", {})
        if metadata.get("name") != tenant or metadata.get("deletionTimestamp"):
            raise ValueError("tenant execution namespace missing or terminating")
    planned = []
    reduction = None
    for desired in objects(config):
        metadata = desired["metadata"]
        args = ["get", desired["kind"], metadata["name"], "--ignore-not-found", "-o", "json"]
        if metadata.get("namespace"):
            args.extend(["-n", metadata["namespace"]])
        existing = kube(args)
        if general_only or retiring:
            # An image change or retirement cannot repair or create grants.
            actual = strict_json(existing) if existing.strip() else {}
            observed = actual.get("metadata", {})
            if (observed.get("deletionTimestamp") or
                    any(observed.get("labels", {}).get(k) != v for k, v in metadata["labels"].items())):
                raise ValueError("existing SSH ownership, grants or network policy drifted")
            if all(actual.get(k) == v for k, v in desired.items() if k != "metadata"):
                continue
            if (not prior_role or desired["kind"] != "Role" or metadata != prior_role["metadata"] or
                    observed.get("namespace") != metadata["namespace"] or observed.get("name") != metadata["name"] or
                    not observed.get("uid") or not observed.get("resourceVersion") or
                    actual.get("rules") != prior_role["rules"]):
                raise ValueError("existing SSH ownership, grants or network policy drifted")
            reduction = (args, dict(actual, rules=desired["rules"]))
            continue
        if existing.strip():
            previous = strict_json(existing).get("metadata", {})
            if previous.get("labels", {}).get("app.kubernetes.io/managed-by") != MANAGER or previous.get("deletionTimestamp"):
                raise ValueError("runtime resource ownership differs from reviewed declaration")
            desired["metadata"]["resourceVersion"] = previous["resourceVersion"]
        planned.append(desired)
    if reduction:
        lookup, role = reduction
        kube(["replace", "-f", "-"], role)
        updated = strict_json(kube(lookup))
        if (updated["metadata"]["uid"] != role["metadata"]["uid"] or updated.get("rules") != role["rules"]):
            raise ValueError("SSH publication permission was not revoked")
    for desired in planned:
        try:
            kube(["apply", "--server-side", "--field-manager="+MANAGER, "-f", "-"], desired)
        except Exception:
            metadata=desired['metadata']
            raise RuntimeError("runtime publication failed for "+desired['kind']+" "+metadata.get('namespace','')+"/"+metadata['name']+" at expected resourceVersion "+metadata.get('resourceVersion','absent')) from None
    desired = {"apiVersion":"v1", "kind":"ConfigMap", "metadata":{"name":configmap,"namespace":namespace,"labels":{"app.kubernetes.io/managed-by":MANAGER},"annotations":{GENERATION:str(config["generation"]),DIGEST:configuration_digest}}, "data":{"runtime.json":canonical(config["runtime"]),"declaration.json":canonical(config)}}
    if current:
        desired["metadata"]["resourceVersion"] = current["metadata"]["resourceVersion"]
        desired["metadata"]["uid"] = current["metadata"]["uid"]
    kube(["replace" if current else "create", "-f", "-"], desired)
    actual = strict_json(kube(["get", "configmap", configmap, "-n", namespace, "-o", "json"]))
    if actual.get("data") != desired["data"] or actual.get("metadata", {}).get("annotations", {}).get(DIGEST) != configuration_digest:
        raise ValueError("published runtime configuration did not verify")
    return {"verified":True,"generation":config["generation"],"digest":configuration_digest,"image":receipt["image"]}


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("declaration")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--receipt")
    source.add_argument("--verify-artifact-run", action="store_true")
    parser.add_argument("--validate-only", action="store_true")
    args = parser.parse_args()
    config = strict_json(Path(args.declaration).read_bytes())
    if args.verify_artifact_run:
        print(canonical(verify_artifact_run(config, os.environ.get("GITHUB_REPOSITORY"), os.environ.get("GH_TOKEN"))))
        raise SystemExit(0)
    receipt = strict_json(Path(args.receipt).read_bytes())
    validate(config, receipt)
    print(canonical({"valid":True,"generation":config["generation"]} if args.validate_only else reconcile(config, receipt)))
