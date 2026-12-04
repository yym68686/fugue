"""Render Pod-local diagnostics without changing public serving resources.

The release must separately pin the workload/account/image in the issuer and
verify diagnostic network policy. This renderer grants nothing and never rolls
a workload.
"""

from copy import deepcopy
from urllib.parse import urlsplit

from scripts.prepare_observation_worker_diagnostic_wiring import (
    AUDIENCE, BUNDLE_DIR, DNS_NAME, ENROLLMENT_DIR, PINNED_IMAGE, RENEWER,
    RESERVED_VOLUMES, TRUST_DIR, UID, mount, project_keys,
)


PREFIX = "FUGUE_PASSIVE_ASN_DIAGNOSTIC_"
PORT_NAME = "asn-observation"
PORT = 9443
KINDS = {"Deployment", "DaemonSet"}
SERVER_BUNDLE_DIR = BUNDLE_DIR + "/server"


def field(name, path):
    return {"name": name, "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": path}}}


def overlaps(path):
    if not isinstance(path, str) or not path.startswith("/") or path == "/":
        return True
    return any(path.rstrip("/") == reserved or path.startswith(reserved + "/")
               or reserved.startswith(path.rstrip("/") + "/")
               for reserved in (BUNDLE_DIR, TRUST_DIR, ENROLLMENT_DIR))


def prepare(raw, *, kind, workload, container, role, account, renewer_image, trust, origin):
    if (kind not in KINDS or role not in ("dns", "front") or not DNS_NAME.fullmatch(workload)
            or not DNS_NAME.fullmatch(container) or not DNS_NAME.fullmatch(account) or account == "default"
            or not PINNED_IMAGE.fullmatch(renewer_image) or not DNS_NAME.fullmatch(trust)):
        raise ValueError("expected a named backend and a dedicated diagnostic enrollment account")
    output = deepcopy(raw)
    targets = [obj for obj in output["items"] if obj["kind"] in KINDS]
    if output.get("kind") != "ComponentResourceSet" or len(targets) != 1:
        raise ValueError("expected one serving workload")
    target = targets[0]
    namespace = target["metadata"]["namespace"]
    url = urlsplit(origin)
    if (target["kind"] != kind or target["metadata"]["name"] != workload or not DNS_NAME.fullmatch(namespace)
            or origin != f"https://fugue-observation-identity.{namespace}.svc:8443" or url.path or url.query or url.fragment):
        raise ValueError("unexpected backend scope or issuer Service")
    spec = target["spec"]["template"]["spec"]
    servers = spec["containers"]
    if (len(servers) != 1 or servers[0]["name"] != container
            or spec.get("automountServiceAccountToken") is not False or spec.get("serviceAccountName") != account
            or any(spec.get(key) for key in ("hostNetwork", "hostPID", "hostIPC", "shareProcessNamespace",
                                            "initContainers", "ephemeralContainers"))):
        raise ValueError("backend requires separate account provisioning before enrollment")
    existing_account = [obj for obj in output["items"]
                        if obj["kind"] == "ServiceAccount" and obj["metadata"]["name"] == account]
    if existing_account:
        if (len(existing_account) != 1 or existing_account[0]["metadata"].get("namespace") != namespace
                or existing_account[0].get("automountServiceAccountToken") is not False
                or existing_account[0].get("secrets") or existing_account[0].get("imagePullSecrets")):
            raise ValueError("declared backend account has unexpected credentials")
    server = servers[0]
    security = spec.setdefault("securityContext", {})
    if (security.get("fsGroup", UID) != UID or server.get("envFrom") or server.get("volumeDevices")
            or server.get("securityContext", {}).get("privileged")
            or server.get("securityContext", {}).get("allowPrivilegeEscalation") is not False):
        raise ValueError("backend is not isolated for diagnostic credentials")
    env, mounts = server.setdefault("env", []), server.setdefault("volumeMounts", [])
    ports, volumes = server.setdefault("ports", []), spec.setdefault("volumes", [])
    if (any(v["name"].startswith(PREFIX) for v in env)
            or any(m["name"] in RESERVED_VOLUMES or overlaps(m["mountPath"]) for m in mounts)
            or any(v["name"] in RESERVED_VOLUMES for v in volumes)
            or any(p.get("name") == PORT_NAME or PORT in (p.get("containerPort"), p.get("hostPort")) for p in ports)):
        raise ValueError("backend has conflicting diagnostic settings")

    security["fsGroup"] = UID
    ports.append({"name": PORT_NAME, "protocol": "TCP", "containerPort": PORT})
    bundle = {"name": "passive-asn-bundle", "emptyDir": {"medium": "Memory", "sizeLimit": "1Mi"}}
    roots = project_keys(trust, ("diagnostic-ca.crt", "issuer-tls-ca.crt"))
    roots["name"] = "passive-asn-trust"
    enrollment = {"name": "passive-asn-enrollment", "projected": {"defaultMode": 288, "sources": [
        {"serviceAccountToken": {"audience": AUDIENCE, "expirationSeconds": 600, "path": "token"}},
    ]}}
    volumes.extend((bundle, roots, enrollment))
    mounts.extend((mount(bundle["name"], BUNDLE_DIR), mount(roots["name"], TRUST_DIR)))
    env.extend((
        field(PREFIX + "POD_IP", "status.podIP"),
        field(PREFIX + "POD_NAMESPACE", "metadata.namespace"),
        field(PREFIX + "POD_UID", "metadata.uid"),
        {"name": PREFIX + "PORT", "value": str(PORT)},
        {"name": PREFIX + "CREDENTIAL_DIR", "value": SERVER_BUNDLE_DIR},
        {"name": PREFIX + "CA_FILE", "value": TRUST_DIR + "/diagnostic-ca.crt"},
    ))
    servers.append({
        "name": RENEWER, "image": renewer_image, "imagePullPolicy": "IfNotPresent",
        "args": ["renew", "--role=" + role, "--namespace=$(POD_NAMESPACE)", "--pod-uid=$(POD_UID)",
                 "--share-server-bundle-with-pod-group", "--issuer-origin=" + origin,
                 "--issuer-tls-ca=" + TRUST_DIR + "/issuer-tls-ca.crt", "--diagnostic-ca=" + TRUST_DIR + "/diagnostic-ca.crt",
                 "--token=" + ENROLLMENT_DIR + "/token", "--credentials=" + SERVER_BUNDLE_DIR],
        "env": [field("POD_NAMESPACE", "metadata.namespace"), field("POD_UID", "metadata.uid")],
        "volumeMounts": [mount(bundle["name"], BUNDLE_DIR, read_only=False), mount(roots["name"], TRUST_DIR),
                         mount(enrollment["name"], ENROLLMENT_DIR)],
        "securityContext": {"runAsNonRoot": True, "runAsUser": UID, "runAsGroup": UID,
                            "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                            "seccompProfile": {"type": "RuntimeDefault"}, "capabilities": {"drop": ["ALL"]}},
        "resources": {"requests": {"cpu": "5m", "memory": "16Mi"}, "limits": {"cpu": "100m", "memory": "48Mi"}},
    })
    return output
