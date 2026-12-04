"""Render an observer renewal sidecar; never install resources or grant access."""

import argparse
from copy import deepcopy
import json
from pathlib import Path
import re
from urllib.parse import urlsplit


WORKER = "fugue-observation-worker"
CONTAINER = "observation-worker"
RENEWER = "diagnostic-renewer"
UID = 65532
AUDIENCE = "passive-asn-diagnostic-issuer.fugue.internal"
BUNDLE_DIR = "/var/run/fugue-passive-asn/bundle"
TRUST_DIR = "/var/run/fugue-passive-asn/trust"
ENROLLMENT_DIR = "/var/run/fugue-passive-asn/enrollment"
KUBE_DIR = "/var/run/secrets/kubernetes.io/serviceaccount"
SHADOW = "FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_"
RESERVED_VOLUMES = {"passive-asn-bundle", "passive-asn-trust", "passive-asn-enrollment", "passive-asn-inventory"}
DNS_NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
PINNED_IMAGE = re.compile(r"[a-z0-9][a-z0-9./:_-]*@sha256:[a-f0-9]{64}")


def mount(name, path, *, read_only=True):
    return {"name": name, "mountPath": path, "readOnly": read_only}


def project_keys(name, keys, mode=292):
    return {"name": name, "configMap": {"name": name, "defaultMode": mode,
                                       "items": [{"key": key, "path": key} for key in keys]}}


def prepare(raw, *, renewer_image, trust, origin, with_inventory=False):
    """Keep unrelated Worker behavior intact and fail closed on inherited mounts."""
    output = deepcopy(raw)
    deployments = [obj for obj in output["items"] if obj.get("kind") == "Deployment"]
    if output.get("kind") != "ComponentResourceSet" or len(deployments) != 1:
        raise ValueError("expected one Observation Worker deployment")
    deployment = deployments[0]
    namespace = deployment["metadata"].get("namespace", "")
    if (deployment["metadata"].get("name") != WORKER or not DNS_NAME.fullmatch(namespace)
            or not PINNED_IMAGE.fullmatch(renewer_image) or not DNS_NAME.fullmatch(trust)):
        raise ValueError("diagnostic wiring requires scoped namespaces and an immutable helper image")
    url = urlsplit(origin)
    if (url.scheme != "https" or url.netloc != f"fugue-observation-identity.{namespace}.svc:8443"
            or url.path or url.query or url.fragment or origin != f"https://{url.netloc}"):
        raise ValueError("diagnostic helper must use the internal TLS issuer Service")

    spec = deployment["spec"]["template"]["spec"]
    if (spec.get("serviceAccountName") != WORKER or spec.get("automountServiceAccountToken") is not False
            or len(spec.get("containers", [])) != 1 or spec["containers"][0].get("name") != CONTAINER
            or any(spec.get(key) for key in ("hostNetwork", "hostPID", "hostIPC", "shareProcessNamespace",
                                             "initContainers", "ephemeralContainers", "imagePullSecrets"))):
        raise ValueError("expected a token-free Observation Worker predecessor")
    worker = spec["containers"][0]
    security = spec.get("securityContext", {})
    container_security = worker.get("securityContext", {})
    if (security.get("runAsNonRoot") is not True or security.get("runAsUser") != UID or security.get("runAsGroup") != UID
            or security.get("fsGroup", UID) != UID or worker.get("envFrom") or worker.get("volumeDevices")
            or container_security.get("privileged") or container_security.get("allowPrivilegeEscalation") is not False
            or container_security.get("runAsUser", UID) != UID or container_security.get("runAsGroup", UID) != UID):
        raise ValueError("observation worker cannot share a private diagnostic bundle")
    security["fsGroup"] = UID
    existing = spec.setdefault("volumes", [])
    if any(v.get("name") in RESERVED_VOLUMES or v.get("hostPath") or
           any("serviceAccountToken" in source for source in v.get("projected", {}).get("sources", [])) for v in existing):
        raise ValueError("observation worker already has a credential or conflicting mount")
    env = worker.setdefault("env", [])
    mounts = worker.setdefault("volumeMounts", [])
    protected = (BUNDLE_DIR, TRUST_DIR, ENROLLMENT_DIR, KUBE_DIR)
    if any(v.get("name", "").startswith(SHADOW) for v in env) or any(
            m.get("name") in RESERVED_VOLUMES or type(m.get("mountPath")) is not str or
            any(m["mountPath"] == p or m["mountPath"].startswith(p + "/") or p.startswith(m["mountPath"].rstrip("/") + "/")
                for p in protected) for m in mounts):
        raise ValueError("observation worker already has an overlapping diagnostic setting")

    env.extend([
        {"name": SHADOW + "CREDENTIAL_DIR", "value": BUNDLE_DIR},
        {"name": SHADOW + "CA_FILE", "value": TRUST_DIR + "/diagnostic-ca.crt"},
        {"name": SHADOW + "MODE", "value": "compare" if with_inventory else "enrollment-only"},
    ])
    bundle = {"name": "passive-asn-bundle", "emptyDir": {"medium": "Memory", "sizeLimit": "1Mi"}}
    roots = project_keys(trust, ("diagnostic-ca.crt", "issuer-tls-ca.crt"))
    roots["name"] = "passive-asn-trust"
    enrollment = {"name": "passive-asn-enrollment", "projected": {"defaultMode": 288, "sources": [
        {"serviceAccountToken": {"audience": AUDIENCE, "expirationSeconds": 600, "path": "token"}},
    ]}}
    existing.extend([bundle, roots, enrollment])
    mounts.extend([mount(bundle["name"], BUNDLE_DIR), mount(roots["name"], TRUST_DIR)])
    if with_inventory:
        inventory = {"name": "passive-asn-inventory", "projected": {"defaultMode": 288, "sources": [
            {"serviceAccountToken": {"expirationSeconds": 600, "path": "token"}},
            {"configMap": {"name": "kube-root-ca.crt", "items": [{"key": "ca.crt", "path": "ca.crt"}]}},
        ]}}
        existing.append(inventory)
        mounts.append(mount(inventory["name"], KUBE_DIR))
        env.append({"name": SHADOW + "NAMESPACE", "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "metadata.namespace"}}})
    spec["containers"].append({
        "name": RENEWER, "image": renewer_image, "imagePullPolicy": "IfNotPresent",
        "args": ["renew", "--role=worker", "--issuer-origin=" + origin,
                 "--issuer-tls-ca=" + TRUST_DIR + "/issuer-tls-ca.crt", "--diagnostic-ca=" + TRUST_DIR + "/diagnostic-ca.crt",
                 "--token=" + ENROLLMENT_DIR + "/token", "--credentials=" + BUNDLE_DIR],
        "volumeMounts": [mount(bundle["name"], BUNDLE_DIR, read_only=False), mount(roots["name"], TRUST_DIR),
                         mount(enrollment["name"], ENROLLMENT_DIR)],
        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True, "capabilities": {"drop": ["ALL"]}},
        "resources": {"requests": {"cpu": "5m", "memory": "16Mi"}, "limits": {"cpu": "100m", "memory": "48Mi"}},
    })
    return output


def prepare_comparison(standby, enrolled, *, renewer_image, trust, origin):
    """Authorize only the inventory projection on the exact enrollment manifest.

    A comparison release still needs separate live identity, read grants,
    connectivity and rollback checks. Never derive a new template from live
    configuration that could already contain unrelated authority.
    """
    options = {"renewer_image": renewer_image, "trust": trust, "origin": origin}
    if prepare(standby, **options) != enrolled:
        raise ValueError("comparison requires the exact enrollment-only predecessor")
    return prepare(standby, with_inventory=True, **options)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("standby", type=Path)
    parser.add_argument("--renewer-image", required=True)
    parser.add_argument("--trust", required=True)
    parser.add_argument("--origin", required=True)
    parser.add_argument("--with-inventory", action="store_true", help="explicitly render the separate comparison credential")
    args = parser.parse_args()
    try:
        result = prepare(json.loads(args.standby.read_text()), renewer_image=args.renewer_image, trust=args.trust,
                         origin=args.origin, with_inventory=args.with_inventory)
    except (AttributeError, KeyError, OSError, TypeError, ValueError):
        parser.exit(1, "could not render scoped observation worker diagnostic wiring\n")
    print(json.dumps(result, separators=(",", ":"), sort_keys=True))


if __name__ == "__main__":
    main()
