"""Render only the Kubernetes read permissions used by the Passive ASN shadow."""

import re
import subprocess

from scripts.prepare_observation_worker_diagnostic_wiring import DNS_NAME, WORKER
from scripts.provision_observation_worker_database import UID


NAME = WORKER + "-passive-asn-inventory"
NODE = re.compile(r"[a-z0-9](?:[a-z0-9.-]{0,251}[a-z0-9])?")


def valid_node(node):
    return (isinstance(node, str) and NODE.fullmatch(node) is not None
            and all(DNS_NAME.fullmatch(label) for label in node.split(".")))


def plan(namespace, account, account_uid, dns_nodes):
    """Pin the existing account incarnation and approved DNS nodes before grants.

    A release must apply/recheck the exact result and reconcile away its bindings
    on rollback. This function is pure and never grants or checks live access.
    """
    expected_uid = re.fullmatch(UID, account_uid)
    if not DNS_NAME.fullmatch(namespace) or not expected_uid:
        raise ValueError("invalid inventory namespace or account identity")
    meta = account["metadata"]
    if (account.get("kind") != "ServiceAccount" or (meta.get("namespace"), meta.get("name"), meta.get("uid"))
            != (namespace, WORKER, account_uid) or meta.get("deletionTimestamp") or account.get("secrets")
            or account.get("imagePullSecrets") or account.get("automountServiceAccountToken") is not False):
        raise ValueError("inventory requires the dedicated token-opt-in Worker account")
    if (type(dns_nodes) not in (list, tuple) or not 1 <= len(dns_nodes) <= 64
            or not all(map(valid_node, dns_nodes)) or len(set(dns_nodes)) != len(dns_nodes)):
        raise ValueError("DNS Node lookup must be bounded to approved exact names")

    def resource(kind, *, namespaced, body):
        metadata = {"name": NAME + ("" if namespaced else "-" + namespace)}
        if namespaced:
            metadata["namespace"] = namespace
        return {"apiVersion": "rbac.authorization.k8s.io/v1", "kind": kind, "metadata": metadata, **body}

    def bind(role):
        return resource(role["kind"] + "Binding", namespaced=role["kind"] == "Role", body={
            "roleRef": {"apiGroup": "rbac.authorization.k8s.io", "kind": role["kind"], "name": role["metadata"]["name"]},
            "subjects": [{"kind": "ServiceAccount", "namespace": namespace, "name": WORKER}],
        })

    role = resource("Role", namespaced=True, body={"rules": [
        {"apiGroups": [""], "resources": ["pods", "services"], "verbs": ["list"]},
        {"apiGroups": ["discovery.k8s.io"], "resources": ["endpointslices"], "verbs": ["list"]},
    ]})
    node_role = resource("ClusterRole", namespaced=False, body={"rules": [
        {"apiGroups": [""], "resources": ["nodes"], "verbs": ["get"], "resourceNames": sorted(dns_nodes)},
    ]})
    return [role, node_role, bind(role), bind(node_role)]


def verify_permissions(namespace, account, account_uid, dns_nodes, *, enabled, review):
    """Check effective access (or its revocation) without minting a token."""
    plan(namespace, account, account_uid, dns_nodes)
    if type(enabled) is not bool:
        raise ValueError("expected explicit Passive ASN inventory access mode")
    subject = {
        "user": f"system:serviceaccount:{namespace}:{WORKER}",
        "groups": ["system:authenticated", "system:serviceaccounts", "system:serviceaccounts:" + namespace],
    }
    namespaced_lists = (("", "pods"), ("", "services"), ("discovery.k8s.io", "endpointslices"))
    checks = [
        ({"verb": "list", "group": group, "resource": resource, "namespace": namespace}, enabled)
        for group, resource in namespaced_lists
    ]
    checks.extend(({"verb": "get", "resource": "nodes", "name": node}, enabled) for node in sorted(dns_nodes))
    checks.extend(({"verb": "list", "group": group, "resource": resource}, False)
                  for group, resource in namespaced_lists)
    checks.extend(({"verb": verb, "resource": "nodes"}, False) for verb in ("get", "list", "watch", "patch"))
    checks.extend(({"verb": verb, "resource": resource, "namespace": namespace, **fields}, False)
                  for verb, resource, fields in (
                      ("get", "pods", {"subresource": "proxy"}), ("create", "pods", {"subresource": "exec"}),
                      ("create", "pods", {"subresource": "portforward"}), ("patch", "pods", {}),
                      ("get", "secrets", {}), ("list", "secrets", {}),
                      ("create", "serviceaccounts", {"subresource": "token"}),
                      ("create", "rolebindings", {"group": "rbac.authorization.k8s.io"})))
    for attrs, allowed in checks:
        request = {"apiVersion": "authorization.k8s.io/v1", "kind": "SubjectAccessReview", "spec": {
            **subject, "resourceAttributes": {k: v for k, v in attrs.items() if v},
        }}
        operation = attrs["verb"] + " " + attrs["resource"]
        if "subresource" in attrs:
            operation += "/" + attrs["subresource"]
        try:
            response = review(request)
        except (OSError, ValueError, subprocess.SubprocessError) as exc:
            raise ValueError(f"Passive ASN Worker authorization is unavailable for {operation}") from exc
        status = response.get("status") if isinstance(response, dict) else None
        if (not isinstance(status, dict) or any(response.get(key) != value for key, value in request.items())
                or status.get("allowed") is not allowed or status.get("evaluationError", "") != ""
                or type(status.get("denied", False)) is not bool or (allowed and status.get("denied", False))):
            raise ValueError(f"Passive ASN Worker effective permissions do not match for {operation}")
