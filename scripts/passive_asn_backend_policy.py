"""Plan ingress for an unisolated Passive ASN backend without changing business ports."""

from scripts.prepare_observation_worker_diagnostic_wiring import DNS_NAME, RENEWER, WORKER
from scripts.prepare_passive_asn_server_diagnostics import PORT, PORT_NAME


BUSINESS_PORTS = {
    "front": frozenset({("TCP", 80), ("TCP", 443), ("TCP", 7831)}),
    "dns": frozenset({("TCP", 53), ("UDP", 53), ("TCP", 7834)}),
}
WORKER_LABELS = {"app.kubernetes.io/name": WORKER, "app.kubernetes.io/component": "observation-worker"}


def selects(selector, labels):
    """Interpret the Kubernetes selector, including absence for NotIn."""
    if not isinstance(selector, dict) or selector.keys() - {"matchLabels", "matchExpressions"}:
        raise ValueError("unknown Pod selector")
    match = all(labels.get(key) == value for key, value in selector.get("matchLabels", {}).items())
    for req in selector.get("matchExpressions", []):
        key, operation, values = req["key"], req["operator"], req.get("values", [])
        if operation in {"In", "NotIn"} and values:
            found = labels.get(key) in values
            match = match and (found if operation == "In" else not found)
        elif operation in {"Exists", "DoesNotExist"} and not values:
            match = match and ((key in labels) == (operation == "Exists"))
        else:
            raise ValueError("unknown Pod selector operator")
    return match


def declared_ports(container):
    entries = container.get("ports", [])
    ports = {(p.get("protocol", "TCP"), p["containerPort"]) for p in entries}
    if (len(ports) != len(entries) or any(p.get("hostPort") for p in entries)
            or any(type(number) is not int or not 1 <= number <= 65535 for _, number in ports)):
        raise ValueError("ambiguous or host-local serving ports")
    return ports


def plan(forward, policies, pods, *, role):
    """Use a full, fresh namespace inventory; refuse existing additive ingress.

    The caller still has to verify real serving and denied traffic with the
    production network plugin. No Service, egress, or RBAC is changed here.
    """
    namespace = forward["metadata"]["namespace"]
    name = forward["metadata"]["name"]
    policy_name = name + "-asn-observation"
    if (role not in BUSINESS_PORTS or forward.get("kind") != "DaemonSet"
            or not DNS_NAME.fullmatch(namespace) or not DNS_NAME.fullmatch(policy_name)):
        raise ValueError("invalid backend network target")
    spec = forward["spec"]
    selector = spec["selector"]
    labels = spec["template"]["metadata"]["labels"]
    workload_labels = selector.get("matchLabels", {})
    workload_uid = forward["metadata"].get("uid")
    if (not workload_uid or not workload_labels.get("app.kubernetes.io/component") or selector.keys() != {"matchLabels"}
            or not selects(selector, labels) or selects(selector, WORKER_LABELS)):
        raise ValueError("expected a unique backend workload selector")
    podspec = spec["template"]["spec"]
    if len(podspec["containers"]) != 2:
        raise ValueError("expected the serving container and diagnostic sidecar")
    main, sidecar = podspec["containers"]
    declared_diagnostic = {"name": PORT_NAME, "protocol": "TCP", "containerPort": PORT}
    if (podspec.get("hostNetwork") or podspec.get("initContainers") or podspec.get("ephemeralContainers")
            or declared_ports(main) != BUSINESS_PORTS[role] | {("TCP", PORT)}
            or declared_diagnostic not in main["ports"] or sidecar.get("name") != RENEWER
            or sidecar.get("ports")):
        raise ValueError("backend business listeners or diagnostic port differ from the reviewed contract")

    backend_labels = [labels]
    matched = 0
    for pod in pods:
        meta = pod["metadata"]
        actual = meta.get("labels", {})
        if meta.get("namespace") != namespace or not selects(selector, actual):
            continue
        owners = [ref for ref in meta.get("ownerReferences", []) if ref.get("controller") is True]
        conditions = pod.get("status", {}).get("conditions", [])
        if (len(owners) != 1 or any(owners[0].get(key) != value for key, value in
                                  (("kind", "DaemonSet"), ("name", name), ("uid", workload_uid)))
                or meta.get("deletionTimestamp") or pod["spec"].get("hostNetwork")
                or not any(c.get("type") == "Ready" and c.get("status") == "True" for c in conditions)):
            raise ValueError("backend selector matched an unverified Pod")
        matched += 1
        backend_labels.append(actual)
    if matched != 1:
        raise ValueError("expected the single currently serving backend Pod")
    for policy in policies:
        if policy["metadata"].get("namespace") != namespace:
            continue
        existing = policy["spec"]
        if "Ingress" in (existing.get("policyTypes") or ["Ingress"]):
            if any(selects(existing["podSelector"], selected) for selected in backend_labels):
                raise ValueError("an existing additive ingress policy selects this backend")

    return {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
            "metadata": {"namespace": namespace, "name": policy_name},
            "spec": {"podSelector": {"matchLabels": dict(workload_labels)}, "policyTypes": ["Ingress"], "ingress": [
                # Source reachability for the explicitly reviewed business ports
                # is unchanged; a probe can still use its existing Service.
                {"ports": [{"protocol": protocol, "port": port} for protocol, port in sorted(BUSINESS_PORTS[role])]},
                {"from": [{"podSelector": {"matchLabels": dict(WORKER_LABELS)}}],
                 "ports": [{"protocol": "TCP", "port": PORT}]},
            ]}}
