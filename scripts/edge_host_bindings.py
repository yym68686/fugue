"""Cluster observations for retiring public Services on one dedicated Edge."""
from datetime import datetime, timezone

from scripts.check_http3_ingress import kubectl
from scripts.edge_fleet import GROUP, NODE, require
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import digest

MARK = "fugue.io/withdrawn-edge-binding"
FRONT = "fugue-front-serving-transport"
PROBE = "fugue-front-probe-transport"
SSH = "fugue-managed-ssh-transport"


def peer_rows(snapshot, intent, binding):
    pair = binding["pair"]
    require(binding["action"] == "bind-peer" and digest(canonical(pair)) == intent["gateway"],
            "stale private gateway")
    result = []
    for side in ("sender", "receiver"):
        matches = [row for row in snapshot["nodes"] if row["node"] == pair[side]]
        require(len(matches) == 1, "ambiguous Edge inventory")
        row = matches[0]
        target = binding["members"][side]
        require(row["group"] == pair["group"] and row["machine"] == target["machine"]
                and row["nodeUID"] == target["nodeUID"] and row["roles"]["edge"], "different Edge pair")
        if side == "receiver":
            require(row["state"] not in ("held", "unknown") and
                    digest(row["bootID"].encode()) == target["bootHash"], "unverified alternate")
        result.append(row)
    require(result[0]["machine"] == intent["machine"] and result[0]["machine"] != result[1]["machine"],
            "invalid dedicated target")
    return result


def observe_legacy(front, namespace):
    path = f'/api/v1/namespaces/{namespace}/pods/{front["pod"]}:{front["healthPort"]}/proxy/readyz'
    state = kubectl("get", "--raw", path)
    actual = kubectl("get", "pod", front["pod"], "-n", namespace, "-o", "json")["metadata"]
    now = datetime.now(timezone.utc)
    loaded = datetime.fromisoformat(state["last_ok_at"].replace("Z", "+00:00"))
    require(actual["uid"] == front["uid"] and not actual.get("deletionTimestamp") and
            state["status"] == "ok" and state["bundle_version"] and not state.get("draining") and
            not state.get("last_error") and -5 <= (now-loaded).total_seconds() < 120,
            "unverified host-network SSH receiver")
    front["loaded"] = {k: state[k] for k in ("bundle_version", "listeners", "active_conns", "last_ok_at")}


def binding_kind(service, node):
    m, spec = service["metadata"], service["spec"]
    selectors = spec["selector"]
    manager = m.get("labels", {}).get("app.kubernetes.io/managed-by")
    ports = [(p["protocol"], p["port"]) for p in spec["ports"]]
    require(ports and not m.get("ownerReferences") and not m.get("finalizers") and
            not m.get("deletionTimestamp") and spec["type"] == "ClusterIP" and
            spec["ipFamilies"] == ["IPv4"] and not spec.get("publishNotReadyAddresses"),
            "unsupported public Service ownership")
    if manager == SSH:
        require(set(selectors) == {"fugue.pro/ssh-front-slot"} and all(p == "TCP" for p, _ in ports),
                "ambiguous managed SSH selection")
        return "ssh"
    require(selectors.get(NODE) == node["node"], "Service does not target the dedicated node")
    if manager == FRONT and sorted(ports) == [("TCP", 80), ("TCP", 443)]:
        return "front"
    if manager == PROBE and len(ports) == 1 and ports[0][0] == "TCP":
        return "probe"
    require(selectors.get(GROUP) == node["group"] and ports == [("UDP", 443)],
            "unclassified public Service")
    return "http3"


def inventory(services, node, address, namespace):
    """Restore only a binding which still has the exact predecessor UID, annotations and selector."""
    items = {}
    for service in services:
        meta, spec = service["metadata"], service["spec"]
        annotations = dict(meta.get("annotations", {}))
        mark = annotations.pop(MARK, None)
        attached = address in spec.get("externalIPs", [])
        if not attached and (not mark or not mark.startswith(node["machine"] + "/")):
            continue
        require(meta["namespace"] == namespace and meta["uid"] and meta["resourceVersion"],
                "foreign public Service")
        kind = binding_kind(service, node)
        require(kind not in items, "duplicate external transport")
        if attached:
            require(not mark and spec["externalIPs"] == [address] and spec["externalTrafficPolicy"] == "Local",
                    "shared or readmitted public Service")
        else:
            require(not spec.get("externalIPs") and not spec.get("externalTrafficPolicy"),
                    "changed retired public Service")
        expected = {**spec, "externalIPs": [address], "externalTrafficPolicy": "Local"}
        identity = dict(name=meta["name"], uid=meta["uid"], namespace=namespace, labels=meta.get("labels", {}),
                        annotations=annotations, spec=expected)
        fingerprint = digest(canonical(identity))
        owner = node["machine"] + "/" + fingerprint
        require(attached or mark == owner, "retired Service no longer matches its saved binding")
        items[kind] = dict(name=meta["name"], uid=meta["uid"], version=meta["resourceVersion"],
                           fingerprint=fingerprint, marker=owner, selector=spec["selector"], attached=attached)
    roles = {"front", "probe", "http3"}
    if "ssh_handoff" in node.get("dependencies", []):
        roles.add("ssh")
    require(set(items) == roles, "missing public binding or SSH fallback")
    return items


def fingerprint(items):
    return digest(canonical({k: v["fingerprint"] for k, v in items.items()}))


def witness(snapshot, intent, binding, namespace, query):
    row, alternate = peer_rows(snapshot, intent, binding)
    for node in (row, alternate):
        for front in node.get("sshFronts", []):
            if front["hostNetwork"]:
                observe_legacy(front, namespace)
    selected = inventory(query("services", "-A"), row, intent["listen"], namespace)
    pods = query("pods", "-n", namespace, "--field-selector", "spec.nodeName=" + row["node"])
    targets = {f["uid"] for f in row.get("sshFronts", []) if not f["hostNetwork"]}
    for kind, item in selected.items():
        selector = item["selector"]
        matches = [p for p in pods if selector.items() <= p["metadata"].get("labels", {}).items()]
        require(len(matches) == 1 and not matches[0]["metadata"].get("deletionTimestamp"),
                "ambiguous public pod")
        pod = matches[0]
        component = {"front": "edge-front", "probe": "edge-front", "http3": "http3", "ssh": "ssh-front"}[kind]
        require(component in {c["name"] for c in pod["spec"]["containers"]} and
                (kind != "ssh" or pod["metadata"]["uid"] in targets), "unconfirmed public backend")
    snapshot["bindings"] = selected
