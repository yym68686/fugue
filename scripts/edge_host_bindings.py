"""Cluster observations for retiring public Services on one dedicated Edge."""
from datetime import datetime, timezone
import json

from scripts.check_http3_ingress import kubectl
from scripts.edge_fleet import GROUP, NODE, HOST_WITHDRAWAL as MARK, require
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import digest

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


def inventory(services, node, address, namespace, *, required=None):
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
    require(set(items) == (roles if required is None else required), "missing public binding or SSH fallback")
    return items


def fingerprint(items):
    return digest(canonical({k: v["fingerprint"] for k, v in items.items()}))


def witness(snapshot, intent, binding, namespace, query):
    row, alternate = peer_rows(snapshot, intent, binding)
    from scripts.edge_fleet_host import STANDALONE
    detached = intent["action"] in STANDALONE
    for node in ([alternate] if detached else [row, alternate]):
        for front in node.get("sshFronts", []):
            if front["hostNetwork"]:
                observe_legacy(front, namespace)
    if detached:
        # Pod and ready status on the retained Node can be stale. Membership
        # here proves neither a live runtime nor its absence. The signed fence
        # and a new updater boot are verified by the independent job.
        required = {"front", "probe", "http3"}
        services = query("services", "-A")
        if any(s["metadata"].get("annotations", {}).get(MARK, "").startswith(row["machine"] + "/")
               and s["metadata"].get("labels", {}).get("app.kubernetes.io/managed-by") == SSH for s in services):
            required.add("ssh")
        snapshot["bindings"] = inventory(services, row, intent["listen"], namespace, required=required)
        return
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


def change_service(kind, item, node, address, namespace, attached, *, preview):
    # The same compare-and-swap is used for forward and compensating patches.
    metadata = dict(uid=item["uid"], resourceVersion=item["version"],
                    annotations={MARK: None if attached else item["marker"]})
    spec = dict(externalIPs=[address] if attached else None, externalTrafficPolicy="Local" if attached else None)
    args = ["patch", "service", item["name"], "-n", namespace, "--type=merge", "-o", "json",
            "-p", json.dumps(dict(metadata=metadata, spec=spec))]
    if preview:
        args.append("--dry-run=server")
    service = kubectl(*args)
    actual = inventory([service], node, address, namespace, required={kind})[kind]
    require(actual["attached"] == attached and actual["fingerprint"] == item["fingerprint"],
            "public Service drift during handoff")
    return actual


def transfer(query, node, address, namespace, before, *, attach):
    """Move one address only. Never replace a Service or replay an uncertain write."""
    expected = fingerprint(before)

    def observed():
        live = inventory(query("services", "-A"), node, address, namespace)
        require(fingerprint(live) == expected, "address ownership changed during handoff")
        return live

    initial = observed()
    require(initial == before and all(item["attached"] != attach for item in initial.values()),
            "public bindings differ from the archived predecessor")
    order = [kind for kind in ("ssh", "probe", "http3", "front") if kind in initial]
    if attach:
        order.reverse()
    for kind in order:
        change_service(kind, initial[kind], node, address, namespace, attach, preview=True)
    pending = []
    try:
        for kind in order:
            pending.append(kind)
            change_service(kind, initial[kind], node, address, namespace, attach, preview=False)
        after = observed()
        require(all(item["attached"] == attach for item in after.values()), "partial address handoff")
        return after
    except Exception as exc:
        # The API may have committed the last patch despite losing the response.
        # A changed UID, marker or immutable input invalidates rollback authority.
        current = observed()
        for kind in reversed(pending):
            if current[kind]["attached"] == attach:
                change_service(kind, current[kind], node, address, namespace, not attach, preview=False)
        require(all(item["attached"] != attach for item in observed().values()), "address recovery incomplete")
        raise RuntimeError("public binding transfer failed, predecessor restored") from exc


def check_ssh_retirement(row, peer, address, config, actual):
    from scripts import reconcile_managed_ssh_runtime as ssh
    meta = actual["metadata"]
    require(not meta.get("deletionTimestamp") and
            meta["annotations"][ssh.DIGEST] == ssh.digest(config) and
            meta["annotations"][ssh.GENERATION] == str(config["generation"]) and
            json.loads(actual["data"]["declaration.json"]) == config and
            json.loads(actual["data"]["runtime.json"]) == config["runtime"],
            "unselected SSH policy")
    edges = config["runtime"]["required_edges"]
    require(all(e["edge_id"] != row["node"] for e in edges) and
            sum(e["edge_id"] == peer["node"] and e["edge_group_id"] == peer["group"] and
                e["public_address"] == address and not e.get("publication_suspended") for e in edges) == 1,
            "SSH publication still depends on the departing node or has no alternate")


def authorize(receipt, head, row, before, now):
    require(receipt["action"] in ("isolate", "reattach") and receipt["head"] == head and
            receipt["machine"] == row["machine"] and receipt["boot"] == row["bootID"] and
            receipt["bindings"] == fingerprint(before) and
            not row["roles"]["dns"], "public binding authority differs")
    observed = receipt["observed"]
    require(-5 <= now-observed < 120 and 0 < receipt["selection_gone"] <= receipt["dns_expires"] <= observed and
            0 < receipt["discovery"]["expires"] <= observed, "stale public binding evidence")
    facts = receipt["inspection"]["result"]
    if receipt["action"] == "isolate":
        require(not receipt["stopped"]["announcement"] and
                receipt["stopped"]["body"] == receipt["coverage"]["peer"]["body"], "changed drained service")
    else:
        status = facts["observed"]
        require(status["live"]["current"]["engine"] == "off" and
                status["state"] in ("unassigned", "restored") and not status["live"].get("vacant") and
                not status["live"]["invocation"] and not status["live"]["started"] and
                all(not value["attached"] for value in before.values()), "host has not returned ownership")
    require(facts["runtime"]["workloads"] == row["workloads"] and facts["runtime"]["mounts"] == row["mounts"] and
            facts["activity"]["ssh"] == facts["flows"]["ssh"] == 0 and facts["activity"]["quic"] == 0,
            "machine or protected connections changed")


def main():
    """Run under the Fleet writer lock without loading signing credentials."""
    from deploy.native.attempt import require_attempt
    require_attempt(push=True)
    import os
    from pathlib import Path
    import sys
    import time
    from scripts import edge_fleet_host as hosts
    from scripts.edge_host_enrollment import invoke, member, PAIRING, read
    from scripts.reconcile_edge_fleet import list_items, utc, write

    head = os.environ["FUGUE_FLEET_COMMIT"]
    require(os.environ["FUGUE_FLEET_EVENT"] == "push" and os.environ["FUGUE_FLEET_REF"] == "refs/heads/main" and
            os.environ["FUGUE_FLEET_ATTEMPT"] == "1" and invoke("git", "rev-parse", "HEAD").decode().strip() == head and
            not invoke("git", "status", "--porcelain", "--untracked-files=no"), "fresh main push required")
    intent = hosts.transition(read(hosts.HOSTS))
    receipt = read(sys.argv[1])
    require(intent["action"] == receipt["action"] and intent["action"] in ("isolate", "reattach"),
            "unrequested address transfer")
    policy = read(hosts.POLICY)
    binding = read(PAIRING)
    ns = policy["namespace"]
    nodes = list_items("nodes", "-l", "fugue.io/role.edge=true")
    fresh = hosts.snapshot(nodes, ns, list_items, utc(), head)
    member(intent, fresh, head)
    witness(fresh, intent, binding, ns, list_items)
    row, peer = peer_rows(fresh, intent, binding)
    if "ssh" in fresh["bindings"]:
        config = read(hosts.HOSTS.parent.parent/"managed-ssh"/"runtime.json")
        current = kubectl("get", "configmap", config["runtimeConfigMap"], "-n", config["controllerNamespace"],
                          "-o", "json")
        check_ssh_retirement(row, peer, receipt["coverage"]["address"], config, current)
        for f in row["sshFronts"]:
            if f["hostNetwork"]:
                require(f["loaded"]["active_conns"] == 0, "live legacy SSH connections")
    remote = invoke("git", "ls-remote", "origin", "refs/heads/main").decode().split()
    require(remote == [head, "refs/heads/main"], "superseded address operation")
    before = fresh["bindings"]
    authorize(receipt, head, row, before, int(time.time()))
    after = transfer(list_items, row, intent["listen"], ns, before, attach=intent["action"] == "reattach")
    write(Path(sys.argv[2]), dict(head=head, machine=row["machine"], boot=row["bootID"], at=int(time.time()),
                                 before=before, after=after, fingerprint=fingerprint(after)))
    print("Detached the exact public bindings", sorted(after), fingerprint(after))


if __name__ == "__main__":
    main()
