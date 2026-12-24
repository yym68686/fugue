"""Prove the Front and HTTP/3 paths against the same effective Worker policies."""
import json
import os
from pathlib import Path
import sys

from scripts import replace_idle_worker_slot as idle
from scripts.check_http3_ingress import allows_front, kubectl, one, require, service_endpoint
from scripts.passive_asn_backend_policy import selects
from scripts import run_node_worker_handoff as handoff
from scripts import reconcile_front_probe_transport as transport

COMPONENT = "app.kubernetes.io/component"
NODE = "fugue.io/edge-node"
GROUP = "fugue.io/edge-group-id"
SLOT = "fugue.io/edge-slot"
IDENTITY = ("app.kubernetes.io/name", "app.kubernetes.io/instance", COMPONENT, NODE, GROUP)
PORTS = {slot: idle.slot_ports(slot) for slot in ("a", "b")}


def worker_policies(policies, worker):
    for policy in policies:
        spec = policy["spec"]
        if "Ingress" in spec.get("policyTypes", ["Ingress"]) and selects(spec["podSelector"], worker):
            yield spec


def effective_policies(existing, proposed, namespace):
    def indexed(items):
        current = {}
        for item in items:
            meta = item["metadata"]
            if meta["namespace"] == namespace and not meta.get("deletionTimestamp"):
                require(meta["name"] not in current, "duplicate network policy")
                current[meta["name"]] = item
        return current

    current = indexed(existing)
    changes = indexed(proposed)
    require(len(changes) == len(proposed), "foreign or terminating policy declaration")
    return current, current | changes


def verify_access(existing, proposed, worker, front, ports, *, namespace=None):
    """Check the effect of replacing same-name policies before adding other rules."""
    if namespace is None:
        namespace = one({p["metadata"]["namespace"] for p in proposed}, "policy namespace")
    current, effective = effective_policies(existing, proposed, namespace)
    require(any(worker_policies(current.values(), worker)), "HTTP/3 cannot introduce the first Worker ingress policy")
    rules = [rule for spec in worker_policies(effective.values(), worker) for rule in spec.get("ingress", [])]
    require(allows_front({"ingress": rules}, front, ports),
            "proposed Worker policies do not preserve both TCP Front ports")
    return effective, rules


def worker_target(member, slot, listener):
    meta, spec = member["metadata"], member["spec"]
    labels = meta["labels"]
    require(not meta.get("deletionTimestamp") and slot in PORTS and labels[SLOT] == slot
            and labels[GROUP] == listener[GROUP] and labels[NODE] == spec["nodeName"] == listener[NODE]
            and labels[COMPONENT].startswith("edge-worker-"), "invalid HTTP/3 Worker identity")
    caddy = one((c for c in spec["containers"] if c["name"] == "caddy"), "Caddy listener")
    ports = [p["hostPort"] for p in caddy["ports"] if p.get("protocol", "TCP") == "TCP"
             and p.get("hostPort") == p["containerPort"]]
    require(idle.owns_fixed_ports(spec, slot) and sorted(ports) == list(PORTS[slot]), "unexpected fixed Worker port binding")
    return {key: labels[key] for key in (*IDENTITY, SLOT)}


def egress_rule(member, slot, listener, address=None):
    target = worker_target(member, slot, listener)
    peers = [{"podSelector": {"matchLabels": target}}]
    if address:
        peers.append({"ipBlock": {"cidr": address + "/32"}})
    return {"to": peers, "ports": [{"protocol": "TCP", "port": PORTS[slot][1]}]}


def grants(rules, direction, peer, port):
    """A host address alone cannot prove the Pod path after hostPort translation."""
    for rule in rules:
        if not any(p.get("protocol", "TCP") == "TCP" and p.get("port") == port and "endPort" not in p
                   for p in rule.get("ports", [])):
            continue
        for source in rule.get(direction, []):
            labels = source.get("podSelector", {}).get("matchLabels", {})
            if (source == {"podSelector": {"matchLabels": labels}}
                    and labels.get(COMPONENT) and labels.get(NODE)
                    and all(peer.get(key) == value for key, value in labels.items())):
                return True
    return False


def path_issue(existing, proposed, member, slot, front, listener):
    namespace = member["metadata"]["namespace"]
    target = worker_target(member, slot, listener)
    require(listener[COMPONENT].startswith("edge-client-http3-") and front[NODE] == target[NODE]
            and front[GROUP] == target[GROUP], "foreign Front or listener")
    policies, inbound = verify_access(existing, proposed, member["metadata"]["labels"], front, PORTS[slot],
                                      namespace=namespace)
    port = PORTS[slot][1]
    if not grants(inbound, "from", listener, port):
        return "worker_ingress_missing"
    outbound = [rule for p in policies.values() if "Egress" in p["spec"].get("policyTypes", [])
                and selects(p["spec"]["podSelector"], listener) for rule in p["spec"].get("egress", [])]
    if not grants(outbound, "to", target, port):
        return "listener_egress_missing"
    return ""


def require_paths(existing, proposed, workers, front, listener):
    for slot, member in workers.items():
        issue = path_issue(existing, proposed, member, slot, front, listener)
        require(not issue, f"{issue} for Worker {slot} TCP {PORTS[slot][1]}")


def inventory(namespace):
    policies = kubectl("get", "networkpolicies", "-n", namespace, "-o", "json")
    require(not policies["metadata"].get("continue"), "incomplete ingress policy inventory")
    return policies["items"]


def check_handoff(namespace, front, pods, workers, address):
    """An existing public UDP consumer must follow either fixed slot before a claim."""
    pods = [p for p in pods if p["status"]["phase"] not in ("Succeeded", "Failed")]
    services = kubectl("get", "services", "-n", namespace, "-o", "json")
    require(not services["metadata"].get("continue"), "incomplete Service inventory")
    udp = [service for service in services["items"] if address in service["spec"].get("externalIPs", [])
           and any(p.get("protocol") == "UDP" and p["port"] == 443 for p in service["spec"]["ports"])]
    if not udp:
        require(not any(c["name"] == "http3" for pod in pods for c in pod["spec"]["containers"]),
                "HTTP/3 listener has no public UDP Service on the serving address")
        return
    svc = one(udp, "UDP Service")
    selector = svc["spec"]["selector"]
    require(selector and svc["metadata"]["namespace"] == namespace, "invalid UDP Service selector")
    listener = one((p for p in pods if all(p["metadata"]["labels"].get(k) == v for k, v in selector.items())),
                   "selected HTTP/3 listener")
    require(not svc["metadata"].get("deletionTimestamp") and not listener["metadata"].get("deletionTimestamp")
            and svc["spec"].get("externalTrafficPolicy") == "Local" and not svc["spec"].get("publishNotReadyAddresses")
            and listener["metadata"]["namespace"] == namespace and listener["spec"]["nodeName"] == front["spec"]["nodeName"]
            and all(p["metadata"]["namespace"] == namespace for p in workers.values()),
            "HTTP/3 identity changed before handoff")
    require_paths(inventory(namespace), [], workers, front["metadata"]["labels"], listener["metadata"]["labels"])
    refs = kubectl("get", "endpointslices", "-n", namespace, "-o", "json")
    require(not refs["metadata"].get("continue"), "incomplete UDP endpoint inventory")
    service_endpoint(svc, refs["items"], listener["metadata"]["uid"])
    http3 = one(listener["spec"]["containers"], "HTTP/3 container")
    require(http3["name"] == "http3" and handoff.process(listener, "http3")["ready"],
            "HTTP/3 listener is not ready")
    tcp = one((c for c in front["spec"]["containers"] if c["name"] == "edge-front"), "serving Front")
    binding = one((e["value"] for e in tcp["env"] if e["name"] == "FUGUE_EDGE_FRONT_WORKER_TRANSPORT"), "Front binding")
    transport = json.loads(binding)
    require(transport.get("schema") == "fugue.worker-transport-fixed/v2"
            and transport.get("group") == front["metadata"]["labels"][GROUP]
            and transport.get("node") == front["spec"]["nodeName"], "unexpected HTTP/3 rotation binding")
    require(one((e["value"] for e in http3["env"] if e["name"] == "FUGUE_HTTP3_WORKER_TRANSPORT"),
                "listener binding") == binding, "listener does not follow this Front")


def before_handoff(cfg, commit):
    """Preflight only submissions. The Guardian remains authoritative for existing operations."""
    from scripts import reconcile_edge_fleet as fleet

    candidate = cfg["candidate"]
    cluster = handoff.ActiveCluster(cfg)
    if cfg.get("evidenceProtocol"):
        guardian = cluster.deployment_actor(cfg["guardian"], "release-guardian")
        status = json.loads(cluster.exec_guardian(guardian, "node-worker-status", b"", cfg["group"],
                                                  commit, transport.digest(cfg)))
        if status["phase"] in ("claimed", "archived"):
            return
        require(status["phase"] in ("not_found", "reserved"), "unknown Guardian phase")
    policy = fleet.validate(json.loads(fleet.POLICY.read_text()))
    fleet.require_handoff_window(policy, cfg)
    if "daemonSet" not in candidate:
        return
    svc = cluster.read_service(dict(cfg["front"], node=cfg["node"]))
    selected, _ = cluster.service_front(svc, cfg["node"])
    local = cluster.pods(node=cfg["node"])
    slots = [candidate["slot"]]
    if not cfg.get("overlapPredecessor"):
        slots.append(cfg["expected"]["active_slot"])
    members = {slot: cluster.worker_at(local, PORTS[slot][1]) for slot in slots}
    check_handoff(cfg["namespace"], selected, local, members, cfg["front"]["address"])


def main(directory, namespace):
    root = Path(directory)
    pins = json.loads((root / "ingress.json").read_text())
    resources = json.loads((root / "resources.json").read_text())["items"]
    proposed = [r for r in resources if r["kind"] == "NetworkPolicy"]
    require(proposed and all(p["metadata"]["namespace"] == namespace for p in proposed),
            "expected HTTP/3 policies in the workload namespace")
    ds = one((r for r in resources if r["kind"] == "DaemonSet"), "HTTP/3 DaemonSet")
    node = ds["spec"]["template"]["spec"]["nodeSelector"]["kubernetes.io/hostname"]
    result = kubectl("get", "pods", "-n", namespace, "--field-selector", "spec.nodeName=" + node, "-o", "json")
    require(not result.get("metadata", {}).get("continue"), "incomplete Pod inventory")
    pods = result["items"]
    active = {p["metadata"]["uid"]: p for p in pods if not p["metadata"].get("deletionTimestamp")}
    require(pins["frontUID"] in active and pins["workerUID"] in active, "pinned Front or Worker changed")
    front, worker = active[pins["frontUID"]], active[pins["workerUID"]]
    policies = inventory(namespace)
    members = {slot: active[pin["uid"]] for slot, pin in pins.get("fixedWorkers", {}).items()}
    slot = worker["metadata"]["labels"][SLOT]
    require(not members or members.get(slot) == worker, "pinned active Worker changed")
    members[slot] = worker
    require_paths(policies, proposed, members, front["metadata"]["labels"], ds["spec"]["template"]["metadata"]["labels"])


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] == "--before-handoff":
        before_handoff(handoff.validate_declaration(Path(sys.argv[2])), os.environ["FUGUE_FLEET_COMMIT"])
    else:
        main(*sys.argv[1:])
