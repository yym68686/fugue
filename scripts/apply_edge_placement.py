"""One-shot Edge placement changes. Never writes to Kubernetes or selects traffic."""
import ipaddress
import json
import os
from pathlib import Path
import re
import sys
import time

from scripts import edge_fleet as fleet, platform_acme_dns_wire as wire
from scripts.check_http3_ingress import kubectl, require
from scripts.publish_node_resource_policy import API, version_number
from scripts.reconcile_edge_fleet import STATE, LABELS, SCHEMA, probe_public, release

INTENT = Path("deploy/environments/production/edge-placement/intent.json")
TARGETS = INTENT.parents[1] / "node-resource-policy/targets.json"
INPUTS = [str(INTENT), str(TARGETS), str(fleet.POLICY), "scripts/apply_edge_placement.py",
          "scripts/reconcile_edge_fleet.py", "scripts/edge_fleet.py", "cmd/fugue-edge-fleet-probe"]
DEDICATED = "fugue.io/dedicated"


def validate(intent):
    require(set(intent) == {"schema", "generation", "dnsZone", "nodes"} and
            intent["schema"] == "fugue.edge-placement/v1" and type(intent["generation"]) is int and
            intent["generation"] > 0 and isinstance(intent["nodes"], list) and intent["nodes"],
            "invalid Edge placement intent")
    require(re.fullmatch(r"[a-z0-9][-a-z0-9.]{0,251}[a-z0-9]", intent["dnsZone"]), "invalid DNS zone")
    for target in intent["nodes"]:
        if "runtime" in target:
            require(re.fullmatch(r"[a-zA-Z0-9][-_.a-zA-Z0-9]{0,252}", target["runtime"]), "invalid runtime")
        require(set(target) - {"runtime"} == {"node", "nodeUID", "machine", "updater", "group", "dns", "app", "builds", "lightweight",
                                "fromLightweight"}
                and all(type(target[k]) is bool for k in ("dns", "app", "builds", "lightweight", "fromLightweight"))
                and all(re.fullmatch(r"[a-zA-Z0-9][-_.a-zA-Z0-9]{0,252}", target[k])
                        for k in ("node", "nodeUID", "machine", "updater", "group")), "invalid placement target")
    for key in ("node", "nodeUID", "machine", "updater"):
        require(len({t[key] for t in intent["nodes"]}) == len(intent["nodes"]), "duplicate " + key)


def assert_current():
    def git(*args):
        return release.command(["git", *args])
    require(os.environ.get("GITHUB_ACTIONS") == "true" and os.environ["GITHUB_REF"] == "refs/heads/main"
            and os.environ["GITHUB_EVENT_NAME"] == "push" and git("rev-parse", "HEAD") == os.environ["GITHUB_SHA"]
            and not git("status", "--porcelain", "--untracked-files=no"), "clean production push required")
    git("fetch", "--no-tags", "origin", "main")
    git("merge-base", "--is-ancestor", "HEAD", "origin/main")
    require(not git("diff", "--name-only", "HEAD", "origin/main", "--", *INPUTS), "placement inputs advanced")


def check_roles(target, policy, prefix, light):
    roles = {"dns": target["dns"], "edge": True, "app_runtime": target["app"] and not light,
             "builds": target["builds"] and not light, "shared_pool": False}
    for name, expected in roles.items():
        require(policy[prefix + name] is expected, "unexpected " + prefix + name + " role")
    dedicated = "none" if roles["app_runtime"] or roles["builds"] else "edge"
    key = "" if prefix == "allow_" else "effective_"
    require(policy[key + "dedicated_mode"] == dedicated and policy[key + "lightweight_edge"] is light,
            "dedicated placement mismatch")
    return dedicated


def check_policy(target, status, light, *, permit_cached=False):
    require(status["node_name"] == target["node"] and status["machine_id"] == target["machine"],
            "machine identity changed")
    if "runtime" in target:
        require(status.get("runtime_id") == target["runtime"], "runtime identity changed")
    require(status["ready"] and status["node_schedulable"] and not status.get("disk_pressure") and
            not status.get("reconcile_error") and type(light) is bool, "node not ready")
    policy = status["policy"]
    check_roles(target, policy, "allow_", light)
    if permit_cached and not status["reconciled"] and status["block_rollout"]:
        check_roles(target, policy, "effective_", target["fromLightweight"])
        return None
    require(status["reconciled"] and not status["block_rollout"], "node not reconciled")
    return check_roles(target, policy, "effective_", light)


def read_placement(api, target, expected):
    # Policy comes from the store, effective roles from each API replica's
    # inventory (90 s fresh). Only wait for the exact pre-write snapshot.
    for delay in (0, 15, 30, 60):
        if delay:
            time.sleep(delay)
        status = api("GET", "/v1/cluster/node-policies/" + target["node"])["node_policy"]
        active = target["fromLightweight"] if expected is None else expected
        mode = check_policy(target, status, active, permit_cached=expected is not None)
        if mode is not None:
            return active, mode
        if not delay:
            print(target["node"], "saved, waiting for effective placement inventory", flush=True)
    raise ValueError("previous placement still reported after write, inspect live node and inventory")


def ready_identity(target, policy):
    node = kubectl("get", "node", target["node"], "-o", "json")
    labels = node["metadata"]["labels"]
    require(fleet.node_key(node) == {k: target[k] for k in ("node", "nodeUID", "group")} and
            labels["fugue.io/machine-id"] == target["machine"], "node incarnation or authority changed")
    reason = fleet.eligibility(node)
    if reason == "held":
        return None
    require(not reason, "node not admitted for placement " + reason)
    cm = kubectl("get", "configmap", STATE, "-n", policy["namespace"], "-o", "json")
    state = json.loads(cm["data"]["state.json"])
    uid = target["nodeUID"]
    row = state["nodes"][uid]
    require(cm["metadata"]["labels"] == LABELS and state["schema"] == SCHEMA and
            state["policyDigest"] == release.digest(fleet.POLICY.read_bytes()) and
            state["generation"] == policy["generation"] and row["reason"] == "verified" and
            row["next"] == "observe" and row["node"] == target["node"] and row["group"] == target["group"] and
            not row.get("guard") and not row.get("frontDrain") and
            state["attempts"].get(uid, {}).get("phase") in (None, "verified"), "Edge not stable")
    address = labels["fugue.io/public-ip"]
    require(ipaddress.ip_address(address).is_global and address in {a["address"] for a in node["status"]["addresses"]},
            "serving address no longer belongs to node")
    return node, address, row["selection"]


def updater_ready(api, target):
    active = [u for u in api("GET", "/v1/node-updaters")["node_updaters"]
              if u.get("cluster_node_name") == target["node"] and u.get("status") == "active"]
    require(len(active) == 1 and active[0]["id"] == target["updater"] and active[0]["machine_id"] == target["machine"] and
            version_number(active[0]["updater_version"]) >= 57,
            "a live updater with registration-only placement support is required")
    age = fleet.front.now() - fleet.front.timestamp(active[0]["last_heartbeat_at"])
    require(-30 <= age.total_seconds() < 900, "updater heartbeat stale")


def tolerates_edge(pod):
    for rule in pod["spec"].get("tolerations", []):
        if rule.get("effect") not in (None, "", "NoSchedule"):
            continue
        if rule.get("operator") == "Exists" and rule.get("key", "") in ("", DEDICATED):
            return True
        if rule.get("operator", "Equal") == "Equal" and rule.get("key") == DEDICATED and rule.get("value") == "edge":
            return True
    return False


def check_storage(name, namespace):
    for item in kubectl("get", "volumeattachments.storage.k8s.io", "-o", "json")["items"]:
        require(item["spec"]["nodeName"] != name, "node still has attached volumes")
    for item in kubectl("get", "lvmvolumes.local.openebs.io", "-A", "-o", "json")["items"]:
        owner = item["spec"].get("ownerNodeID")
        require(owner and owner != name, "node has a local LVM volume or unknown storage owner")
    for item in kubectl("get", "pv", "-o", "json")["items"]:
        spec = item["spec"]
        terms = spec.get("nodeAffinity", {}).get("required", {}).get("nodeSelectorTerms", [])
        if any(name in e.get("values", []) for term in terms for e in term.get("matchExpressions", [])):
            require(spec["storageClassName"] == "local-path" and spec["claimRef"]["namespace"] == namespace and
                    item["status"]["phase"] == "Bound", "tenant or unresolved local storage")


def processes(pods, namespace):
    result = {}
    for pod in pods:
        meta, status = pod["metadata"], pod["status"]
        if status["phase"] in ("Succeeded", "Failed"):
            continue
        require(meta["namespace"] in (namespace, "kube-system"), "tenant workload on node")
        names = {c["name"] for c in pod["spec"]["containers"]}
        # The node-local LVM driver can leave only after the independent PV,
        # attachment and volume inventory has established that it is unused.
        if names == {"csi-node-driver-registrar", "openebs-lvm-plugin"} and any(
                ref["kind"] == "DaemonSet" for ref in meta.get("ownerReferences", [])):
            continue
        require(tolerates_edge(pod), f'{meta["name"]} cannot be scheduled on a dedicated Edge')
        require(not meta.get("deletionTimestamp") and status["phase"] == "Running" and
                {c["name"] for c in status["containerStatuses"] if c["ready"]} == names,
                f'{meta["name"]} is not stable')
        result[meta["uid"]] = sorted((c["name"], c["containerID"], c["imageID"]) for c in status["containerStatuses"])
    require(result, "no running platform workloads")
    return result


def dns_authority(address, zone):
    values = []
    for tcp in (False, True):
        code, answer, _ = wire.query(address, 53, tcp, zone, "SOA")
        require(code == 0 and len(answer) == 1 and answer[0][:2] == (zone, wire.TYPES["SOA"]),
                "missing authoritative SOA answer")
        values.append(answer[0][2][:2])  # publication serial can advance independently
    require(values[0] == values[1], "TCP and UDP authority disagree")
    return values[0]


def observe(api, target, policy, probe, zone, expected=None):
    if expected is not None:
        active, mode = read_placement(api, target, expected)
    live = ready_identity(target, policy)
    if live is None:
        require(expected is None, "node held during placement")
        return None
    node, address, selection = live
    name = target["node"]
    if expected is None:
        active, mode = read_placement(api, target, None)
    taints = node["spec"].get("taints", [])
    require([t for t in taints if t["key"] == DEDICATED] ==
            ([{"key": DEDICATED, "value": "edge", "effect": "NoSchedule"}] if mode == "edge" else []),
            "dedicated taint differs from policy")
    labels = node["metadata"]["labels"]
    require((labels.get("fugue.io/lightweight-edge") == "true") == active and
            (labels.get("fugue.io/role.dns") == "true") == target["dns"], "unexpected placement labels")
    if active:
        require(not any(labels.get("fugue.io/" + key) == "true" for key in ("role.app-runtime", "role.builder", "build")),
                "application or build placement still enabled")
    check_storage(name, policy["namespace"])
    pods = kubectl("get", "pods", "-A", "--field-selector", "spec.nodeName=" + name, "-o", "json")["items"]
    running = processes(pods, policy["namespace"])
    dns = dns_authority(address, zone) if target["dns"] else None
    public = probe_public(policy, {**target, "address": address}, probe)
    require(public["altSvc"] == fleet.ANNOUNCEMENT, "missing HTTP/3 discovery")
    return active, (address, selection, running, dns, public["proof"], public["body"],
                    [t for t in taints if t["key"] != DEDICATED])


def reconcile(api, intent, policy, probe, target):
    name = target["node"]
    before = observe(api, target, policy, probe, intent["dnsZone"])
    if before is None:
        print(name, "held, preserving placement and traffic hold", flush=True)
        return
    active, witnesses = before
    desired = target["lightweight"]
    if active != desired:
        updater_ready(api, target)
        assert_current()
        latest = ready_identity(target, policy)
        require(latest is not None and latest[1:] == witnesses[:2], "consumer selection changed")
        print(name, "verified predecessor, changing only lightweight_edge", flush=True)
        response = api("PATCH", "/v1/cluster/nodes/" + name + "/policy",
                       {"expected_machine_id": target["machine"], "lightweight_edge": desired})
        require(not response.get("reconcile_error") and response["cluster_node"]["policy"]["lightweight_edge"] is desired,
                "placement write not confirmed, inspect current state before recovery")
        _, after = observe(api, target, policy, probe, intent["dnsZone"], desired)
        require(witnesses == after, "placement changed a serving process, authority, proof, tenant taint or consumer")
    print(name, "verified lightweight", desired, "DNS", target["dns"], "processes", len(witnesses[2]),
          "HTTP/2 HTTP/3 Alt-Svc verified", flush=True)


def main(probe):
    assert_current()
    intent = json.loads(INTENT.read_text())
    validate(intent)
    base = os.environ["BASE_SHA"]
    require(re.fullmatch("[0-9a-f]{40}", base) and release.command(["git", "rev-parse", "HEAD^"]) == base,
            "one placement commit required")
    previous = {}
    if release.command(["git", "ls-tree", base, "--", str(INTENT)]):
        old = json.loads(release.command(["git", "show", base + ":" + str(INTENT)]))
        require(old["generation"] + 1 == intent["generation"], "stale generation")
        previous = {t["node"]: t for t in old["nodes"]}
    else:
        require(intent["generation"] == 1, "invalid initial generation")
    policy = json.loads(fleet.POLICY.read_text())
    fleet.validate(policy)
    api = API(json.loads(TARGETS.read_text())["origin"], os.environ.pop("FUGUE_API_KEY"))
    for target in intent["nodes"]:
        if target != previous.get(target["node"]):
            reconcile(api, intent, policy, probe, target)


if __name__ == "__main__":
    main(sys.argv[1])
