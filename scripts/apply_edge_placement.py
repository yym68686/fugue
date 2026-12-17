"""One-shot Edge placement and retirement of a pinned, unused local driver."""
import ipaddress
import json
import os
from pathlib import Path
import re
import sys
import time

from scripts import edge_fleet as fleet, edge_fleet_retirement as retirement, platform_acme_dns_wire as wire
from scripts.check_http3_ingress import kubectl, require
from scripts.publish_node_resource_policy import API, version_number
from scripts.reconcile_edge_fleet import STATE, LABELS, SCHEMA, probe_public, release

INTENT = Path("deploy/environments/production/edge-placement/intent.json")
TARGETS = INTENT.parents[1] / "node-resource-policy/targets.json"
INPUTS = [str(INTENT), str(TARGETS), str(fleet.POLICY), "scripts/apply_edge_placement.py",
          "scripts/reconcile_edge_fleet.py", "scripts/edge_fleet.py", "cmd/fugue-edge-fleet-probe",
          "scripts/edge_fleet_retirement.py", "scripts/reconcile_front_probe_transport.py",
          "scripts/observe_front_candidate.py", "scripts/edge_fleet_release.py", ".github/workflows/ci.yml"]
DEDICATED = "fugue.io/dedicated"
LVM_DRIVER = "local.csi.openebs.io"
DRIVER_CONTAINERS = {"csi-node-driver-registrar", "openebs-lvm-plugin"}


def validate(intent):
    require(set(intent) == {"schema", "generation", "dnsZone", "nodes"} and
            intent["schema"] == "fugue.edge-placement/v1" and type(intent["generation"]) is int and
            intent["generation"] > 0 and isinstance(intent["nodes"], list) and intent["nodes"],
            "invalid Edge placement intent")
    require(re.fullmatch(r"[a-z0-9][-a-z0-9.]{0,251}[a-z0-9]", intent["dnsZone"]), "invalid DNS zone")
    for target in intent["nodes"]:
        if "runtime" in target:
            require(re.fullmatch(r"[a-zA-Z0-9][-_.a-zA-Z0-9]{0,252}", target["runtime"]), "invalid runtime")
        if "retireIdleDriver" in target:
            require(target["fromLightweight"] is True and target["lightweight"] is True and
                    re.fullmatch(r"sha256:[0-9a-f]{64}", target["retireIdleDriver"]),
                    "driver retirement requires a pinned, already lightweight Edge")
        require(set(target) - {"runtime", "retireIdleDriver"} == {"node", "nodeUID", "machine", "updater", "group", "dns", "app", "builds", "lightweight",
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


def inventory(resource, *args):
    result = kubectl("get", resource, *args, "-o", "json")
    require(not result.get("metadata", {}).get("continue"), "incomplete " + resource + " inventory")
    return result["items"]


def check_storage(name, namespace):
    for item in inventory("volumeattachments.storage.k8s.io"):
        require(item["spec"]["nodeName"] != name, "node still has attached volumes")
    for item in inventory("lvmvolumes.local.openebs.io", "-A"):
        owner = item["spec"].get("ownerNodeID")
        require(owner and owner != name, "node has a local LVM volume or unknown storage owner")
    for item in inventory("pv"):
        spec = item["spec"]
        terms = spec.get("nodeAffinity", {}).get("required", {}).get("nodeSelectorTerms", [])
        if spec.get("csi", {}).get("driver") == LVM_DRIVER:
            require(terms and all(any(e["key"] in ("openebs.io/nodename", "kubernetes.io/hostname") and
                                      e["operator"] == "In" and e.get("values") and name not in e["values"]
                                      for e in term.get("matchExpressions", [])) for term in terms),
                    "local CSI volume lacks an exclusive placement on other nodes")
        if any(name in e.get("values", []) for term in terms for e in term.get("matchExpressions", [])):
            require(spec["storageClassName"] == "local-path" and spec["claimRef"]["namespace"] == namespace and
                    item["status"]["phase"] == "Bound", "tenant or unresolved local storage")


def local_driver(pod, namespace):
    return (pod["metadata"]["namespace"] == namespace and
            {c["name"] for c in pod["spec"]["containers"]} == DRIVER_CONTAINERS and
            any(ref["kind"] == "DaemonSet" and ref.get("controller")
                for ref in pod["metadata"].get("ownerReferences", [])))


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
        if local_driver(pod, namespace):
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
    pods = inventory("pods", "-A", "--field-selector", "spec.nodeName=" + name)
    running = processes(pods, policy["namespace"])
    dns = dns_authority(address, zone) if target["dns"] else None
    public = probe_public(policy, {**target, "address": address}, probe)
    require(public["altSvc"] == fleet.ANNOUNCEMENT, "missing HTTP/3 discovery")
    return active, (address, selection, running, dns, public["proof"], public["body"],
                    [t for t in taints if t["key"] != DEDICATED])


def driver_pin(ds, pod):
    meta = ds["metadata"]
    containers = sorted((c["name"], c["imageID"], c["containerID"]) for c in pod["status"]["containerStatuses"])
    return retirement.transport.digest([meta["uid"], meta["generation"], pod["metadata"]["uid"], containers])


def driver_state(target, namespace):
    name = target["node"]
    pods = inventory("pods", "-n", namespace, "--field-selector", "spec.nodeName=" + name)
    drivers = [p for p in pods if local_driver(p, namespace)]
    require(len(drivers) <= 1, "ambiguous local driver")
    csi = kubectl("get", "csinode", name, "-o", "json")
    lvm = kubectl("get", "lvmnodes.local.openebs.io", name, "-n", namespace, "-o", "json")
    owner = {"kind": "Node", "name": name, "uid": target["nodeUID"]}
    for item in (csi, lvm):
        meta = item["metadata"]
        require(meta["name"] == name and not meta.get("deletionTimestamp") and
                any(owner.items() <= ref.items() for ref in meta.get("ownerReferences", [])),
                "storage node identity changed")
    require(lvm["volumeGroups"] == [], "node still owns a volume group")
    registrations = [d["nodeID"] for d in csi["spec"].get("drivers") or [] if d["name"] == LVM_DRIVER]
    require(registrations in ([], [name]), "foreign CSI registration")
    return (drivers[0] if drivers else None), bool(registrations)


def driver_request(api, target, policy, witnesses):
    name, ns = target["node"], policy["namespace"]
    read_placement(api, target, None)
    live = ready_identity(target, policy)
    require(live and live[1:] == witnesses[:2], "Edge selection changed during driver retirement")
    node = live[0]
    require(node["metadata"]["labels"].get("fugue.io/lightweight-edge") == "true" and
            {"key": DEDICATED, "value": "edge", "effect": "NoSchedule"} in node["spec"]["taints"],
            "Edge no longer excludes the storage driver")
    check_storage(name, ns)
    for claim in inventory("pvc", "-A"):
        meta = claim["metadata"]
        if meta.get("annotations", {}).get("volume.kubernetes.io/selected-node") == name:
            require(claim["status"]["phase"] == "Bound" and meta["namespace"] == ns and
                    claim["spec"]["storageClassName"] == "local-path", "pending or non-platform claim on Edge")
    pod, registered = driver_state(target, ns)
    require(pod and registered and pod["spec"]["nodeName"] == name and not tolerates_edge(pod),
            "expected a registered driver excluded from new placements")
    ref, = pod["metadata"]["ownerReferences"]
    ds = kubectl("get", "daemonset", ref["name"], "-n", ns, "-o", "json")
    meta, status = ds["metadata"], ds["status"]
    require(meta["uid"] == ref["uid"] and meta["name"] == ref["name"] and meta["namespace"] == ns and
            not meta.get("deletionTimestamp") and
            status["observedGeneration"] == meta["generation"] and status["numberMisscheduled"] > 0 and
            status["numberAvailable"] == status["desiredNumberScheduled"] and
            not tolerates_edge(ds["spec"]["template"]), "driver controller changed or still eligible")
    containers = pod["status"]["containerStatuses"]
    require(pod["status"]["phase"] == "Running" and {c["name"] for c in containers} == DRIVER_CONTAINERS and
            not pod["spec"].get("ephemeralContainers") and not pod["spec"].get("initContainers") and
            len(pod["spec"]["containers"]) == 2 and
            all(not c.get("volumeDevices") for c in pod["spec"]["containers"]) and
            all(c["ready"] and c["imageID"] and c["containerID"] for c in containers) and
            driver_pin(ds, pod) == target["retireIdleDriver"], "unverified driver predecessor")
    return retirement.eviction(pod)


def retire_driver(api, intent, policy, probe, target, witnesses):
    name, ns = target["node"], policy["namespace"]
    updater_ready(api, target)
    request = driver_request(api, target, policy, witnesses)
    retirement.submit(request, preview=True)
    assert_current()
    require(driver_request(api, target, policy, witnesses) == request, "driver changed after preflight")
    print(name, "retiring unused driver", target["retireIdleDriver"], flush=True)
    retirement.submit(request, preview=False)
    for delay in (2, 5, 10, 20, 30, 45):
        time.sleep(delay)
        pod, registered = driver_state(target, ns)
        if not pod and not registered:
            break
        if pod:
            require(pod["metadata"]["uid"] == request["deleteOptions"]["preconditions"]["uid"],
                    "driver was replaced during retirement")
    else:
        raise ValueError("driver or CSI registration still present after eviction")
    require(observe(api, target, policy, probe, intent["dnsZone"]) == (True, witnesses),
            "Edge processes, selection or public evidence changed during retirement")
    print(name, "driver removed, CSI unregistered, serving processes verified", flush=True)


def reconcile(api, intent, policy, probe, target):
    name = target["node"]
    before = observe(api, target, policy, probe, intent["dnsZone"])
    if before is None:
        print(name, "held, preserving placement and traffic hold", flush=True)
        return
    active, witnesses = before
    desired = target["lightweight"]
    if "retireIdleDriver" in target:
        require(active and desired, "cannot combine driver retirement and a role change")
        retire_driver(api, intent, policy, probe, target, witnesses)
        return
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
