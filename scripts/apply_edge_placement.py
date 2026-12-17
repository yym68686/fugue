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
from scripts import edge_fleet_release as release
from scripts.edge_fleet_release import STATE, LABELS, SCHEMA, probe_public

from scripts.edge_placement import INTENT, DIGEST, digest, plan, validate

TARGETS = INTENT.parents[1] / "node-resource-policy/targets.json"
INPUTS = [str(INTENT), str(TARGETS), str(fleet.POLICY), "scripts/apply_edge_placement.py",
          "scripts/edge_fleet*.py", "scripts/edge_placement.py", "scripts/publish_node_resource_policy.py",
          "scripts/platform_acme_dns_wire.py", ".github/workflows/ci.yml", "cmd/fugue-edge-fleet-probe",
          "scripts/reconcile_front_probe_transport.py", "scripts/observe_front_candidate.py"]
DEDICATED = "fugue.io/dedicated"
LVM_DRIVER = "local.csi.openebs.io"
DRIVER_CONTAINERS = {"csi-node-driver-registrar", "openebs-lvm-plugin"}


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


def read_placement(api, target, expected, *, operation=None, revision=None):
    # Policy comes from the store, effective roles from each API replica's
    # inventory (90 s fresh). Only wait for the exact pre-write snapshot.
    for delay in (0, 15, 30, 60):
        if delay:
            time.sleep(delay)
        status = api("GET", "/v1/cluster/node-policies/" + target["node"])["node_policy"]
        policy = status["policy"]
        if operation:
            require(policy.get("placement_operation") == operation, "operation changed during verification")
        if revision:
            require(policy.get("policy_revision") == revision, "policy changed during verification")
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
    if reason in ("held", "offline"):
        raise Unavailable(reason)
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


class Unavailable(Exception):
    pass


def observe(api, target, policy, probe, zone, expected, revision, operation, row):
    active, mode = read_placement(api, target, expected, operation=operation, revision=revision)
    row.update(lastConfirmed="effective_policy", firstUnmet="live_placement", next="check_node_identity_and_taints")
    node, address, selection = ready_identity(target, policy)
    name = target["node"]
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
    row.update(lastConfirmed="live_placement", firstUnmet="storage_and_processes", next="inspect_storage_and_processes")
    check_storage(name, policy["namespace"])
    pods = inventory("pods", "-A", "--field-selector", "spec.nodeName=" + name)
    running = processes(pods, policy["namespace"])
    row.update(lastConfirmed="storage_and_processes", firstUnmet="dns_authority", next="verify_dns_tcp_udp")
    dns = dns_authority(address, zone) if target["dns"] else None
    row.update(dns="verified" if dns else "not_applicable", firstUnmet="public_routes", next="verify_http2_http3_alt_svc")
    if dns:
        row["lastConfirmed"] = "dns_authority"
    public = probe_public(policy, {**target, "address": address}, probe)
    require(public["altSvc"] == fleet.ANNOUNCEMENT, "missing HTTP/3 discovery")
    row.update(routes="verified", lastConfirmed="public_routes", firstUnmet="continuity", next="compare_predecessor")
    return (address, selection, digest([address, selection, running, dns, public["proof"], public["body"],
                                        [t for t in taints if t["key"] != DEDICATED]]))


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


def driver_request(api, target, policy, witnesses, revision):
    name, ns = target["node"], policy["namespace"]
    read_placement(api, target, None, revision=revision)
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


def retire_driver(api, target, policy, witnesses, row, checkpoint):
    name, ns = target["node"], policy["namespace"]
    require(os.environ["GITHUB_RUN_ATTEMPT"] == "1", "no automatic eviction retry")
    revision = row["policyRevision"]
    row.update(baseline=witnesses[2], firstUnmet="driver_preflight", next="check_storage_owner")
    request = driver_request(api, target, policy, witnesses, revision)
    retirement.submit(request, preview=True)
    assert_current()
    require(driver_request(api, target, policy, witnesses, revision) == request, "driver changed after preflight")
    print(name, "retiring unused driver", target["retireIdleDriver"], flush=True)
    row.update(status="unknown", write="unknown", firstUnmet="eviction_receipt", next="inspect_driver", attemptedAt=now())
    checkpoint()
    retirement.submit(request, preview=False)
    row.update(status="evicting", write="evicted", lastConfirmed="eviction_accepted", savedAt=now(),
               firstUnmet="driver_deregistration", next="inspect_driver")
    checkpoint()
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


def now():
    return fleet.front.now().isoformat()


def reconcile(api, intent, policy, probe, target, row, operation, prior, checkpoint):
    """Only an untouched, pinned predecessor can write. A matching operation is observation-only."""
    name, desired = target["node"], target["lightweight"]
    row.update(status="checking", firstUnmet="identity", next="check_admission")
    ready_identity(target, policy)
    updater_ready(api, target)
    row.update(lastConfirmed="identity", firstUnmet="policy_revision", next="review_current_policy")
    status = api("GET", "/v1/cluster/node-policies/" + name)["node_policy"]
    require(status["machine_id"] == target["machine"] and status["node_name"] == name, "machine changed")
    stored = status["policy"]
    revision = stored.get("policy_revision", "")
    require(DIGEST.fullmatch(revision), "missing policy revision")
    row.update(policyRevision=revision)
    if intent["mode"] in ("verify", "retire"):
        row.update(firstUnmet="inventory", next="check_effective_policy")
        before = observe(api, target, policy, probe, intent["dnsZone"], None, revision, None, row)
        if intent["mode"] == "retire":
            retire_driver(api, target, policy, before, row, checkpoint)
            row.update(firstUnmet="inventory", next="check_effective_policy", dns="unknown", routes="unknown")
            after = observe(api, target, policy, probe, intent["dnsZone"], None, revision, None, row)
            require(before == after, "Edge processes, selection or public evidence changed during retirement")
            row.update(witness=after[2], lastConfirmed="continuity")
        else:
            row.update(witness=before[2], lastConfirmed="public_routes")
    else:
        saved = stored.get("placement_operation") == operation
        if saved:
            # Never invent the continuity baseline from a post-write sample.
            require(intent["mode"] == "resume", "already saved, use an explicit recovery with the original baseline")
            row.update(status="saved", write="observed", lastConfirmed="policy_saved",
                       firstUnmet="predecessor_evidence", next="recover_baseline")
            require(prior and DIGEST.fullmatch(prior.get("baseline", "")) and revision != target["expectedRevision"]
                    and prior.get("savedRevision", revision) == revision,
                    "cannot prove placement continuity without the original baseline")
            row["baseline"] = prior["baseline"]
        else:
            row.update(status="conflict", next="review_new_intent")
            require(revision == target["expectedRevision"], "changed policy revision")
            require(os.environ["GITHUB_RUN_ATTEMPT"] == "1", "workflow retries can only observe")
            if intent["mode"] == "resume":
                row.update(status="unknown", firstUnmet="write_receipt", next="inspect_original_write")
                require(prior and prior["untouched"] is True and "baseline" not in prior,
                        "only a proven unstarted target can resume writing")
            row.update(status="checking", firstUnmet="predecessor", next="check_before_write")
            address, selection, baseline = observe(api, target, policy, probe, intent["dnsZone"], None, revision, None, row)
            row.update(baseline=baseline, lastConfirmed="predecessor", firstUnmet="current_inputs", next="check_predecessor")
            assert_current()
            require(ready_identity(target, policy)[1:] == (address, selection), "consumer selection changed")
            row.update(status="unknown", write="unknown", firstUnmet="write_receipt", next="inspect_original_write",
                       dns="unknown", routes="unknown",
                       attemptedAt=now())
            checkpoint()
            response = api("PATCH", "/v1/cluster/nodes/" + name + "/policy",
                           {"expected_machine_id": target["machine"], "lightweight_edge": desired,
                            "expected_policy_revision": revision, "placement_operation": operation})
            result = response["cluster_node"]["policy"]
            revision = result["policy_revision"]
            require(result.get("placement_operation") == operation and result["lightweight_edge"] is desired
                    and DIGEST.fullmatch(revision) and revision != target["expectedRevision"], "unconfirmed placement write")
            row.update(status="saved", write="confirmed", policyRevision=revision, lastConfirmed="policy_saved",
                       firstUnmet="reconciliation", next="inspect_reconciliation", savedAt=now())
            checkpoint()
            require(not response.get("reconcile_error"), "placement saved but reconciliation failed")
        row.update(firstUnmet="inventory", next="observe_saved_revision", dns="unknown", routes="unknown")
        _, _, sample = observe(api, target, policy, probe, intent["dnsZone"], desired, revision, operation, row)
        row["witness"] = sample
        require(row["baseline"] == sample, "serving process, authority, route or tenant taint changed")
        row["lastConfirmed"] = "continuity"
    row.update(status="verified", firstUnmet="", next="none")


def record(file, result):
    staging = file.with_suffix(".tmp")
    staging.write_text(fleet.front.canonical(result) + "\n")
    staging.replace(file)


def execute(api, intent, policy, probe, result, file, prior):
    def checkpoint():
        row["observedAt"] = now()
        record(file, result)

    for row in result["nodes"]:
        target = row["target"]
        try:
            reconcile(api, intent, policy, probe, target, row, result["operation"], prior.get(target["nodeUID"]), checkpoint)
        except Unavailable as exc:
            row.update(status=exc.args[0], firstUnmet="admission", next="wait_for_admission")
            if row["write"] != "none":
                raise
        finally:
            checkpoint()
            print(target["node"], row["status"], row["lastConfirmed"], row["firstUnmet"], row["next"], flush=True)


def manifest(intent, previous):
    declaration = plan(intent, previous)
    rows = [{"target": target, "status": "not_started", "write": "none", "lastConfirmed": "declared",
             "firstUnmet": "preflight", "next": "wait_for_predecessor", "observedAt": now()}
            for target in declaration.pop("targets")]
    return {**declaration, "schema": "fugue.edge-placement-result/v1", "commit": os.environ["GITHUB_SHA"],
            "run": os.environ["GITHUB_RUN_ID"], "attempt": int(os.environ["GITHUB_RUN_ATTEMPT"]), "nodes": rows}


def main(phase, file, probe=None):
    assert_current()
    intent = json.loads(INTENT.read_text())
    base = os.environ["BASE_SHA"]
    require(re.fullmatch("[0-9a-f]{40}", base) and release.command(["git", "rev-parse", "HEAD^"]) == base,
            "one placement commit required")
    previous = json.loads(release.command(["git", "show", base + ":" + str(INTENT)]))
    result = manifest(intent, previous)
    require(result["intentDigest"] == os.environ["PLACEMENT_DIGEST"], "hosted placement selection changed")
    if phase == "plan":
        record(file, result)
        return
    prepared = json.loads(file.read_text())
    require(phase == "execute" and all(prepared[k] == value for k, value in result.items() if k != "nodes")
            and [r["target"] for r in prepared["nodes"]] == intent["nodes"], "placement manifest changed")
    prior = {}
    if intent["mode"] == "resume":
        source = file.parent / "placement-source" / "fugue-production-operations.json"
        operations = json.loads(source.read_text())
        require(operations["headSha"] == result["commit"] and operations["baseSha"] == base and
                operations["placement"] == plan(intent, previous), "foreign recovery selection")
        prior = operations["placementRecovery"]
        require(set(prior) == {t["nodeUID"] for t in intent["nodes"]}, "missing recovery evidence")
    policy = json.loads(fleet.POLICY.read_text())
    fleet.validate(policy)
    api = API(json.loads(TARGETS.read_text())["origin"], os.environ.pop("FUGUE_API_KEY"))
    execute(api, intent, policy, probe, result, file, prior)


if __name__ == "__main__":
    main(sys.argv[1], Path(sys.argv[2]), *sys.argv[3:])
