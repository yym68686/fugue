"""Move only an enrolled, promoted relay's placement. No grants or image writes."""

import argparse
import copy
import json
from pathlib import Path
import re
import subprocess
import time

from scripts import reconcile_prometheus_scrape_policy as scrape

KUBE = ["kubectl", "--request-timeout=12s", "-n", "fugue-system"]
PROXY = "/api/v1/namespaces/fugue-system/services/http:fugue-fugue-observability-prometheus:http/proxy"
TOLERATIONS = "/spec/template/spec/tolerations"
DEDICATED = dict(key="fugue.io/dedicated", operator="Equal", value="edge", effect="NoSchedule")


def check_direct(declaration, policy):
    relay = declaration["values"]["relay"]
    node, uid = relay["node"], relay["kubeletNodeUID"]
    if (declaration["state"] != "serving" or not declaration.get("edge") or not uid or
            scrape.kubelet_direct_nodes(policy)[0].get(node) != uid or
            scrape.cadvisor_direct_nodes(policy).get(node) != uid):
        raise ValueError("both telemetry jobs must already serve this exact Edge incarnation")
    scrape.verify_cadvisor_direct_cutover(PROXY, KUBE, {node: uid}, loaded=True)
    scrape.verify_kubelet_direct_cutover(PROXY, KUBE, {node: uid}, {}, loaded=True)


def candidate(config, live):
    release = config["release"]
    meta, spec, status = live["metadata"], live["spec"], live["status"]
    pod = spec["template"]["spec"]
    tenant = config["edge"]["tenant"]
    relay = config["values"]["relay"]
    name = f"{release}-direct-observation"
    owned = any(x["manager"] == release + "-enrollment" and x["operation"] == "Apply"
                for x in meta["managedFields"])
    if (not owned or meta.get("deletionTimestamp") or meta["name"] != name + "-relay" or
            meta["annotations"]["fugue.pro/worker-observation-release"] != release or
            spec["strategy"]["type"] != "Recreate" or spec["replicas"] != 1 or
            status["observedGeneration"] != meta["generation"] or
            any(status.get(k) != 1 for k in ("readyReplicas", "updatedReplicas", "availableReplicas"))):
        raise ValueError("expected one healthy enrolled relay")
    if (pod["nodeSelector"] != {"kubernetes.io/hostname": relay["node"], "fugue.io/tenant-id": tenant} or
            pod["serviceAccountName"] != name + "-kubelet" or pod["automountServiceAccountToken"] is not False or
            len(pod["containers"]) != 1 or pod["containers"][0]["name"] != "relay" or
            pod["containers"][0]["image"] != relay["image"] or "--kubelet-only" not in pod["containers"][0]["args"]):
        raise ValueError("relay identity, placement or pinned image drifted")
    initial = [dict(key="fugue.io/tenant", operator="Equal", value=tenant, effect="NoSchedule")]
    if pod["tolerations"] == initial + [DEDICATED]:
        return None
    if pod["tolerations"] != initial:
        raise ValueError("refusing to replace unrelated tolerations")
    updated = copy.deepcopy(spec)
    updated["template"]["spec"]["tolerations"].append(DEDICATED)
    return updated


def patch(live, desired, dry=False):
    meta = live["metadata"]
    ops = [dict(op="test", path="/metadata/" + field, value=meta[field]) for field in ("uid", "resourceVersion")]
    ops.append(dict(op="replace", path=TOLERATIONS, value=desired["template"]["spec"]["tolerations"]))
    flags = ["--dry-run=server"] if dry else []
    result = json.loads(scrape.run(KUBE + ["patch", "deployment", meta["name"], "--type=json",
                                          "--field-manager=worker-relay-placement", "-p", json.dumps(ops), "-o", "json"] + flags))
    if result["spec"] != desired or result["metadata"]["uid"] != meta["uid"]:
        raise RuntimeError("unexpected mutation of relay specification")
    return result


def reconcile(path, check):
    config = json.loads(path.read_text())
    if not re.fullmatch(r"fugue-worker-metrics-[a-z0-9]{1,10}", config["release"]):
        raise ValueError("invalid worker observation release")
    policy = json.loads((path.parent / "scrape-policy.json").read_text())
    check_direct(config, policy)
    name = config["release"] + "-direct-observation-relay"

    def read():
        return json.loads(scrape.run(KUBE + ["get", "deployment", name, "--show-managed-fields", "-o", "json"]))

    live = read()
    desired = candidate(config, live)
    if check or not desired:
        print(f"{name} verified, placement change needed = {bool(desired)}")
        return
    patch(live, desired, dry=True)
    applied = patch(live, desired)
    try:
        subprocess.run(["bash", "scripts/verify_worker_direct_observation.sh", str(path), "--verify",
                        str(int(time.time()))], check=True, timeout=300)
        check_direct(config, policy)
        latest = read()
        if latest["metadata"]["uid"] != live["metadata"]["uid"] or latest["spec"] != desired or candidate(config, latest):
            raise RuntimeError("serving relay changed during verification")
    except Exception:
        current = read()
        if (current["metadata"]["uid"] == live["metadata"]["uid"] and current["spec"] == desired and
                current["metadata"]["generation"] == applied["metadata"]["generation"]):
            patch(current, live["spec"])
            subprocess.run(KUBE + ["rollout", "status", "deployment/" + name, "--timeout=90s"], check=True)
            check_direct(config, policy)
        raise
    print(f"{name} serving with dedicated Edge placement and unchanged identity")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("config", type=Path)
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()
    reconcile(args.config, args.check)
