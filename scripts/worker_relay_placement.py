"""Update one promoted relay in place without re-enrollment or new grants."""

import argparse
import copy
import json
from pathlib import Path
import re
import subprocess
import sys
import time

from scripts import reconcile_prometheus_scrape_policy as scrape

KUBE = ["kubectl", "--request-timeout=12s", "-n", "fugue-system"]
PROXY = "/api/v1/namespaces/fugue-system/services/http:fugue-fugue-observability-prometheus:http/proxy"
TOLERATIONS = "/spec/template/spec/tolerations"
IMAGE = "/spec/template/spec/containers/0/image"
DEDICATED = dict(key="fugue.io/dedicated", operator="Equal", value="edge", effect="NoSchedule")


def check_direct(declaration, policy):
    relay = declaration["values"]["relay"]
    node, uid = relay["node"], relay["kubeletNodeUID"]
    if (declaration["state"] != "serving" or not uid or
            scrape.kubelet_direct_nodes(policy)[0].get(node) != uid or
            scrape.cadvisor_direct_nodes(policy).get(node) != uid):
        raise ValueError("both telemetry jobs must already serve this exact worker incarnation")
    scrape.verify_cadvisor_direct_cutover(PROXY, KUBE, {node: uid}, loaded=True)
    scrape.verify_kubelet_direct_cutover(PROXY, KUBE, {node: uid}, {}, loaded=True)


def previous_image(config, previous):
    """A serving image change must be the only change to an enrolled pair."""
    before = copy.deepcopy(previous)
    image = before["values"]["relay"]["image"]
    if before["state"] not in ("serving", "compare"):
        raise ValueError("expected an enrolled predecessor")
    before.pop("comparisonAttempt", None)
    before["state"] = "serving"
    before["relayRevision"] = config["relayRevision"]
    before["values"]["relay"]["image"] = config["values"]["relay"]["image"]
    if before != config or image == config["values"]["relay"]["image"]:
        raise ValueError("change the relay pin separately from all other settings")
    return image


def candidate(config, live, predecessor=None):
    release = config["release"]
    meta, spec, status = live["metadata"], live["spec"], live["status"]
    pod = spec["template"]["spec"]
    selector = {"kubernetes.io/hostname": config["values"]["relay"]["node"]}
    initial = []
    if "edge" in config:
        tenant = config["edge"]["tenant"]
        selector["fugue.io/tenant-id"] = tenant
        initial.append(dict(key="fugue.io/tenant", operator="Equal", value=tenant, effect="NoSchedule"))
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
    if (pod["nodeSelector"] != selector or
            pod["serviceAccountName"] != name + "-kubelet" or pod["automountServiceAccountToken"] is not False or
            len(pod["containers"]) != 1 or pod["containers"][0]["name"] != "relay" or
            "--kubelet-only" not in pod["containers"][0]["args"]):
        raise ValueError("relay identity or placement drifted")
    tolerations = pod.get("tolerations", [])
    placed = initial + [DEDICATED] if initial else []
    container = pod["containers"][0]
    if container["image"] != relay["image"]:
        if container["image"] != predecessor or tolerations != placed:
            raise ValueError("relay predecessor or placement drifted")
        updated = copy.deepcopy(spec)
        updated["template"]["spec"]["containers"][0]["image"] = relay["image"]
        return updated
    if tolerations == placed:
        return None
    if not initial or tolerations != initial or predecessor:
        raise ValueError("refusing to replace unrelated tolerations")
    updated = copy.deepcopy(spec)
    updated["template"]["spec"]["tolerations"].append(DEDICATED)
    return updated


def patch(live, desired, dry=False):
    meta = live["metadata"]
    ops = [dict(op="test", path="/metadata/" + field, value=meta[field]) for field in ("uid", "resourceVersion")]
    pod = desired["template"]["spec"]
    image = pod["containers"][0]["image"]
    if image != live["spec"]["template"]["spec"]["containers"][0]["image"]:
        ops.append(dict(op="replace", path=IMAGE, value=image))
    else:
        ops.append(dict(op="replace", path=TOLERATIONS, value=pod["tolerations"]))
    flags = ["--dry-run=server"] if dry else []
    result = json.loads(scrape.run(KUBE + ["patch", "deployment", meta["name"], "--type=json",
                                          "--field-manager=worker-relay-placement", "-p", json.dumps(ops), "-o", "json"] + flags))
    if result["spec"] != desired or result["metadata"]["uid"] != meta["uid"]:
        raise RuntimeError("unexpected mutation of relay specification")
    return result


def wait_for_scrape_gap(node):
    # A host-network relay has one listener. Leave at least 18s of the
    # existing 60s intervals for Recreate, including remote-write delay.
    jobs = (scrape.KUBELET_DIRECT_JOB, scrape.CADVISOR_DIRECT_JOB)
    up = f'up{{job=~"{"|".join(jobs)}",node="{node}",transport="direct_mtls"}}'
    query = f'(time()-timestamp({up})) and ({up}==1)'
    deadline = time.monotonic() + 75
    while True:
        samples = scrape.query_prometheus(PROXY, query)
        if len(samples) != 2 or {s["metric"]["job"] for s in samples} != set(jobs):
            raise RuntimeError("expected both healthy direct scrapes")
        ages = [float(s["value"][1]) for s in samples]
        if min(ages) >= 0 and max(ages) <= 42:
            return
        if time.monotonic() >= deadline or min(ages) < 0 or max(ages) > 80:
            raise RuntimeError("no safe interval for relay replacement")
        time.sleep(max(3, 64 - max(ages)))


def reconcile(path, check, previous=None):
    config = json.loads(path.read_text())
    if not re.fullmatch(r"fugue-worker-metrics-[a-z0-9]{1,10}", config["release"]):
        raise ValueError("invalid worker observation release")
    policy = json.loads((path.parent / "scrape-policy.json").read_text())
    predecessor = previous_image(config, previous) if previous is not None else None
    check_direct(config, policy)
    name = config["release"] + "-direct-observation-relay"

    def read():
        return json.loads(scrape.run(KUBE + ["get", "deployment", name, "--show-managed-fields", "-o", "json"]))

    live = read()
    desired = candidate(config, live, predecessor)
    if check or not desired:
        print(f"{name} verified, change needed = {bool(desired)}")
        return
    patch(live, desired, dry=True)
    if predecessor:
        wait_for_scrape_gap(config["values"]["relay"]["node"])
    applied = patch(live, desired)
    try:
        if predecessor:
            subprocess.run(["kubectl", "-n", "fugue-system", "rollout", "status", "deployment/" + name, "--timeout=35s"],
                           check=True, timeout=45)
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
    print(f"{name} serving the declared image and placement with unchanged identity")


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("config", type=Path)
    parser.add_argument("--check", action="store_true")
    parser.add_argument("--upgrade", action="store_true", help="read the previous main declaration on stdin")
    args = parser.parse_args()
    reconcile(args.config, args.check, json.load(sys.stdin) if args.upgrade else None)
