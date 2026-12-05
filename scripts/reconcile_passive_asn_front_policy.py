"""Tighten an existing Front diagnostic policy without rolling the Front."""

import argparse
from copy import deepcopy
import json
from pathlib import Path
import re
import subprocess

from scripts import passive_asn_backend_policy as network
from scripts import prestage_passive_asn_front_accounts as accounts


PATH = "deploy/environments/production/passive-asn-front-accounts/policy.json"
INPUTS = (
    PATH, ".github/workflows/ci.yml", "scripts/reconcile_passive_asn_front_policy.py",
    "scripts/test_reconcile_passive_asn_front_policy.py", "scripts/passive_asn_backend_policy.py",
    "scripts/prestage_passive_asn_front_accounts.py",
    "scripts/prepare_observation_worker_diagnostic_wiring.py", "scripts/prepare_passive_asn_server_diagnostics.py",
    "deploy/environments/production/front-executor-replacement",
)


def validate(config):
    uid_keys = ("clusterUID", "namespaceUID", "workloadUID", "policyUID", "serviceUID")
    names = ("namespace", "workload", "service")
    if (not isinstance(config, dict)
            or config.keys() != {"schema", "node", "image", *uid_keys, *names}
            or config["schema"] != "fugue.passive-asn-front-policy/v1"
            or not all(accounts.valid(accounts.UID, config[key]) for key in uid_keys)
            or not all(accounts.valid(accounts.NAME, config[key]) for key in (*names, "node"))
            or not accounts.valid(accounts.IMAGE, config["image"])):
        raise ValueError("invalid Front diagnostic policy declaration")
    return config


def policy_change(live, expected, pods, namespace, node):
    """Permit only adding the DaemonSet's node constraint to the same rules."""
    old_selector = live["podSelector"]
    new_selector = expected["podSelector"]
    labels = new_selector["matchLabels"]
    node_key = "fugue.io/edge-node"
    if labels.get(node_key) != node:
        raise ValueError("diagnostic policy does not bind the declared node")
    predecessor = deepcopy(expected)
    del predecessor["podSelector"]["matchLabels"][node_key]
    if live not in (predecessor, expected):
        raise ValueError("live policy differs beyond the exact node pin")
    for pod in pods:
        meta = pod["metadata"]
        labels = meta.get("labels", {})
        if meta["namespace"] == namespace and network.selects(old_selector, labels) != network.selects(new_selector, labels):
            raise ValueError("tightening would change the set of live Pods selected by the policy")
    return new_selector if live != expected else None


def snapshot(config, run):
    ns = config["namespace"]

    def get(kind, name):
        return run("get", kind, name, "-n", ns, "-o", "json")

    def listing(kind, *extra):
        data = run("get", kind, "-n", ns, *extra, "-o", "json")
        if data["metadata"].get("continue"):
            raise ValueError("incomplete Front policy inventory")
        return data["items"]

    for name, key in (("kube-system", "clusterUID"), (ns, "namespaceUID")):
        accounts.meta(run("get", "namespace", name, "-o", "json"), config[key])
    ds = get("daemonset", config["workload"])
    ds_meta = accounts.meta(ds, config["workloadUID"])
    spec, status = ds["spec"]["template"]["spec"], ds["status"]
    if (spec["containers"][0]["image"] != config["image"]
            or spec["nodeSelector"].get("kubernetes.io/hostname") != config["node"]
            or status["observedGeneration"] != ds_meta["generation"]
            or any(status.get(key) != 1 for key in ("desiredNumberScheduled", "numberReady", "updatedNumberScheduled"))):
        raise ValueError("declared Front is not the exact settled DaemonSet")
    service = get("service", config["service"])
    service_meta = accounts.meta(service, config["serviceUID"])
    if service["spec"]["selector"] != ds["spec"]["selector"]["matchLabels"]:
        raise ValueError("serving Service no longer selects the declared Front")
    slices = listing("endpointslices", "-l", "kubernetes.io/service-name=" + config["service"])
    if (len(slices) != 1 or slices[0]["metadata"].get("deletionTimestamp")
            or not accounts.owned(slices[0], "Service", config["service"], config["serviceUID"])):
        raise ValueError("serving EndpointSlice is not unique and owned")
    endpoints = slices[0]["endpoints"]
    if len(endpoints) != 1 or endpoints[0]["conditions"] != {"ready": True, "serving": True, "terminating": False}:
        raise ValueError("Front is not the sole ready serving endpoint")
    endpoint = endpoints[0]
    ref = endpoint["targetRef"]
    # Include every Pod the previous policy could select, not only the Pod
    # matching the node pin being added.
    predecessors = {key: value for key, value in ds["spec"]["selector"]["matchLabels"].items()
                    if key != "fugue.io/edge-node"}
    if not predecessors.get("app.kubernetes.io/component") or any(
            not re.fullmatch(r"[a-zA-Z0-9./_-]+", key) or not re.fullmatch(r"[a-zA-Z0-9._-]+", value)
            for key, value in predecessors.items()):
        raise ValueError("invalid Front inventory selector")
    pods = listing("pods", "-l", ",".join(f"{key}={value}" for key, value in sorted(predecessors.items())))
    matched = [pod for pod in pods if pod["metadata"]["uid"] == ref["uid"]]
    if len(matched) != 1 or (ref["kind"], ref["namespace"]) != ("Pod", ns):
        raise ValueError("serving endpoint Pod identity is missing")
    [pod] = matched
    pod_meta = accounts.meta(pod, ref["uid"])
    running = pod["status"]["containerStatuses"]
    expected_images = {c["name"]: c["image"] for c in spec["containers"]}
    if (pod_meta["name"] != ref["name"] or pod["spec"]["nodeName"] != config["node"]
            or not accounts.owned(pod, "DaemonSet", config["workload"], config["workloadUID"])
            or endpoint["addresses"] != [pod["status"]["podIP"]]
            or not network.selects(ds["spec"]["selector"], pod_meta["labels"])
            or len(running) != 2 or {c["name"] for c in running} != expected_images.keys()
            or any(not c["ready"] or not c["containerID"] or c.get("state", {}).get("running") is None
                   or c["imageID"].removeprefix("docker-pullable://") != expected_images[c["name"]] for c in running)):
        raise ValueError("serving endpoint does not match the running Front")
    policy_name = config["workload"] + "-asn-observation"
    policies = listing("networkpolicies")
    owned, other = ([p for p in policies if (p["metadata"]["name"] == policy_name) == target]
                    for target in (True, False))
    if len(owned) != 1:
        raise ValueError("expected one existing diagnostic policy")
    [policy] = owned
    accounts.meta(policy, config["policyUID"])
    expected = network.plan(ds, other, pods, role="front")["spec"]
    change = policy_change(policy["spec"], expected, pods, ns, config["node"])
    serving = {"workloadGeneration": ds_meta["generation"], "serviceVersion": service_meta["resourceVersion"],
               "endpointSliceUID": slices[0]["metadata"]["uid"], "podUID": pod_meta["uid"],
               "processes": sorted((c["name"], c["containerID"], c["restartCount"]) for c in running)}
    return policy, change, serving


def reconcile(config, run, fence):
    policy, change, serving = snapshot(config, run)
    if change is None:
        return {"changed": False, "serving": serving}
    metadata = policy["metadata"]
    patch = [
        {"op": "test", "path": "/metadata/uid", "value": config["policyUID"]},
        {"op": "test", "path": "/metadata/resourceVersion", "value": metadata["resourceVersion"]},
        {"op": "test", "path": "/spec", "value": policy["spec"]},
        {"op": "replace", "path": "/spec/podSelector", "value": change},
    ]
    args = ("patch", "networkpolicy", metadata["name"], "-n", config["namespace"], "--type=json",
            "-p", json.dumps(patch), "-o", "json")
    expected = {**policy["spec"], "podSelector": change}
    dry = run(*args, "--dry-run=server")
    if dry["spec"] != expected:
        raise ValueError("network policy dry run changed fields beyond the selector")
    fresh, fresh_change, fresh_serving = snapshot(config, run)
    if fresh != policy or fresh_change != change or fresh_serving != serving:
        raise ValueError("Front or NetworkPolicy changed before patch")
    fence()
    result = run(*args)
    if accounts.meta(result, config["policyUID"])["resourceVersion"] == metadata["resourceVersion"] or result["spec"] != expected:
        raise ValueError("NetworkPolicy patch did not settle to the expected spec")
    applied, remaining, now_serving = snapshot(config, run)
    if applied["spec"] != expected or remaining is not None or now_serving != serving:
        raise ValueError("could not verify unchanged serving identity and updated NetworkPolicy")
    return {"changed": True, "serving": serving, "policyUID": config["policyUID"]}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("mode", choices=("validate", "observe", "apply"))
    parser.add_argument("--revision")
    args = parser.parse_args()
    try:
        config = validate(json.loads(Path(PATH).read_text()))
        if args.mode == "observe":
            _, change, serving = snapshot(config, accounts.kube)
            print(json.dumps({"changeNeeded": change is not None, "serving": serving}, sort_keys=True))
        if args.mode == "apply":
            def fence():
                subprocess.run(["git", "fetch", "origin", "main"], check=True, timeout=20)
                if subprocess.check_output(["git", "rev-parse", "HEAD"], text=True, timeout=5).strip() != args.revision:
                    raise ValueError("workflow revision changed")
                subprocess.run(["git", "diff", "--quiet", "HEAD", "origin/main", "--", *INPUTS], check=True, timeout=5)
            fence()
            print(json.dumps(reconcile(config, accounts.kube, fence), sort_keys=True))
    except (subprocess.SubprocessError, OSError):
        parser.exit(1, "diagnostic Front policy command or transport failed\n")
    except (ValueError, KeyError, TypeError) as exc:
        parser.exit(1, f"diagnostic Front policy stopped: {exc}\n")


if __name__ == "__main__":
    main()
