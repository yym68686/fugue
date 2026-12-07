"""Discover exact DNS standby predecessors without authorizing any rollout."""

import argparse
import json
import re
import subprocess
from pathlib import Path

from scripts import check_unselected_dns_roll as guard

REVISION = re.compile(r"[0-9a-f]{40}")


def load(config):
    if (not isinstance(config, dict)
            or set(config) != {"schema", "namespace", "namespaceUID", "clusterUID", "workloads"}
            or config["schema"] != "fugue.unselected-dns-observation/v1"
            or not guard.valid(guard.NAME, config["namespace"])
            or not all(guard.valid(guard.UID, config[key]) for key in ("namespaceUID", "clusterUID"))
            or not isinstance(config["workloads"], list) or not 1 <= len(config["workloads"]) <= 4
            or not all(guard.valid(guard.NAME, name) for name in config["workloads"])
            or len(set(config["workloads"])) != len(config["workloads"])):
        raise ValueError("invalid DNS standby observation declaration")
    return config


def candidate(config, workload, pods, services, slices):
    md = workload["metadata"]
    selector = workload["spec"]["selector"].get("matchLabels")
    if not selector:
        raise ValueError("DNS DaemonSet lacks a label selector")
    selected = [p for p in pods if all(p["metadata"]["labels"].get(k) == v for k, v in selector.items())]
    if len(selected) != 1:
        raise ValueError("DNS DaemonSet lacks one matching Pod")
    pod = selected[0]
    containers = workload["spec"]["template"]["spec"]["containers"]
    images = {c["name"]: c["image"] for c in containers}
    if set(images) not in ({"dns"}, {"dns", "diagnostic-renewer"}) or len(images) != len(containers):
        raise ValueError("unexpected DNS standby containers")
    decl = {"schema": "fugue.unselected-dns-roll/v1",
            **{k: config[k] for k in ("namespace", "namespaceUID", "clusterUID", "workload")},
            "workloadUID": md["uid"], "generation": md["generation"], "image": images["dns"],
            "podUID": pod["metadata"]["uid"]}
    if "diagnostic-renewer" in images:
        decl["diagnosticRenewerImage"] = images["diagnostic-renewer"]
    guard.load(decl)
    proof = guard.verify(decl, workload, pods, services, slices,
                         diagnostic_renewer_image=decl.get("diagnosticRenewerImage"))
    template = workload["spec"]["template"]["metadata"].get("annotations", {})
    running = pod["metadata"].get("annotations", {})
    revision_keys = ("fugue.pro/oci-revision", "fugue.pro/production-config-sha")
    revisions = tuple(template.get(key) for key in revision_keys)
    if (not all(guard.valid(REVISION, value) for value in revisions)
            or revisions != tuple(running.get(key) for key in revision_keys)
            or md.get("annotations", {}).get(revision_keys[1]) != revisions[1]):
        raise ValueError("DNS standby lacks consistent artifact and config revisions")
    # These are observed predecessors, not admitted targets. The eventual
    # component release must independently verify its own pinned declaration.
    return {"unselected": True, "ociRevision": revisions[0], "configRevision": revisions[1],
            "predecessor": decl, "process": proof}


def observe(config, *, read=guard.kubectl):
    ns = config["namespace"]

    def identities():
        for name, uid in (("kube-system", config["clusterUID"]), (ns, config["namespaceUID"])):
            guard.meta(read("get", "namespace", name, "-o", "json"), uid)

    def snapshot():
        workloads = read("get", "daemonsets", "-n", ns, "-o", "json")["items"]
        pods = read("get", "pods", "-n", ns, "-o", "json")["items"]
        services = read("get", "services", "-n", ns, "-o", "json")["items"]
        slices = read("get", "endpointslices", "-A", "-o", "json")["items"]
        results = {}
        for name in config["workloads"]:
            matches = [w for w in workloads if w["metadata"]["name"] == name]
            if not matches:
                results[name] = {"unselected": False, "reason": "DNS DaemonSet not found"}
                continue
            if len(matches) != 1:
                raise ValueError("ambiguous DNS DaemonSet inventory")
            try:
                results[name] = candidate({**config, "workload": name}, matches[0], pods, services, slices)
            except ValueError as exc:
                results[name] = {"unselected": False, "reason": str(exc)}
        return results

    identities()
    before = snapshot()
    if snapshot() != before:
        raise ValueError("DNS standby evidence changed during observation")
    identities()
    return {"schema": "fugue.unselected-dns-observation-result/v1", "authorizesRollout": False,
            "clusterUID": config["clusterUID"], "namespaceUID": config["namespaceUID"], "workloads": before}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    args = parser.parse_args()
    try:
        print(json.dumps(observe(load(json.loads(args.declaration.read_text()))), sort_keys=True))
    except (ValueError, TypeError, KeyError, OSError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"DNS standby observation refused: {exc}\n")


if __name__ == "__main__":
    main()
