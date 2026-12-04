"""Refuse to roll a DNS standby receiving Service or host-port traffic."""

import argparse
import ipaddress
import json
from pathlib import Path
import re
import subprocess

NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
UID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
IMAGE = re.compile(r"[a-z0-9][a-z0-9./_-]+@sha256:[a-f0-9]{64}")


def valid(expr, value):
    return isinstance(value, str) and expr.fullmatch(value) is not None


def meta(obj, expected_uid):
    m = obj["metadata"]
    if m["uid"] != expected_uid or m.get("deletionTimestamp"):
        raise ValueError("live object incarnation changed")
    return m


def owned(pod, config):
    refs = [r for r in pod["metadata"].get("ownerReferences", []) if r.get("controller") is True]
    return len(refs) == 1 and all(refs[0].get(k) == v for k, v in (
        ("apiVersion", "apps/v1"), ("kind", "DaemonSet"), ("name", config["workload"]), ("uid", config["workloadUID"])))


def load(raw):
    keys = {"schema", "namespace", "namespaceUID", "clusterUID", "workload", "workloadUID",
            "generation", "image", "podUID"}
    if (not isinstance(raw, dict) or raw.keys() != keys or raw["schema"] != "fugue.unselected-dns-roll/v1"
            or not all(valid(NAME, raw[key]) for key in ("namespace", "workload"))
            or not all(valid(UID, raw[key]) for key in ("namespaceUID", "clusterUID", "workloadUID", "podUID"))
            or not valid(IMAGE, raw["image"]) or type(raw["generation"]) is not int or raw["generation"] < 1):
        raise ValueError("invalid exact DNS standby declaration")
    return raw


def verify(config, workload, pods, services, slices):
    md = meta(workload, config["workloadUID"])
    ns = config["namespace"]
    status = workload["status"]
    selector = workload["spec"]["selector"]
    expected = selector.get("matchLabels")
    if (md["name"] != config["workload"] or md["namespace"] != ns or md["generation"] != config["generation"]
            or status["observedGeneration"] != md["generation"] or not expected or selector.keys() != {"matchLabels"}
            or any(status[key] != 1 for key in ("desiredNumberScheduled", "numberReady", "updatedNumberScheduled"))):
        raise ValueError("DNS standby workload identity or rollout state changed")
    template = workload["spec"]["template"]
    labels = template["metadata"]["labels"]
    if not all(labels.get(k) == v for k, v in expected.items()):
        raise ValueError("DNS standby selector does not match its rollout template")
    actual = [p for p in pods if all(p["metadata"]["labels"].get(k) == v for k, v in expected.items())]
    if len(actual) != 1:
        raise ValueError("DNS standby lacks its one exact Pod")
    pod = actual[0]
    pm = meta(pod, config["podUID"])
    runtime = pod["status"]["containerStatuses"]
    if (pm["namespace"] != ns or not owned(pod, config)
            or pod["status"]["phase"] != "Running" or len(runtime) != 1 or runtime[0]["name"] != "dns"
            or not runtime[0]["ready"] or not runtime[0]["containerID"]
            or runtime[0]["imageID"].removeprefix("docker-pullable://") != config["image"]):
        raise ValueError("DNS standby Pod is not the exact running predecessor")
    for spec in (template["spec"], pod["spec"]):
        containers = spec["containers"]
        if (spec.get("hostNetwork") or spec.get("initContainers") or len(containers) != 1
                or (containers[0]["name"], containers[0]["image"]) != ("dns", config["image"])
                or any(p.get("hostPort") for p in containers[0].get("ports", []))):
            raise ValueError("DNS standby may have an independent public listener or its image drifted")
    pod_ips = {ipaddress.ip_address(pod["status"]["podIP"])}
    pod_ips.update(ipaddress.ip_address(row["ip"]) for row in pod["status"].get("podIPs", []))
    for service in services:
        selected = service["spec"].get("selector")
        if selected and any(all(l.get(k) == v for k, v in selected.items()) for l in (labels, pm["labels"])):
            raise ValueError("DNS standby is selected by a Service")
    for slice_ in slices:
        for endpoint in slice_.get("endpoints") or ():
            ref = endpoint.get("targetRef") or {}
            addresses = endpoint.get("addresses") or ()
            endpoint_ips = {ipaddress.ip_address(addr) for addr in addresses} if slice_.get("addressType") != "FQDN" else set()
            if (ref.get("uid") == pm["uid"] or
                    (ref.get("namespace"), ref.get("kind"), ref.get("name")) == (ns, "Pod", pm["name"])
                    or not pod_ips.isdisjoint(endpoint_ips)):
                raise ValueError("DNS standby receives traffic through an EndpointSlice")
    return {"workloadUID": md["uid"], "generation": md["generation"], "podUID": pm["uid"],
            "containerID": runtime[0]["containerID"], "restarts": runtime[0]["restartCount"]}


def kubectl(*args):
    result = subprocess.check_output(["kubectl", "--request-timeout=8s", *args], text=True, stderr=subprocess.PIPE,
                                     timeout=12)
    if len(result) > 8 << 20:
        raise ValueError("DNS standby inventory exceeds size bound")
    return json.loads(result)


def observe(config, *, read=kubectl):
    ns = config["namespace"]
    for namespace, uid in (("kube-system", config["clusterUID"]), (ns, config["namespaceUID"])):
        meta(read("get", "namespace", namespace, "-o", "json"), uid)

    def snapshot():
        return verify(config,
                      read("get", "daemonset", config["workload"], "-n", ns, "-o", "json"),
                      read("get", "pods", "-n", ns, "-o", "json")["items"],
                      read("get", "services", "-n", ns, "-o", "json")["items"],
                      read("get", "endpointslices", "-A", "-o", "json")["items"])

    before = snapshot()
    if snapshot() != before:
        raise ValueError("DNS standby changed while verifying it is unselected")
    return before


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--target", required=True)
    parser.add_argument("--namespace", required=True)
    args = parser.parse_args()
    try:
        config = load(json.loads(args.declaration.read_text()))
        if (args.target, args.namespace) != (config["workload"], config["namespace"]):
            raise ValueError("DNS standby declaration differs from the release target")
        print(json.dumps(observe(config), sort_keys=True))
    except (ValueError, TypeError, KeyError, OSError, subprocess.SubprocessError) as error:
        parser.exit(1, f"DNS standby rollout refused: {error}\n")


if __name__ == "__main__":
    main()
