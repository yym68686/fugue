"""Fail closed before an explicitly authorized, unselected Front rollout."""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess

from scripts import retire_front_hostport as transport


PINNED_TRANSPORT = "fugue.unselected-front-roll/v2"


def validate(config):
    require = transport.require
    require(type(config) is dict, "exact unselected Front declaration required")
    fields = set("schema namespace group node address daemonSet daemonSetUID daemonSetGeneration oldUID frontUID maxSessions serving probe".split())
    pinned = config.get("schema") == PINNED_TRANSPORT
    if pinned and "unready" in config:
        require(config["unready"] is True and "retired" not in config and config.get("probeFollowsServing") is True
                and config.get("verifyImagesBeforeRoll") is True and config.get("maxSessions") == 0,
                "unready standby requires both pinned ingress paths, verified images and zero sessions")
        fields.add("unready")
    if pinned and "retired" in config:
        require(config["retired"] is True and config.get("verifyImagesBeforeRoll") is True
                and config.get("maxSessions") == 0, "retired Front requires image verification and zero sessions")
        fields.add("retired")
    if pinned and "verifyImagesBeforeRoll" in config:
        require(config["verifyImagesBeforeRoll"] is True, "Front image verification must be explicitly enabled")
        fields.add("verifyImagesBeforeRoll")
    require(set(config) == fields | ({"probeFollowsServing"} if pinned else set())
            and (type(config["probeFollowsServing"]) is bool if pinned else config["schema"] == "fugue.unselected-front-roll/v1"),
            "exact unselected Front declaration required")
    require(all(transport.NAME.fullmatch(config[key]) for key in ("namespace", "group", "node", "daemonSet"))
            and all(transport.UID.fullmatch(config[key]) for key in ("daemonSetUID", "oldUID", "frontUID"))
            and config["oldUID"] != config["frontUID"], "invalid Front identities")
    require(type(config["daemonSetGeneration"]) is int and config["daemonSetGeneration"] > 0
            and type(config["maxSessions"]) is int and config["maxSessions"] >= 0, "invalid rollout generation or session budget")
    address = ipaddress.ip_address(config["address"])
    require(address.version == 4 and address.is_global and str(address) == config["address"], "invalid public ingress address")
    for key in ("serving", "probe"):
        item = config[key]
        require(set(item) == {"name", "uid", "generation"} | ({"digest"} if pinned else set())
                and (not pinned or re.fullmatch(r"sha256:[a-f0-9]{64}", item["digest"]))
                and transport.NAME.fullmatch(item["name"])
                and transport.UID.fullmatch(item["uid"]) and type(item["generation"]) is int and item["generation"] > 0,
                "exact ingress generations required")
    require(config["serving"]["uid"] != config["probe"]["uid"] and config["serving"]["name"] != config["probe"]["name"],
            "probe ingress is not independent")
    return config


def check_workload(config, workload, pods):
    require = transport.require
    meta, status, spec = workload["metadata"], workload["status"], workload["spec"]
    template = spec["template"]["spec"]
    retired = config.get("retired") is True
    unready = config.get("unready") is True
    expected = 0 if retired else 1
    require(meta["uid"] == config["daemonSetUID"] and meta["generation"] == config["daemonSetGeneration"]
            and not meta.get("deletionTimestamp") and status["observedGeneration"] == meta["generation"]
            and status["desiredNumberScheduled"] == status["currentNumberScheduled"] == expected
            and status["numberReady"] == (0 if unready else expected)
            and spec["updateStrategy"]["type"] == "RollingUpdate"
            and spec["updateStrategy"]["rollingUpdate"]["maxSurge"] == 0
            and (template["nodeSelector"] == {"fugue.io/retired-slot": "true"} if retired
                 else template["nodeSelector"]["kubernetes.io/hostname"] == config["node"])
            and not template.get("hostNetwork") and not transport.has_host_ports(template),
            "Front controller is not the exact, no-surge, unselected one-node workload")
    if retired:
        require(pods == [] and status["numberMisscheduled"] == 0, "retired Front still has Pods")
        return None
    require(len(pods) == 1, "old Front selector does not have exactly one Pod")
    pod = pods[0]
    require(pod["metadata"]["uid"] == config["oldUID"] and not pod["metadata"].get("deletionTimestamp")
            and transport.owner(pod, config["daemonSet"], config["daemonSetUID"])
            and pod["spec"]["nodeName"] == config["node"] and pod["status"]["phase"] == "Running"
            and not pod["spec"].get("hostNetwork") and not transport.has_host_ports(pod["spec"]),
            "old Front Pod identity or transport changed")
    if unready:
        states = pod["status"]["containerStatuses"]
        require(status["numberMisscheduled"] == 0 and status["updatedNumberScheduled"] == 1
                and status["numberUnavailable"] == 1
                and [c["name"] for c in states if c["ready"] is not True] == ["edge-front"]
                and all(c["state"].get("running") is not None for c in states),
                "only an isolated running Front may have failed readiness")
    return pod


def check_sessions(raw, maximum):
    require = transport.require
    rows = [line.split() for line in raw.splitlines() if line.strip()]
    require(sum(row[:2] == ["sl", "local_address"] for row in rows) == 2
            and any(len(row) >= 4 and row[1].endswith(":0050") and row[3] == "0A" for row in rows)
            and any(len(row) >= 4 and row[1].endswith(":01BB") and row[3] == "0A" for row in rows),
            "complete TCP inventories and both Front listeners are required")
    sessions = transport.retirable_tcp(raw)
    require(sessions <= maximum, f"old Front has {sessions} sessions, exceeding authorized limit {maximum}")
    return sessions


def pinned_ingress(cluster, isolated_labels, old):
    """Check the exact older transport shape without changing host-port retirement."""
    c = cluster.c
    svc, probe = (cluster.get("service", c[k]["name"]) for k in ("serving", "probe"))
    selected = None
    kube, stage, require = transport.kube, transport.stage, transport.require
    for key, service in (("serving", svc), ("probe", probe)):
        p, meta, spec = c[key], service["metadata"], service["spec"]
        is_probe = key == "probe"
        projected = kube.service_projection(spec, probe=is_probe)
        annotations = meta["annotations"]
        digest = kube.digest(projected)
        require(meta["uid"] == p["uid"] and not meta.get("deletionTimestamp") and annotations[kube.GENERATION] == str(p["generation"])
                and annotations[kube.DIGEST] == digest and spec["externalIPs"] == [c["address"]]
                and meta["labels"]["app.kubernetes.io/managed-by"] == (kube.MANAGER if is_probe else stage.MANAGER)
                and p["digest"] == digest,
                "serving/probe immutable binding changed")
        if not is_probe:
            require(annotations["transport.fugue.dev/phase"] == "serving", "public Service is not serving")
            picked = cluster.list("pods", "-n", cluster.ns, "-l", ",".join(f"{k}={v}" for k, v in spec["selector"].items()))
            require(len(picked) == 1 and picked[0]["metadata"]["uid"] == c["frontUID"], "public Front Pod changed")
            selected = picked[0]
        else:
            follows = annotations.get(kube.FOLLOWS_SERVING)
            require(follows == (c["serving"]["uid"] if c["probeFollowsServing"] else None)
                    and (follows is not None or kube.FOLLOWS_SERVING not in annotations) and spec["selector"] == svc["spec"]["selector"]
                    and len(spec["ports"]) == 1 and spec["ports"][0]["port"] == 15443, "probe Service selected a different Front")
        stage.selected_endpoint_witness(cluster.profile, {"name": meta["name"]}, cluster.profile, selected, service, probe=is_probe)
    for service in cluster.list("services", "-A"):
        meta, spec = service["metadata"], service["spec"]
        selector = spec.get("selector")
        public = set(spec.get("externalIPs") or [])
        public.update(x["ip"] for x in (service.get("status") or {}).get("loadBalancer", {}).get("ingress", []) if x.get("ip"))
        if c["address"] in public and meta["uid"] not in {c["serving"]["uid"], c["probe"]["uid"]}:
            require(not any(p.get("protocol") == "TCP" and p["port"] in (80, 443, 15443) for p in spec.get("ports", [])),
                    "another Service overlaps a current public listener")
        if meta["namespace"] == cluster.ns and selector:
            require(not all(isolated_labels.get(k) == v for k, v in selector.items()),
                    "a Service selector could admit the isolated Front")
            require(old is None or not all(old["metadata"]["labels"].get(k) == v for k, v in selector.items()),
                        "a Service selector still targets the old Front")
    for s in cluster.list("endpointslices", "-A"):
        require(not any((x.get("targetRef") or {}).get("uid") == c["oldUID"] or (old is not None and old["status"]["podIP"] in x.get("addresses", []))
                        for x in (s.get("endpoints") or [])),
                "an EndpointSlice still targets the old Front")
    return selected


def snapshot(config, cluster):
    workload = cluster.get("daemonset", config["daemonSet"])
    labels = workload["spec"]["selector"]["matchLabels"]
    transport.require(labels and not workload["spec"]["selector"].get("matchExpressions"), "ambiguous standby selector")
    selected = ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
    old = check_workload(config, workload, cluster.list("pods", "-l", selected))
    if old is None:
        transport.require(not any(transport.owner(p, config["daemonSet"], config["daemonSetUID"])
                                  for p in cluster.list("pods", "-n", cluster.ns)), "retired Front still owns a Pod")
    cluster.no_worker_transaction()
    labels = workload["spec"]["template"]["metadata"]["labels"]
    if config["schema"] == PINNED_TRANSPORT:
        current = pinned_ingress(cluster, labels, old)
    else:
        current, _ = cluster.ingress(labels, old)
    return old, current


def identity(pod):
    return (pod["metadata"]["uid"], pod["status"]["podIP"], transport.front.process_identity(pod))


def observe(config, cluster):
    # Verify the old Front after probing the current public and probe inventory,
    # as close to the write as possible. The direct writer also checks the
    # prepared resource identity and immutable predecessor. Alternate the exec
    # transport for remote kubelets that upgrade but stall when streaming.
    initial = None
    failures = []
    for websockets in ("false", None, "false"):
        old, current = snapshot(config, cluster)
        if old is None:
            standby, serving = snapshot(config, cluster)
            transport.require(standby is None and identity(current) == identity(serving), "retired Front inventory changed")
            return {"retired": True, "servingUID": current["metadata"]["uid"]}
        observed = (identity(old), identity(current))
        if initial is None:
            initial = observed
        transport.require(initial == observed, "Front process changed while reading the old TCP inventory")
        options = {} if websockets is None else {"env": {**os.environ, "KUBECTL_REMOTE_COMMAND_WEBSOCKETS": websockets}}
        try:
            result = subprocess.run(
                ["kubectl", "-n", config["namespace"], "exec", old["metadata"]["name"], "-c", "edge-front",
                 "--", "cat", "/proc/net/tcp", "/proc/net/tcp6"],
                capture_output=True, text=True, timeout=16, **options,
            )
        except subprocess.TimeoutExpired:
            failures.append("timeout")
            continue
        if result.returncode:
            failures.append(f"exit {result.returncode}")
            continue
        # A successful read with live sockets or incomplete output is a
        # rejected release, never an opportunity to look for a better sample.
        raw = result.stdout
        transport.require(len(raw) < 2 << 20, "old Front kernel TCP inventory is not bounded")
        sessions = check_sessions(raw, config["maxSessions"])
        transport.require(tuple(map(identity, snapshot(config, cluster))) == initial,
                          "Front process or route changed after reading the old TCP inventory")
        return {"oldUID": config["oldUID"], "servingUID": current["metadata"]["uid"], "sessions": sessions}
    raise ValueError("old Front kernel TCP inventory unavailable after bounded exec attempts: " + ", ".join(failures))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--target", required=True)
    parser.add_argument("--namespace", required=True)
    args = parser.parse_args()
    config = validate(json.loads(args.declaration.read_text()))
    transport.require((args.target, args.namespace) == (config["daemonSet"], config["namespace"]),
                      "unselected Front declaration differs from the release target")
    try:
        print(json.dumps(observe(config, transport.Cluster(config)), sort_keys=True))
    except (KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"unselected Front rollout refused: {exc}\n")


if __name__ == "__main__":
    main()
