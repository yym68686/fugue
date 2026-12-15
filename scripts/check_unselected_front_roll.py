"""Fail closed before an explicitly authorized, unselected Front rollout."""
import argparse
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess

from scripts import retire_front_hostport as transport
from scripts import run_node_worker_handoff as handoff


PINNED_TRANSPORT = "fugue.unselected-front-roll/v2"


def validate(config):
    require = transport.require
    require(type(config) is dict, "exact unselected Front declaration required")
    fields = set("schema namespace group node address daemonSet daemonSetUID daemonSetGeneration oldUID frontUID maxSessions serving probe".split())
    pinned = config.get("schema") == PINNED_TRANSPORT
    if pinned and "workerListeners" in config:
        listeners = config["workerListeners"]
        require(type(listeners) is dict and set(listeners) == {"a", "b"} and config.get("verifyImagesBeforeRoll") is True
                and config.get("probeFollowsServing") is True and config.get("maxSessions") == 0,
                "fixed rotation requires both exact Worker listeners and a verified isolated standby")
        for pin in listeners.values():
            require(type(pin) is dict and set(pin) == {"caddyImage", "isolated"}
                    and type(pin["isolated"]) is bool and isinstance(pin["caddyImage"], str)
                    and re.fullmatch(r"[a-z0-9][a-z0-9./:_-]*@sha256:[a-f0-9]{64}", pin["caddyImage"]),
                    "invalid fixed Worker listener declaration")
        fields.add("workerListeners")
    if pinned and "unready" in config:
        require(config["unready"] is True and "retired" not in config and config.get("probeFollowsServing") is True
                and config.get("verifyImagesBeforeRoll") is True and config.get("maxSessions") == 0,
                "unready standby requires both pinned ingress paths, verified images and zero sessions")
        fields.add("unready")
    if "retainedDrain" in config:
        drain = config["retainedDrain"]
        handoff.fields(drain, "journalDigest guardian")
        actor = drain["guardian"]
        handoff.fields(actor, "deployment source imageDigest")
        require(("unready" in fields or "workerListeners" in config) and "retired" not in config
                and handoff.matches(handoff.DIGEST, drain["journalDigest"])
                and handoff.matches(handoff.NAME, actor["deployment"])
                and handoff.matches(handoff.SHA, actor["source"])
                and handoff.matches(handoff.DIGEST, actor["imageDigest"]),
                "only an isolated standby with pinned listeners or failed readiness may bind a retained drain")
        fields.add("retainedDrain")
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


def replacement_labels(config, manifest):
    """The Service selects Pod labels, not the immutable controller selector."""
    items = [item for item in manifest["items"] if item["kind"] == "DaemonSet"]
    transport.require(len(items) == 1 and items[0]["metadata"]["name"] == config["daemonSet"],
                      "expected a single declared standby Front")
    template = items[0]["spec"]["template"]
    labels = template["metadata"]["labels"]
    transport.require(labels.get("fugue.io/edge-node") == config["node"]
                      and template["spec"]["nodeSelector"] == {"kubernetes.io/hostname": config["node"]},
                      "standby Front must carry its exact serving node label and placement")
    return labels


def worker_ingress(config, manifest, pods, policies):
    """Derive each hop from the pinned Worker, its actual listeners and existing isolation.

    Authorize only this standby as an additional source. Never replace a Worker
    policy, isolate a previously unisolated target, or infer access from a port.
    """
    require = transport.require
    labels = replacement_labels(config, manifest)
    component = "app.kubernetes.io/component"
    group, node, slot = "fugue.io/edge-group-id", "fugue.io/edge-node", "fugue.io/edge-slot"
    template = next(i for i in manifest["items"] if i["kind"] == "DaemonSet")["spec"]["template"]
    server, = [c for c in template["spec"]["containers"] if c["name"] == "edge-front"]
    env = {e["name"]: e.get("value") for e in server["env"]}
    binding = json.loads(env["FUGUE_EDGE_FRONT_WORKER_TRANSPORT"])
    listeners = config.get("workerListeners")
    schema = "fugue.worker-transport-fixed/v2" if listeners else "fugue.worker-transport-fixed/v1"
    require(binding["schema"] == schema
            and binding["node"] == labels[node] == config["node"]
            and binding["group"] == labels[group] == config["group"]
            and labels[component].startswith("edge-client-front-")
            and [pin["slot"] for pin in binding["retained"]] == ["a", "b"],
            "standby must bind both local Worker slots")
    result = []
    for pin in binding["retained"]:
        prefix = "FUGUE_EDGE_FRONT_SLOT_" + pin["slot"].upper()
        declared = [int(env[prefix + suffix]) for suffix in ("_HTTP_PORT", "_HTTPS_PORT")]
        require(not any(env.get(prefix + s) for s in ("_HTTP_ADDR", "_HTTPS_ADDR")),
                "fixed standby cannot override the physical Worker addresses")
        listener = listeners[pin["slot"]] if listeners else None
        if listener:
            ports = [18080, 18443] if pin["slot"] == "a" else [28080, 28443]
            require(declared == ports, "fixed rotation listener ports differ from the physical slot")
        matches = []
        for pod in pods:
            meta, spec = pod["metadata"], pod["spec"]
            target = meta.get("labels", {})
            if (spec.get("nodeName") != config["node"] or target.get(slot) != pin["slot"]
                    or meta.get("annotations", {}).get("fugue.pro/source-commit") != pin["source"]):
                continue
            caddy = [c for c in spec["containers"] if c["name"] == "caddy"]
            if len(caddy) != 1:
                continue
            if listener:
                edge = [c for c in spec["containers"] if c["name"] == "edge" and c["image"].endswith("@" + pin["image"])]
                if len(edge) != 1 or caddy[0]["image"] != listener["caddyImage"]:
                    continue
                require(any(c["name"] == "edge" and c["ready"] and c["imageID"] == edge[0]["image"]
                            for c in pod["status"]["containerStatuses"]), "fixed Worker process differs from the pinned image")
            elif not caddy[0]["image"].endswith("@" + pin["image"]):
                continue
            matches.append((pod, caddy[0]))
        require(len(matches) == 1, "fixed Worker pin does not select one running listener")
        pod, caddy = matches[0]
        meta = pod["metadata"]
        actual_ports = sorted(p["hostPort"] for p in caddy["ports"] if p.get("protocol") == "TCP"
                              and p.get("hostPort") == p["containerPort"])
        require(not meta.get("deletionTimestamp") and pod["status"]["phase"] == "Running"
                and any(c["name"] == "caddy" and c["ready"] and c["imageID"] == caddy["image"]
                        for c in pod["status"]["containerStatuses"])
                and actual_ports == sorted(declared), "fixed Worker listener identity or ports changed")
        owner = meta["labels"][component]
        target = {component: owner, "app.kubernetes.io/instance": labels["app.kubernetes.io/instance"],
                  "app.kubernetes.io/name": labels["app.kubernetes.io/name"],
                  node: config["node"], group: config["group"], slot: pin["slot"]}
        selector = {"matchLabels": target}
        require(owner.startswith("edge-worker-") and target.items() <= meta["labels"].items(),
                "fixed Worker target labels differ from the listener")
        if listener:
            selected = [p for p in pods if target.items() <= p["metadata"]["labels"].items()]
            require(len(selected) == 1, "fixed Worker ingress selects more than one Pod")
        if listener and not listener["isolated"]:
            # Adding the first Ingress policy here would cut off every existing source.
            # Treat unknown expression matches as possible isolation, never as proof of absence.
            for policy in policies:
                spec = policy["spec"]
                if "Ingress" in spec.get("policyTypes", ["Ingress"]):
                    labels_required = spec["podSelector"].get("matchLabels", {})
                    require(not labels_required.items() <= meta["labels"].items(),
                            "declared unisolated Worker may be selected by an ingress policy")
            continue
        require(any(p["spec"].get("podSelector") == selector and "Ingress" in p["spec"].get("policyTypes", [])
                        and not p["metadata"].get("deletionTimestamp") and not p["metadata"]["name"].startswith(config["daemonSet"] + "-worker-")
                        for p in policies), "fixed Worker lacks its own exact ingress boundary")
        result.append({"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
                       "metadata": {"namespace": config["namespace"], "name": config["daemonSet"] + "-worker-" + pin["slot"]},
                       "spec": {"podSelector": selector, "policyTypes": ["Ingress"], "ingress": [
                           {"from": [{"podSelector": {"matchLabels": labels}}],
                            "ports": [{"protocol": "TCP", "port": port} for port in declared]}]}})
    return result


def worker_policies(config, manifest):
    return [item for item in manifest["items"] if item["kind"] == "NetworkPolicy"
            and item["metadata"]["name"] != config["daemonSet"] + "-asn-observation"]


def check_worker_ingress(config, manifest, cluster):
    selected = cluster.list("pods", "-l", "fugue.io/edge-node=" + config["node"] + ",fugue.io/edge-slot")
    expected = worker_ingress(config, manifest, selected, cluster.list("networkpolicies"))
    actual = worker_policies(config, manifest)
    transport.require(actual == expected, "standby ingress must match both pinned Worker paths exactly")


def pinned_ingress(cluster, isolated_labels, old, replacement=None):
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
            require(not any(all(labels.get(k) == v for k, v in selector.items())
                            for labels in (isolated_labels, replacement) if labels is not None),
                    "a Service selector could admit the isolated Front")
            require(old is None or not all(old["metadata"]["labels"].get(k) == v for k, v in selector.items()),
                        "a Service selector still targets the old Front")
    for s in cluster.list("endpointslices", "-A"):
        require(not any((x.get("targetRef") or {}).get("uid") == c["oldUID"] or (old is not None and old["status"]["podIP"] in x.get("addresses", []))
                        for x in (s.get("endpoints") or [])),
                "an EndpointSlice still targets the old Front")
    return selected


def verify_retained_drain(config, status, recipient, activation):
    """A verified handoff can retain sessions only on its own, different Front."""
    require = transport.require
    digest = config["retainedDrain"]["journalDigest"]
    require(all(isinstance(status.get(k), dict) for k in ("journal", "plan", "result")),
            "retained drain is missing a durable checkpoint")
    journal, plan, result = status["journal"], status["plan"], status["result"]
    require(status["phase"] == "claimed" and journal["fixed_transport"] is True
            and digest == status["journal_digest"] == journal["digest"] == plan["journal_digest"] == result["journal_digest"]
            and plan["scope"] == "node_local_keep_predecessor" and not plan.get("retirement")
            and plan["probe_protocol"] == "independent_canary_v1"
            and result["outcome"] == "verified" and result.get("drain_start") and not status.get("front_drain"),
            "Worker authority has not reached a verified retained drain")
    require(journal["recipient"] == recipient and recipient["group"] == config["group"]
            and recipient["node"] == config["node"] and recipient["pod_uid"] == config["frontUID"]
            and recipient["pod_uid"] != config["oldUID"]
            and journal["service_uid"] == config["serving"]["uid"]
            and journal["probe_service_uid"] == config["probe"]["uid"]
            and result["activation"] == activation,
            "drain does not belong exclusively to the current serving Front")


def check_authority(config, cluster, current):
    drain = config.get("retainedDrain")
    if not drain:
        cluster.no_worker_transaction()
        return
    # The Guardian validates the sealed journal, immutable plan and result.
    # Never accept a historical result while a different writer has the group.
    actors = handoff.ActiveCluster(config)
    guardian = actors.deployment_actor(drain["guardian"], "release-guardian")
    status = json.loads(actors.exec_guardian(guardian, "node-worker-status", b"",
                                            config["group"], drain["journalDigest"]))
    if status.get("phase") == "archived":
        cluster.no_worker_transaction()
        return
    recipient = transport.front.node_worker_recipient(actors.profile, current)
    activation = transport.front.state(actors.profile, current)
    verify_retained_drain(config, status, recipient, activation)
    container, = [c for c in current["spec"]["containers"] if c["name"] == "edge-front"]
    handoff.require_drain_mode({"drainMode": "natural"}, current, container)
    prepared = cluster.get("configmap", "fugue-authority-transition-prepared-" + config["group"], optional=True)
    if prepared is None:
        prepared = cluster.get("configmap", transport.retained_worker_guard(config["group"], config["node"]))
    transport.require(not prepared["metadata"].get("deletionTimestamp")
                      and json.loads(prepared["data"]["journal.json"]) == status["journal"]
                      and cluster.get("configmap", "fugue-authority-transition-activated-" + config["group"], optional=True) is None,
                      "shared authority changed during standby isolation check")


def snapshot(config, cluster, replacement=None):
    workload = cluster.get("daemonset", config["daemonSet"])
    labels = workload["spec"]["selector"]["matchLabels"]
    transport.require(labels and not workload["spec"]["selector"].get("matchExpressions"), "ambiguous standby selector")
    selected = ",".join(f"{k}={v}" for k, v in sorted(labels.items()))
    old = check_workload(config, workload, cluster.list("pods", "-l", selected))
    if old is None:
        transport.require(not any(transport.owner(p, config["daemonSet"], config["daemonSetUID"])
                                  for p in cluster.list("pods", "-n", cluster.ns)), "retired Front still owns a Pod")
    labels = workload["spec"]["template"]["metadata"]["labels"]
    if config["schema"] == PINNED_TRANSPORT:
        current = pinned_ingress(cluster, labels, old, replacement)
    else:
        current, _ = cluster.ingress(labels, old)
    check_authority(config, cluster, current)
    return old, current


def identity(pod):
    return (pod["metadata"]["uid"], pod["status"]["podIP"], transport.front.process_identity(pod))


def observe(config, cluster, replacement=None):
    # Verify the old Front after probing the current public and probe inventory,
    # as close to the write as possible. The direct writer also checks the
    # prepared resource identity and immutable predecessor. Alternate the exec
    # transport for remote kubelets that upgrade but stall when streaming.
    initial = None
    failures = []
    for websockets in ("false", None, "false"):
        old, current = snapshot(config, cluster, replacement)
        if old is None:
            standby, serving = snapshot(config, cluster, replacement)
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
        transport.require(tuple(map(identity, snapshot(config, cluster, replacement))) == initial,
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
        cluster = transport.Cluster(config)
        replacement = None
        bootstrap = None
        if config["schema"] == PINNED_TRANSPORT:
            manifest = json.loads(args.declaration.with_name("resources.json").read_text())
            replacement = replacement_labels(config, manifest)
            if "workerListeners" in config:
                ds = handoff.one([o for o in manifest["items"] if o["kind"] == "DaemonSet"], "standby")
                server = handoff.one([c for c in ds["spec"]["template"]["spec"]["containers"]
                                      if c["name"] == "edge-front"], "standby Front")
                raw = handoff.one([e["value"] for e in server["env"] if e["name"] == "FUGUE_EDGE_FRONT_WORKER_TRANSPORT"],
                                  "fixed binding")
                bootstrap = json.loads(raw).get("bootstrap")
            if config.get("unready") or "workerListeners" in config or worker_policies(config, manifest):
                check_worker_ingress(config, manifest, cluster)
        result = observe(config, cluster, replacement)
        if bootstrap is not None:
            _, current = snapshot(config, cluster, replacement)
            profile = {"namespace": config["namespace"], "group": config["group"], "activationPath": handoff.STATE}
            transport.require(transport.front.state(profile, current) == bootstrap,
                              "selected activation differs from the pinned rotation bootstrap")
        print(json.dumps(result, sort_keys=True))
    except (KeyError, OSError, ValueError, subprocess.SubprocessError) as exc:
        parser.exit(1, f"unselected Front rollout refused: {exc}\n")


if __name__ == "__main__":
    main()
