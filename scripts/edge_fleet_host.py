"""Observe host migration dependencies without granting any mutation authority."""
from collections import Counter
import hashlib
import json
import re
import subprocess

from internal.api.internal.nodeinstaller.edge_host_exit import bind_inventory, workload_digest
from scripts.edge_fleet import POLICY, node_key, participation, require

CLUSTER_ROLES = ("app-runtime", "builder", "internal-maintenance", "storage", "control-plane")
EDGE_CONTAINERS = {"edge", "caddy", "http3", "edge-front", "image-cache", "edge-image-gc"}
DNS_CONTAINERS = {"dns", "fugue-dns"}


def cluster_workloads(pods):
    entries = []
    for pod in pods:
        spec, meta, state = pod["spec"], pod["metadata"], pod.get("status", {})
        if state.get("phase") in ("Succeeded","Failed"):
            continue
        if state.get("phase") != "Running" or spec.get("ephemeralContainers") or meta.get("deletionTimestamp"):
            return ""
        if any(v.get("state", {}).get("terminated", {}).get("exitCode") != 0
               for v in state.get("initContainerStatuses", [])):
            return ""
        statuses = state.get("containerStatuses", [])
        names = {c["name"] for c in spec["containers"]}
        if len(statuses) != len(names) or {c["name"] for c in statuses} != names:
            return ""
        for c in statuses:
            identity = re.fullmatch("containerd://([a-f0-9]{64})", c.get("containerID", ""))
            if not identity or not c.get("ready") or "running" not in c.get("state", {}):
                return ""
            entries.append((meta["namespace"], meta["uid"], c["name"], identity[1]))
    return workload_digest(entries) if entries else ""


def disposition(node, pods, namespace):
    meta, status = node["metadata"], node["status"]
    key = node_key(node)
    labels = meta["labels"]
    info = status.get("nodeInfo", {})
    roles = {k: labels.get("fugue.io/role." + k) == "true" for k in ("edge", "dns")}
    result = {**key, "machine": labels.get("fugue.io/machine-id", ""),
              "bootID": info.get("bootID", ""), "roles": roles, "runtime": "cluster",
              "resourceVersion": meta.get("resourceVersion", "")}
    if participation.ANNOTATION in meta.get("annotations", {}) or not participation.node_ready(node):
        # A retained Node can outlive its last cluster boot. A missing
        # heartbeat establishes neither a running kubelet nor a stopped host.
        return {**result, "runtime": "unknown", "state": "held", "next": "observe_after_recovery"}
    if pods is None:
        return {**result, "state": "unknown", "next": "collect_complete_pod_inventory"}
    mixed = [k for k in CLUSTER_ROLES if labels.get("fugue.io/role." + k) == "true"]
    if labels.get("fugue.io/build") == "true":
        mixed.append("build")
    if "node-role.kubernetes.io/control-plane" in labels or "node-role.kubernetes.io/etcd" in labels:
        mixed.append("cluster_control")
    counts = Counter()
    footprint = []
    pins = set()
    ssh = []
    for pod in pods:
        spec, m = pod["spec"], pod["metadata"]
        if spec.get("nodeName") != key["node"]:
            raise ValueError("inventory is not scoped to the observed node")
        if pod.get("status", {}).get("phase") in ("Succeeded", "Failed"):
            continue
        footprint.append((m["uid"], m["resourceVersion"]))
        if m.get("deletionTimestamp"):
            pins.add("terminating")
        if any({"persistentVolumeClaim", "csi", "ephemeral"} & v.keys() for v in spec.get("volumes", [])):
            mixed.append("volume")
        if m["namespace"] != namespace:
            pins.add("other_namespace")
            continue
        for c in spec["containers"]:
            name = c["name"]
            if name in EDGE_CONTAINERS:
                counts["edge"] += 1
            elif name in DNS_CONTAINERS:
                counts["dns"] += 1
                pins.add("dns_handoff")
            elif name == "ssh-front":
                counts["ssh"] += 1
                states = [c for c in pod.get("status", {}).get("containerStatuses", []) if c["name"] == name]
                ready = len(states) == 1 and states[0].get("ready") is True and not m.get("deletionTimestamp")
                front = dict(uid=m["uid"], hostNetwork=spec.get("hostNetwork", False), ready=ready)
                if front["hostNetwork"]:
                    http = c.get("readinessProbe", {}).get("httpGet", {})
                    ports = [p["containerPort"] for p in c.get("ports", [])
                             if http.get("port") in (p["containerPort"], p.get("name"))]
                    if http.get("path") == "/readyz" and len(ports) == 1:
                        front.update(pod=m["name"], healthPort=ports[0])
                ssh.append(front)
                pins.add("ssh_handoff")
            elif name in ("edge-control", "edge-origin-relay", "origin-relay"):
                mixed.append(name)
            else:
                counts["other"] += 1
                pins.add("unclassified_workload")
    result.update(pods=len(footprint), components=dict(counts), workloads=cluster_workloads(pods),
                  podDigest=hashlib.sha256(json.dumps(sorted(footprint)).encode()).hexdigest(),
                  clusterRoles=sorted(set(mixed)))
    if ssh:
        result["sshFronts"] = sorted(ssh, key=lambda item: item["uid"])
    if not mixed and not pins - {"ssh_handoff"} and counts["edge"]:
        try:
            result["mounts"] = bind_inventory(pods, key["group"])
        except (KeyError, TypeError, ValueError):
            pins.add("unrecognized_storage")
    if roles["dns"]:
        pins.add("dns_handoff")
    if not result["machine"] or not result["bootID"]:
        pins.add("machine_identity")
    if roles["edge"] != bool(counts["edge"]) or roles["dns"] != bool(counts["dns"]):
        pins.add("role_mismatch")
    if not any(roles.values()):
        pins.add("roles_disabled")
    result["dependencies"] = sorted(pins)
    if mixed:
        return {**result, "state": "mixed", "next": "retain_cluster"}
    if pins:
        return {**result, "state": "blocked", "next": "resolve_dependencies"}
    # Kubernetes cannot establish the absence of local mounts, host listeners,
    # queued tasks or traffic. A clean inventory is never an execution permit.
    return {**result, "state": "candidate", "next": "verify_host_and_route_evidence"}


def snapshot(nodes, namespace, query, now, revision):
    rows = []
    for node in sorted(nodes, key=lambda n: n["metadata"]["uid"]):
        row = disposition(node, None, namespace)
        if row["state"] != "held":
            try:
                pods = query("pods", "-A", "--field-selector", "spec.nodeName=" + row["node"])
                row = disposition(node, pods, namespace)
            except (KeyError, ValueError, TypeError, OSError, RuntimeError, subprocess.SubprocessError):
                # Never include a raw kubectl error or a Pod spec in the artifact.
                pass
        rows.append(row)
    return {"schema": "fugue.edge-host-inventory/v1", "revision": revision, "observedAt": now, "nodes": rows}


HOSTS = POLICY.with_name("hosts.json")
DIGEST = re.compile("[a-f0-9]{64}")
TRAFFIC = {"preflight", "withdraw", "verify-withdrawal", "isolate", "detach", "reattach"}
STANDALONE = {"start-worker", "switch-engine", "verify-host", "resume-host", "withdraw-host", "restore-host", "return-cluster"}
ACTIONS = TRAFFIC | STANDALONE | {"observe", "inspect-inputs", "inspect-exit", "stage", "apply", "confirm", "restore"}


def changed(base):
    doc = json.loads(HOSTS.read_bytes())
    if transition(doc) is None:
        return False
    require(re.fullmatch("[0-9a-f]{40}", base), "missing host predecessor")
    previous = json.loads(subprocess.check_output(["git", "show", base + ":" + str(HOSTS)]))
    return previous != doc


def transition(doc):
    require(set(doc) == {"schema", "generation", "transition"} and
            doc["schema"] == "fugue.edge-host-fleet/v1" and type(doc["generation"]) is int and
            0 < doc["generation"] < 2**53, "invalid host declaration")
    intent = doc["transition"]
    if intent is None:
        return None
    fields = {"machine", "role", "action"}
    require(intent["action"] in ACTIONS and intent["role"] in ("dns", "edge") and
            re.fullmatch("[a-z0-9][a-z0-9_-]{0,62}", intent["machine"]), "invalid host identity or operation")
    if intent["action"] in TRAFFIC or intent["action"] == "start-worker":
        require(intent.get("engine") == "worker", "cluster handoff requires the compatibility Worker")
    if intent["action"] in STANDALONE:
        fields.update(("detachment", "fence"))
        require(re.fullmatch("[0-9a-f]{40}", intent["detachment"]) and DIGEST.fullmatch(intent["fence"]),
                "signed detachment required")
    if intent["action"] in TRAFFIC | STANDALONE or intent["action"] in ("inspect-inputs", "inspect-exit", "stage"):
        if "platform" in intent:
            fields.add("platform")
            tls = intent["platform"]
            require(set(tls) == {"source", "certificate"} and DIGEST.fullmatch(tls["certificate"]) and
                    (tls["source"] == "selected" or re.fullmatch("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", tls["source"])),
                    "invalid platform certificate selection")
        fields.update(("nodeUID", "bootHash", "manager", "listen", "core_ip", "gateway", "engine", "generation",
                       "revision", "manifest", "archive"))
        from scripts.edge_host_enrollment import proof_identity
        fields.update(proof_identity(intent))
        require(intent["role"] == "edge" and intent["engine"] in ("worker", "haproxy") and
                type(intent["generation"]) is int and 0 < intent["generation"] < 2**53 and
                all(DIGEST.fullmatch(intent[k]) for k in ("gateway", "archive", "manifest", "manager", "bootHash"))
                and re.fullmatch("[0-9a-f]{40}", intent["revision"]), "invalid package or host inputs")
    if intent["action"] == "apply":
        fields.update(("revision", "engine", "generation", "manifest", "configuration", "predecessor"))
        engines = ("worker", "haproxy", "off") if intent["role"] == "edge" else ("dns", "off")
        require(intent["engine"] in engines and type(intent["generation"]) is int and
                0 < intent["generation"] < 2**53 and re.fullmatch("[0-9a-f]{40}", intent["revision"]) and
                all(DIGEST.fullmatch(intent[k]) for k in ("manifest", "configuration", "predecessor")),
                "invalid host generation")
    if intent["action"] in ("confirm", "restore", "restore-host"):
        fields.update(("transaction", "observation"))
        require(all(DIGEST.fullmatch(intent[k]) for k in ("transaction", "observation")),
                "missing independent host observation")
    require(set(intent) == fields, "unexpected host directive fields")
    return intent


def checked_observation(observe, send):
    v = send(observe)
    require(v["live"]["machine"] == observe["machine"] and v["live"]["role"] == observe["role"] and
            v["live"]["boot"] and DIGEST.fullmatch(v["digest"]), "unexpected manager observation")
    return v


def execute(intent, signed, rows, send, record):
    """One approved step per changed main declaration. No automatic replay."""
    action = intent["action"]
    observe = {"machine": intent["machine"], "role": intent["role"], "action": "observe"}
    same = [row for row in rows if row["machine"] == intent["machine"]]
    require(len(same) <= 1, "ambiguous cluster enrollment")
    if same and action != "observe":
        row = same[0]
        require(row["state"] not in ("mixed", "unknown", "held"), "cluster inventory blocks handoff")
        if action == "apply" and intent["role"] == "edge":
            require(row["state"] == "candidate" and not row["dependencies"], "dependent consumers remain")
    before = checked_observation(observe, send)
    record("before", before)
    if action == "observe":
        return
    if action == "apply":
        require(before["digest"] == intent["predecessor"] and signed["action"] == action and
                all(signed["release"].get(k) == v for k, v in intent.items() if k != "action"),
                "unexpected release or stale receiver")
        plan = send({**signed, **observe, "action": "plan"})
        require(plan["before"] == before["live"] and DIGEST.fullmatch(plan["transaction"]),
                "manager predecessor changed")
        record("plan", plan)
        tx = plan["transaction"]
        operation = "apply"
    else:
        tx = intent["transaction"]
        require(before["digest"] == intent["observation"] and before.get("transaction") == tx and
                signed["action"] == "resolve" and all(signed["evidence"].get(k) == intent[k]
                for k in ("action", "observation", "transaction")), "external observation mismatch")
        operation = "resolve"
    # On timeout the result is unknown. Read ownership exactly once, archive
    # the outcome and stop. The next step needs a new declaration.
    try:
        result = send({**signed, **observe, "action": operation})
        require(result.get("transaction") == tx, "wrong transaction receipt")
    finally:
        after = checked_observation(observe, send)
        record("after", after)
    require(after.get("transaction") == tx, "handoff not observed")
    if action == "apply":
        require(after["state"] == "awaiting_external_proof" and after["live"]["current"] == plan["after"],
                "new generation not observed, retain withdrawal")
    if action == "restore":
        require(after["state"] == "restored", "restored listener not observed")
    if action == "confirm":
        require(after["state"] in ("committed", "restored") and after["digest"] == before["digest"],
                "confirmation did not cover current listener")
