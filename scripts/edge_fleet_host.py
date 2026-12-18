"""Observe host migration dependencies without granting any mutation authority."""
from collections import Counter
import hashlib
import json
import re
from pathlib import Path
import subprocess

from scripts.edge_fleet import POLICY, node_key, participation, require

CLUSTER_ROLES = ("app-runtime", "builder", "internal-maintenance", "storage", "control-plane")
EDGE_CONTAINERS = {"edge", "caddy", "http3", "edge-front", "image-cache", "edge-image-gc"}
DNS_CONTAINERS = {"dns", "fugue-dns"}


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
        return {**result, "state": "held", "next": "observe_after_recovery"}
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
                pins.add("ssh_handoff")
            elif name in ("edge-control", "edge-origin-relay", "origin-relay"):
                mixed.append(name)
            else:
                counts["other"] += 1
                pins.add("unclassified_workload")
    result.update(pods=len(footprint), components=dict(counts),
                  podDigest=hashlib.sha256(json.dumps(sorted(footprint)).encode()).hexdigest(),
                  clusterRoles=sorted(set(mixed)))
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
ACTIONS = {"observe", "stage", "apply", "confirm", "restore"}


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
    if intent["action"] in ("stage", "apply"):
        fields.update(("revision", "engine", "generation", "manifest", "configuration", "predecessor"))
        engines = ("worker", "haproxy", "off") if intent["role"] == "edge" else ("dns", "off")
        require(intent["engine"] in engines and type(intent["generation"]) is int and
                0 < intent["generation"] < 2**53 and re.fullmatch("[0-9a-f]{40}", intent["revision"]) and
                all(DIGEST.fullmatch(intent[k]) for k in ("manifest", "configuration", "predecessor")),
                "invalid host generation")
    if intent["action"] in ("confirm", "restore"):
        fields.update(("transaction", "observation"))
        require(all(DIGEST.fullmatch(intent[k]) for k in ("transaction", "observation")),
                "missing independent host observation")
    require(set(intent) == fields, "unexpected host directive fields")
    return intent


def manager(command):
    # No shell interpolation, host key enrollment, caller-selected account,
    # alternate executable, port forwarding, image transfer or second attempt.
    alias = "fugue-host-" + command["machine"]
    argv = ["ssh", "-F", "/etc/fugue-edge-fleet/ssh_config", "-T", "-oBatchMode=yes",
            "-oStrictHostKeyChecking=yes", "-oForwardAgent=no", "-oClearAllForwardings=yes",
            "-oConnectTimeout=10", "-oConnectionAttempts=1", "--", alias, "/usr/libexec/fugue-edge-host", "fleet"]
    proc = subprocess.run(argv, input=json.dumps(command).encode(), stdout=subprocess.PIPE,
                          stderr=subprocess.DEVNULL, check=True, timeout=155)
    return json.loads(proc.stdout)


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
    if action == "stage":
        # Staging checks enrollment and digests only. Public ports can still
        # belong to the predecessor and only a later operation can move them.
        require(signed["action"] == "stage" and all(signed["release"].get(k) == v
                for k, v in intent.items() if k != "action"), "wrong staged version")
        result = send({**signed, **observe, "action": "stage"})
        require(result == {"staged": intent["manifest"]}, "staged package does not match")
        record("staged", result)
        return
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


def reconcile(work, inventory, base, head, write):
    doc = json.loads(HOSTS.read_text())
    intent = transition(doc)
    if intent is None:
        return False
    require(re.fullmatch("[a-f0-9]{40}", base) and re.fullmatch("[a-f0-9]{40}", head), "missing push range")
    previous = json.loads(subprocess.check_output(["git", "show", base + ":" + str(HOSTS)]))
    if previous == doc:
        return False
    require(doc["generation"] == previous["generation"] + 1, "stale host declaration")
    # The trusted release issuer supplies a short-lived signature and real
    # drain data after checkout. Never store private input in Actions artifacts.
    delivery = {}
    if intent["action"] != "observe":
        authorization = Path("/run/fugue-edge-fleet") / (head + ".json")
        delivery = json.loads(authorization.read_bytes())
        require(delivery.get("machine") == intent["machine"] and delivery.get("role") == intent["role"],
                "wrong host endorsement")
    execute(intent, delivery, inventory["nodes"], manager,
            lambda part, obj: write(work / ("host-" + part + ".json"), obj))
    return True
