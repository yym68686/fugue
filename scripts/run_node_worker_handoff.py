"""Run one declared node Worker handoff via the installed Release Guardian."""
import argparse
import copy
from contextlib import ExitStack, contextmanager
import hashlib
import http.client
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import time

from scripts import front_connection_witness as connection
from scripts import edge_node_participation as participation
from scripts import node_worker_handoff as handoff
from scripts import observe_front_candidate as front
from scripts import reconcile_front_probe_transport as kube
from scripts import retire_front_hostport as parking
from scripts import stage_front_serving_transport as stage

GUARDIAN = "/usr/local/bin/fugue-release-guardian"
NO_SUBMISSION = {"phase": "not_found", "journal_digest": ""}
NATIVE = "/usr/local/bin/fugue-edge-front-cas"
STATE = "/var/lib/fugue-edge-front/activation.json"
NAME = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
SHA = re.compile(r"[0-9a-f]{40}")
DIGEST = re.compile(r"sha256:[0-9a-f]{64}")
UID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")


def require(ok, reason):
    if not ok:
        raise ValueError(reason)


def fields(obj, names):
    require(isinstance(obj, dict) and set(obj) == set(names.split()), "unexpected fields in node Worker declaration")


def matches(pattern, value):
    return isinstance(value, str) and pattern.fullmatch(value) is not None


@contextmanager
def rearm_leases(helper, component, group, *, wait_seconds=240):
    """Retry only contention, dropping partial ownership between attempts."""
    deadline = time.monotonic() + wait_seconds
    declarations = (
        ("fugue-production-" + component,
         {"app.kubernetes.io/managed-by": "fugue-declarative-release", "fugue.pro/component": component}, 900),
        ("fugue-authority-" + group,
         {"app.kubernetes.io/managed-by": "fugue-release-guardian", "fugue.pro/group": group}, 120),
    )
    while True:
        with ExitStack() as stack:
            locks = []
            try:
                for name, labels, ttl in declarations:
                    lock = helper.lock(name, labels, ttl)
                    locks.append(lock)
                    stack.callback(helper.unlock, lock)
            except parking.LeaseBusy as err:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise ValueError(f"candidate rearm timed out waiting for {err}") from err
            else:
                yield locks
                return
        time.sleep(min(left, 3))


def validate(config):
    fields(config, "schema namespace group node nodeUID front guardian candidate expected probe"
           + (" peers" if isinstance(config, dict) and "peers" in config else "")
           + (" probeIngress" if isinstance(config, dict) and "probeIngress" in config else "")
           + (" drainMode" if isinstance(config, dict) and "drainMode" in config else "")
           + (" verifyDrain" if isinstance(config, dict) and "verifyDrain" in config else "")
           + (" frontDiagnostic" if isinstance(config, dict) and "frontDiagnostic" in config else "")
           + (" fixedRotation" if isinstance(config, dict) and "fixedRotation" in config else "")
           + (" overlapPredecessor" if isinstance(config, dict) and "overlapPredecessor" in config else "")
           + (" retirement" if isinstance(config, dict) and "retirement" in config else "")
           + (" rearm" if isinstance(config, dict) and "rearm" in config else "")
           + (" evidenceProtocol" if isinstance(config, dict) and "evidenceProtocol" in config else ""))
    require("drainMode" not in config or (config["drainMode"] == "natural" and config.get("evidenceProtocol") == "independent_canary_v1"),
            "natural drain requires the independent retained-predecessor protocol")
    require("verifyDrain" not in config or (config["verifyDrain"] is True and "probeIngress" in config),
            "drain evidence requires an explicit independent probe ingress")
    require(config["schema"] == "fugue.node-worker-handoff/v1"
            and all(matches(NAME, config[k]) for k in ("namespace", "group", "node"))
            and matches(UID, config["nodeUID"]), "exact named node Worker handoff required")
    public, guardian, candidate = (config[k] for k in ("front", "guardian", "candidate"))
    fields(public, "service uid generation address source imageDigest")
    if "frontDiagnostic" in config:
        from scripts.prepare_observation_worker_diagnostic_wiring import DNS_NAME, PINNED_IMAGE

        diagnostic = config["frontDiagnostic"]
        fields(diagnostic, "renewerImage trustConfigMap")
        require(matches(PINNED_IMAGE, diagnostic["renewerImage"]) and matches(DNS_NAME, diagnostic["trustConfigMap"]),
                "diagnostic Front must pin the exact renewal image and trust ConfigMap")
    fields(guardian, "deployment source imageDigest" + (" proberDeployment" if "proberDeployment" in guardian else ""))
    if "proberDeployment" in guardian:
        require(config.get("evidenceProtocol") == "independent_canary_v1" and matches(NAME, guardian["proberDeployment"])
                and guardian["proberDeployment"] != guardian["deployment"], "independent canary Deployment required")
    fixed = isinstance(candidate, dict) and "daemonSet" in candidate
    fields(candidate, ("daemonSet" if fixed else "deployment") + " component source imageDigest slot bundleGeneration releaseDigest")
    require(not fixed or "probeIngress" in config, "fixed Worker handoff requires the independent probe transport")
    if "evidenceProtocol" in config:
        require(config["evidenceProtocol"] == "independent_canary_v1" and fixed and config.get("verifyDrain") is True
                and not ({"retirement", "rearm", "peers"} & set(config)),
                "independent canary handoff requires fixed local transport, drain and retained predecessor; no peer overrides")
    require("fixedRotation" not in config or (config["fixedRotation"] is True and fixed and config.get("verifyDrain") is True),
            "fixed rotation requires a fixed Worker and retained-connection drain evidence")
    require("overlapPredecessor" not in config or (config["overlapPredecessor"] is True
            and config.get("evidenceProtocol") == "independent_canary_v1" and not config.get("fixedRotation")),
            "an overlap predecessor requires an independent handoff to a fixed listener with retention")
    if "retirement" in config:
        retirement = config["retirement"]
        fields(retirement, "daemonSet uid generation witness")
        require(config.get("verifyDrain") is True and matches(NAME, retirement["daemonSet"])
                and (not fixed or retirement["daemonSet"] != candidate["daemonSet"]) and matches(UID, retirement["uid"])
                and type(retirement["generation"]) is int and retirement["generation"] > 0
                and retirement["witness"] in ("empty", "deadline", "background"),
                "retirement must pin the exact old Worker controller and witness")
    if "rearm" in config:
        fields(config["rearm"], "journalDigest")
        require(fixed and "retirement" in config and matches(DIGEST, config["rearm"]["journalDigest"]),
                "candidate rearm must pin the prior retirement receipt and a new node-local handoff")
    addr = ipaddress.ip_address(public["address"])
    require(addr.version == 4 and addr.is_global and public["address"] == str(addr)
            and matches(NAME, public["service"]) and matches(UID, public["uid"])
            and type(public["generation"]) is int and public["generation"] > 0, "exact serving Front Service is required")
    for actor in (public, guardian, candidate):
        require(matches(SHA, actor["source"]) and matches(DIGEST, actor["imageDigest"]), "actor must pin immutable source and image")
    if "probeIngress" in config:
        ingress = config["probeIngress"]
        fields(ingress, "service uid generation port")
        require(matches(NAME, ingress["service"]) and matches(UID, ingress["uid"])
                and ingress["service"] != public["service"] and ingress["uid"] != public["uid"]
                and type(ingress["generation"]) is int and ingress["generation"] > 0
                and type(ingress["port"]) is int and ingress["port"] == 15443,
                "exact independently selected Front probe transport required")
    require(matches(NAME, guardian["deployment"]) and matches(NAME, candidate["daemonSet" if fixed else "deployment"])
            and matches(NAME, candidate["component"])
            and matches(DIGEST, candidate["releaseDigest"]) and candidate["slot"] in ("a", "b")
            and matches(re.compile(r"[a-zA-Z0-9_.:-]{1,253}"), candidate["bundleGeneration"]),
            "independently monitored candidate is required")
    before = config["expected"]
    base_keys = set("schema edge_group_id generation active_slot bundle_generation worker_source_commit worker_image_digest authority operation updated_at reason".split())
    require(isinstance(before, dict) and base_keys <= set(before)
            and set(before) <= base_keys | {"previous_slot", "rollback_of_generation"}
            and before.get("schema") == "edge-front-group-activation/v1" and before["edge_group_id"] == config["group"]
            and before["authority"] == "edge-control" and before["active_slot"] in ("a", "b")
            and before["active_slot"] != candidate["slot"] and type(before["generation"]) is int and before["generation"] > 0
            and matches(SHA, before["worker_source_commit"]) and matches(DIGEST, before["worker_image_digest"]),
            "declaration must pin the exact predecessor state, not a group-level version")
    front.timestamp(before["updated_at"])
    probe = config["probe"]
    fields(probe, "host path" + (" bodyDigest" if "bodyDigest" in probe else ""))
    require(matches(re.compile(r"[a-z0-9][a-z0-9.-]{0,251}[a-z0-9]"), probe["host"])
            and matches(re.compile(r"/[^\s?#]{0,510}"), probe["path"])
            and ("bodyDigest" not in probe or matches(DIGEST, probe["bodyDigest"]))
            and (not config.get("verifyDrain") or "bodyDigest" in probe), "invalid TLS canary")
    require(isinstance(config.get("peers", []), list) and len(config.get("peers", [])) <= 12, "invalid legacy peer pins")
    nodes, services = {config["node"]}, {public["service"]}
    for peer in config.get("peers", []):
        fields(peer, "node service uid")
        require(matches(NAME, peer["node"]) and matches(NAME, peer["service"]) and matches(UID, peer["uid"])
                and peer["node"] not in nodes and peer["service"] not in services, "peer roster is not exact and unique")
        nodes.add(peer["node"])
        services.add(peer["service"])
    return config


def sha(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def one(items, description):
    require(len(items) == 1, f"{description}: expected one object, found {len(items)}")
    return items[0]


def list_items(response):
    require(not response["metadata"].get("continue"), "Kubernetes inventory incomplete")
    return response["items"]


def peer_serving_identity(namespace, pod, *, physical=False):
    # The peer is not a CAS participant. Read the live serving identity
    # without a kubelet exec (which uses a distinct streaming transport).
    name = pod["metadata"]["name"]
    endpoint = "healthz" if physical else "readyz"
    health = front.read("get", "--raw", f"/api/v1/namespaces/{namespace}/pods/{name}:7831/proxy/{endpoint}")
    require(health.get("status") == "ok" and health.get("route_authority") == "edge-control"
            and health.get("active_slot") in ("a", "b")
            and type(health.get("activation_generation")) is int and health["activation_generation"] > 0
            and matches(re.compile(r"[a-zA-Z0-9_.:-]{1,253}"), health.get("bundle_generation"))
            and matches(SHA, health.get("worker_source_commit")) and matches(DIGEST, health.get("worker_image_digest")),
            f"peer Front {name} did not report a valid serving Worker identity")
    keys = ("active_slot", "activation_generation", "bundle_generation", "worker_source_commit",
            "worker_image_digest", "route_authority")
    return {k: health[k] for k in (*keys, "https_target") if k in health}


def process(pod, name):
    spec = one([c for c in pod["spec"]["containers"] if c["name"] == name], name + " spec")
    runtime = one([c for c in pod["status"]["containerStatuses"] if c["name"] == name], name + " runtime")
    meta = pod["metadata"]
    require(meta.get("uid") and not meta.get("deletionTimestamp") and pod["status"]["phase"] == "Running"
            and runtime.get("containerID") and runtime.get("imageID") and runtime.get("state", {}).get("running", {}).get("startedAt"),
            f"{meta['name']}: {name} process is not pinned and running")
    return {"image": spec["image"], "runtime_image": runtime["imageID"], "id": runtime["containerID"],
            "started_at": runtime["state"]["running"]["startedAt"], "restarts": runtime["restartCount"], "ready": runtime["ready"]}


def pin_image(pod, container, source, digest):
    proc = process(pod, container)
    require(proc["ready"] is True and proc["image"].endswith("@" + digest) and proc["runtime_image"].endswith("@" + digest)
            and pod["metadata"].get("annotations", {}).get("fugue.pro/source-commit") == source,
            f"{container} is not running its pinned ready release")
    return proc


def worker_process_digest(edge_id, caddy_id):
    return sha(("fugue-node-worker-process/v1\n" + edge_id + "\n" + caddy_id).encode())


def worker_process(pod):
    return worker_process_digest(process(pod, "edge")["id"], process(pod, "caddy")["id"])


def predecessor_port(config, slot):
    if config.get("overlapPredecessor"):
        return 38443
    return 18443 if slot == "a" else 28443


def serving_predecessor(config, selected, expected):
    port = predecessor_port(config, expected["active_slot"])
    if config.get("overlapPredecessor"):
        live = peer_serving_identity(config["namespace"], selected, physical=True)
        require(live == {"active_slot": expected["active_slot"], "activation_generation": expected["generation"],
                         "bundle_generation": expected["bundle_generation"], "worker_source_commit": expected["worker_source_commit"],
                         "worker_image_digest": expected["worker_image_digest"], "route_authority": expected["authority"],
                         "https_target": handoff.socket_target(config["front"]["address"], port)},
                "selected Front does not serve the declared overlap predecessor")
    return port


def peer_selected_worker(cluster, workers, serving):
    # A peer may already have retired its inactive slot. Require the exact
    # serving listener, and let the full peer snapshot fence all other Pods
    # that actually exist instead of requiring a standby to be installed.
    slot = serving["active_slot"]
    fixed_port = 18443 if slot == "a" else 28443
    host, _, port = serving.get("https_target", "").rpartition(":")
    require(not port or port in (str(fixed_port), "38443"), "peer Front selects an unknown Worker listener")
    pod = cluster.worker_at(workers, int(port) if port else fixed_port)
    if port == "38443":
        require(host.strip("[]") in (pod["status"].get("hostIP"), pod["status"].get("podIP")),
                "peer Front selects a foreign overlap listener")
    require(pod["metadata"].get("labels", {}).get("fugue.io/edge-slot") == slot,
            "peer serving listener does not own the reported slot")
    pin_image(pod, "edge", serving["worker_source_commit"], serving["worker_image_digest"])
    caddy = process(pod, "caddy")
    require(caddy["ready"] is True, "peer serving listener is not ready")
    return obj_uid(pod)


def candidate_wire(declared):
    # ActivationRepairRelease uses Go's field names on the wire; the
    # activation record itself uses explicit snake_case JSON tags.
    return {"Slot": declared["slot"], "BundleGeneration": declared["bundleGeneration"],
            "WorkerSourceCommit": declared["source"], "WorkerImageDigest": declared["imageDigest"]}


def obj_uid(obj):
    return obj["metadata"]["uid"]


def controller(obj):
    return one([r for r in obj["metadata"].get("ownerReferences", []) if r.get("controller") is True], "controller owner")


def peer_template(owner, config, journal, rearm_decision=None):
    """Ignore only this journal's target exclusion, never peer placement or images."""
    template = owner["spec"]["template"]
    if rearm_decision is not None and obj_uid(owner) == rearm_decision["plan"]["daemonset_uid"]:
        _, template = candidate_rearm_template(owner, config, rearm_decision)
    retire = config.get("retirement")
    if not retire or not journal or obj_uid(owner) != retire["uid"]:
        return template
    node = config["node"]
    key = "fugue.pro/worker-retired-" + hashlib.sha256(node.encode()).hexdigest()[:20]
    wire = owner["metadata"].get("annotations", {}).get(key)
    if wire is None:
        return template
    decision = json.loads(wire)
    require(decision.get("node") == node and decision.get("worker_uid") == journal["predecessor_worker_uid"]
            and decision.get("plan", {}).get("journal_digest") == journal["digest"]
            and owner["metadata"]["generation"] == retire["generation"] + 1,
            "unexpected mutation of the old Worker controller")
    return remove_target_exclusion(template, node)


def candidate_rearm_template(owner, config, decision):
    """Verify the same physical exclusion before/after one target-only rearm."""
    node, can = config["node"], config["candidate"]
    digest, plan = config["rearm"]["journalDigest"], decision["plan"]
    suffix = hashlib.sha256(node.encode()).hexdigest()[:20]
    parked_key, enabled_key = "fugue.pro/worker-retired-" + suffix, "fugue.pro/worker-rearmed-" + suffix
    m, spec = owner["metadata"], owner["spec"]
    template = spec["template"]
    edge = one([c for c in template["spec"]["containers"] if c["name"] == "edge"], "candidate Worker edge")
    require(m.get("name") == can["daemonSet"] and obj_uid(owner) == plan["daemonset_uid"] and not m.get("deletionTimestamp")
            and spec["updateStrategy"]["type"] == "OnDelete"
            and template["metadata"].get("labels", {}).get("fugue.io/edge-slot") == can["slot"]
            and template["metadata"].get("labels", {}).get("fugue.io/edge-group-id") == config["group"]
            and template["metadata"].get("annotations", {}).get("fugue.pro/source-commit") == can["source"]
            and edge["image"].endswith("@" + can["imageDigest"]), "rearm would schedule an unpinned candidate")
    annotations = dict(m["annotations"])
    if parked_key not in annotations:
        terms = template["spec"].get("affinity", {}).get("nodeAffinity", {}).get("requiredDuringSchedulingIgnoredDuringExecution", {}).get("nodeSelectorTerms", [])
        require(m["generation"] >= plan["generation"] + 2 and annotations.get(enabled_key) == digest
                and not any(f.get("key") == "metadata.name" and f.get("operator") == "NotIn" and node in f.get("values", [])
                            for t in terms for f in t.get("matchFields", [])),
                "candidate exclusion disappeared outside the exact rearm")
        return None, template
    # A different physical node can have retired from this same DaemonSet
    # since our receipt. Ownership is the exact target decision and predicate,
    # not a DaemonSet generation that includes every peer's scheduling state.
    require(m["generation"] >= plan["generation"] + 1 and json.loads(annotations[parked_key]) == decision,
            "candidate retirement no longer matches the live exclusion")
    del annotations[parked_key]
    annotations[enabled_key] = digest
    return annotations, remove_target_exclusion(template, node)


def remove_target_exclusion(template, node):
    template = copy.deepcopy(template)
    spec = template["spec"]
    affinity = spec["affinity"]
    node_affinity = affinity["nodeAffinity"]
    terms = node_affinity["requiredDuringSchedulingIgnoredDuringExecution"]["nodeSelectorTerms"]
    require(bool(terms), "old Worker controller lacks the exact node exclusion")
    expected = {"key": "metadata.name", "operator": "NotIn", "values": [node]}
    for t in terms:
        require(t.get("matchFields", []).count(expected) == 1, "node exclusion changed peer placement")
        t["matchFields"].remove(expected)
        if not t["matchFields"]:
            del t["matchFields"]
    if terms == [{}]:
        del node_affinity["requiredDuringSchedulingIgnoredDuringExecution"]
    else:
        require(all(terms), "node exclusion changed another choice")
    if not node_affinity:
        del affinity["nodeAffinity"]
    if not affinity:
        del spec["affinity"]
    return template


def verify_rearm_write(before, after, template, annotations):
    generation = before["metadata"]["generation"] + 1
    actual = dict(after["metadata"]["annotations"])
    expected = dict(annotations)
    # Kubernetes' DaemonSet update strategy rewrites this annotation.
    key = "deprecated.daemonset.template.generation"
    if actual.get(key) == str(generation):
        actual.pop(key)
        expected.pop(key, None)
    require(obj_uid(after) == obj_uid(before) and after["spec"]["template"] == template
            and after["metadata"]["generation"] == generation and actual == expected,
            "candidate scheduling did not converge to the exact rearm")


class GuardianCommandError(ValueError):
    """The exec channel returned no successful Guardian reply."""


def drain_projection(obj, namespace, recipient):
    name = front.node_worker_drain_name(recipient["group"], recipient["node"])
    if obj is None:
        return None
    meta = obj["metadata"]
    labels = meta.get("labels", {})
    require(meta["name"] == name and meta["namespace"] == namespace and meta.get("uid")
            and meta.get("resourceVersion") and not meta.get("deletionTimestamp")
            and labels.get("app.kubernetes.io/managed-by") == "fugue-release-guardian"
            and labels.get("fugue.pro/authority-store") == "true"
            and labels.get("fugue.pro/authority-kind") == "node-worker-drain"
            and labels.get("fugue.pro/group") == recipient["group"]
            and meta.get("annotations", {}).get("fugue.io/edge-node") == recipient["node"]
            and not obj.get("binaryData") and set(obj.get("data", {})) == {"grant.json"},
            "unexpected Guardian Worker drain projection metadata")
    return json.loads(obj["data"]["grant.json"])

def read_drain_metrics(selected):
    client = http.client.HTTPConnection(selected["status"]["podIP"], 7831, timeout=5)
    try:
        client.request("GET", "/metrics")
        response = client.getresponse()
        raw = response.read((1 << 20) + 1)
        require(response.status == 200 and len(raw) <= 1 << 20, "Front Worker drain metrics unavailable")
    finally:
        client.close()
    values = {}
    for key, value in re.findall(rb"^fugue_edge_front_worker_drain_([a-z_]+) ([0-9]+)$", raw, re.MULTILINE):
        name = key.decode("ascii")
        require(name not in values, "duplicate Front Worker drain metric")
        values[name] = int(value)
    return values


def require_worker_release_node(config, node):
    # A Ready node may still be held for maintenance or recovery. Only
    # Guardian can authorize the write after rechecking the live policy.
    meta = node["metadata"]
    labels = meta.get("labels", {})
    require(meta.get("name") == config["node"] and obj_uid(node) == config["nodeUID"] and
            labels.get("fugue.io/edge-group-id") == config["group"] and labels.get("fugue.io/role.edge") == "true",
            "target Node does not match the declared identity")
    require(participation.ANNOTATION not in meta.get("annotations", {}),
            "target Node has an Edge release hold")
    require(not meta.get("deletionTimestamp") and not node.get("spec", {}).get("unschedulable") and
            labels.get("fugue.io/schedulable") != "false" and labels.get("fugue.io/edge-enrollment-phase") != "preparing"
            and participation.node_ready(node), "target Node is unavailable")


def require_drain_mode(config, selected, container):
    declared = config.get("drainMode")
    modes = [entry.get("value") for entry in container["env"] if entry["name"] == "FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE"]
    require(modes == ([declared] if declared else []), "selected Front drain mode differs from the handoff")
    if config.get("verifyDrain") and not declared:
        metrics = read_drain_metrics(selected)
        require(metrics.get("capability") == 1 and "natural" not in metrics,
                "selected Front did not prove bounded drain support")
    if declared == "natural":
        metrics = read_drain_metrics(selected)
        require(metrics.get("capability") == 1 and metrics.get("natural") == 1,
                "selected Front did not prove natural drain support")


class ActiveCluster:
    def __init__(self, config):
        self.config, self.ns = config, config["namespace"]
        self.profile = {k: config[k] for k in ("namespace", "node", "group")}
        self.profile["activationPath"] = STATE
        self.participation_policy = None
        self.rearm_decision = None

    def roster(self):
        cfg = self.config
        roster = participation.items(front.read("get", "nodes", "-l", "fugue.io/edge-group-id=" + cfg["group"] + ",fugue.io/role.edge=true", "-o", "json"), 64)
        members = {}
        for node in roster:
            m = node["metadata"]
            labels = m.get("labels", {})
            require(m.get("name") and m["name"] not in members and obj_uid(node) and not m.get("deletionTimestamp")
                    and labels.get("fugue.io/edge-group-id") == cfg["group"] and labels.get("fugue.io/role.edge") == "true",
                    "ambiguous physical Edge membership")
            members[m["name"]] = node
        require(cfg["node"] in members and obj_uid(members[cfg["node"]]) == cfg["nodeUID"],
                "pilot Node UID changed")
        require({p["node"] for p in cfg.get("peers", [])} <= set(members),
                "a declared legacy peer no longer belongs to the physical group")
        return members

    def get(self, kind, name):
        return front.read("get", kind, name, "-n", self.ns, "-o", "json")

    def pods(self, selector=None, node=None):
        args = ["-l", ",".join(k + "=" + v for k, v in sorted(selector.items()))] if selector else []
        if node:
            args.extend(["--field-selector", "spec.nodeName=" + node])
        return list_items(front.read("get", "pods", "-n", self.ns, *args, "-o", "json"))

    def read_service(self, declared):
        svc = self.get("service", declared["service"])
        meta, spec = svc["metadata"], svc["spec"]
        ann = meta.get("annotations", {})
        require(obj_uid(svc) == declared["uid"] and not meta.get("deletionTimestamp") and spec.get("selector")
                and meta.get("labels", {}).get("app.kubernetes.io/managed-by") == stage.MANAGER
                and ann.get("transport.fugue.dev/phase") == "serving"
                and spec["type"] == "ClusterIP" and spec.get("externalTrafficPolicy") == "Local"
                and len(spec.get("externalIPs", [])) == 1 and not spec.get("publishNotReadyAddresses", False),
                "foreign or drifted serving Front Service")
        if "generation" in declared:
            require(ann.get(stage.GENERATION) == str(declared["generation"]) and spec["externalIPs"] == [declared["address"]]
                    and ann.get(stage.DIGEST) == kube.digest(kube.service_projection(spec))
                    and spec["selector"].get("fugue.io/edge-node") == declared["node"],
                    "target Front Service is not on the declared serving generation and node")
        return svc

    def service_front(self, svc, node, *, probe=False):
        name = svc["metadata"]["name"]
        selected = one(self.pods(svc["spec"]["selector"]), "complete Service selector")
        require(selected["spec"]["nodeName"] == node, "Service selected a different node")
        address = stage.selected_endpoint_witness(self.profile, {"name": name}, {"node": node}, selected, svc, probe=probe)
        return selected, address

    def require_probe_ingress(self, expected, public, selected):
        svc = self.get("service", expected["service"])
        meta, spec = svc["metadata"], svc["spec"]
        ann = meta.get("annotations", {})
        projected = kube.service_projection(spec, probe=True)
        require(obj_uid(svc) == expected["uid"] and not meta.get("deletionTimestamp")
                and meta.get("labels", {}).get("app.kubernetes.io/managed-by") == kube.MANAGER
                and ann.get(kube.FOLLOWS_SERVING) == obj_uid(public)
                and ann.get(kube.GENERATION) == str(expected["generation"])
                and ann.get(kube.DIGEST) == kube.digest(projected)
                and spec.get("selector") == public["spec"]["selector"] and spec.get("externalIPs") == public["spec"]["externalIPs"]
                and projected.get("ports") == [{"name": "https-probe", "protocol": "TCP", "port": expected["port"], "targetPort": 443}],
                "probe transport no longer follows the selected public Front")
        same, _ = self.service_front(svc, self.config["node"], probe=True)
        require(obj_uid(same) == obj_uid(selected), "probe transport picked a different Front process")

    def deployment_actor(self, declared, container):
        deployment = self.get("deployment", declared["deployment"])
        selector = deployment["spec"]["selector"]
        status = deployment["status"]
        require(not deployment["metadata"].get("deletionTimestamp") and not selector.get("matchExpressions")
                and selector.get("matchLabels") and deployment["spec"]["replicas"] == 1
                and status.get("observedGeneration") == deployment["metadata"]["generation"]
                and status.get("replicas") == status.get("readyReplicas") == status.get("updatedReplicas") == 1,
                f"{container} has not reached one current deployed replica")
        pod = one(self.pods(selector["matchLabels"]), f"{container} deployment selector")
        rs_ref = controller(pod)
        require(rs_ref["kind"] == "ReplicaSet", f"{container} actor is not Deployment-owned")
        rs = self.get("replicaset", rs_ref["name"])
        owner = controller(rs)
        require(obj_uid(rs) == rs_ref["uid"] and owner["kind"] == "Deployment"
                and owner["name"] == declared["deployment"] and owner["uid"] == obj_uid(deployment),
                f"{container} process lost its declared Deployment")
        pin_image(pod, container, declared["source"], declared["imageDigest"])
        return pod

    def worker_at(self, pods, port):
        return one([p for p in pods if p["status"]["phase"] not in ("Succeeded", "Failed")
                    and any(s.get("hostPort") == port and s.get("protocol", "TCP") == "TCP"
                            for c in p["spec"]["containers"] for s in c.get("ports", []))], f"registered host port {port}")

    def native(self, pod, argument, allow_missing=False):
        args = ["-n", self.ns, "exec", pod["metadata"]["name"], "-c", "edge-front", "--", NATIVE, argument]
        if allow_missing:
            run = subprocess.run(["kubectl", *args], capture_output=True, timeout=9)
            if run.returncode and b"ordinary Worker journal is unavailable" in run.stderr:
                return None
            require(run.returncode == 0, "selected Front native observation failed")
            raw = run.stdout
        else:
            raw = front.read_text(*args, activation_exec=True, timeout=9).encode()
        require(len(raw) <= 16 << 10, "selected Front native observation too large")
        return json.loads(raw)

    def candidate_retirement(self):
        """Read the immutable terminal evidence for this exact retired candidate."""
        c, can = self.config, self.config["candidate"]
        digest = c["rearm"]["journalDigest"]
        node = c["node"]
        record_name = "fugue-node-worker-retired-" + digest[7:39]
        record = self.get_config(record_name)
        require(record is not None and record.get("immutable") is True and not record.get("binaryData")
                and set(record.get("data", {})) == {"retired.json"}, "candidate has no immutable retirement receipt")
        meta = record["metadata"]
        require(meta.get("name") == record_name and meta.get("namespace") == self.ns and meta.get("uid")
                and meta.get("resourceVersion") and not meta.get("deletionTimestamp")
                and meta.get("labels", {}).get("app.kubernetes.io/managed-by") == "fugue-release-guardian"
                and meta.get("labels", {}).get("fugue.pro/group") == c["group"]
                and meta.get("labels", {}).get("fugue.pro/authority-kind") == "node-worker-retired",
                "candidate retirement receipt is not owned by Guardian")
        decision = json.loads(record["data"]["retired.json"])
        plan = decision.get("plan", {})
        require(decision.get("node") == node and plan.get("schema") == "edge-node-worker-retirement/v1"
                and plan.get("journal_digest") == digest and plan.get("daemonset") == can["daemonSet"]
                and matches(UID, plan.get("daemonset_uid")) and type(plan.get("generation")) is int and plan["generation"] > 0,
                "candidate retirement receipt is for a different node or controller")
        return decision

    def rearm_candidate(self, selected, guardian, expected):
        """Re-enable one parked listener only after its previous retirement completed."""
        c, can = self.config, self.config["candidate"]
        node, group = c["node"], c["group"]
        decision = self.candidate_retirement()
        require(decision == self.rearm_decision, "candidate retirement receipt changed since peer verification")
        plan = decision["plan"]
        require(self.exec_guardian(guardian, "node-worker-retirement-version", b"").strip() == b"edge-node-worker-retirement/v1",
                "cannot rearm without the installed retirement-capable Guardian")
        lease_helper = parking.Cluster(c)
        with rearm_leases(lease_helper, can["component"], group) as locks:
            lease_helper.no_worker_transaction()
            public = self.read_service(dict(c["front"], node=node))
            alive, _ = self.service_front(public, node)
            require(obj_uid(alive) == obj_uid(selected) and front.state(self.profile, alive) == expected,
                    "serving Front changed before candidate rearm")
            self.require_probe_ingress(c["probeIngress"], public, alive)
            ds = self.get("daemonset", can["daemonSet"])
            m = ds["metadata"]
            annotations, patched = candidate_rearm_template(ds, c, decision)
            if annotations is not None:
                ports = (18080, 18443) if can["slot"] == "a" else (28080, 28443)
                require(not any(s.get("hostPort") in ports for pod in self.pods(node=node)
                                if pod["status"]["phase"] not in ("Succeeded", "Failed")
                                for container in pod["spec"]["containers"] for s in container.get("ports", [])),
                        "candidate ports have a different owner")
                changes = [{"op": "test", "path": "/metadata/uid", "value": m["uid"]},
                           {"op": "test", "path": "/metadata/resourceVersion", "value": m["resourceVersion"]},
                           {"op": "replace", "path": "/metadata/annotations", "value": annotations},
                           {"op": "replace", "path": "/spec/template", "value": patched}]
                for lock in locks:
                    lease_helper.held(lock, renew=True)
                live = kube.kubectl("patch", "daemonset", can["daemonSet"], "-n", self.ns, "--type=json",
                                    "--patch-file", "-", "-o", "json", body=front.canonical(changes))
                verify_rearm_write(ds, live, patched, annotations)
        until = time.monotonic() + 115
        while time.monotonic() < until:
            local = [p for p in self.pods(node=node) if any(
                s.get("hostPort") == (18443 if can["slot"] == "a" else 28443)
                for ct in p["spec"]["containers"] for s in ct.get("ports", []))]
            if local:
                pod = one(local, "candidate HTTPS slot")
                owner = controller(pod)
                require(owner["kind"] == "DaemonSet" and owner["uid"] == plan["daemonset_uid"],
                        "rearmed candidate has a foreign controller")
                if any(r["type"] == "Ready" and r["status"] == "True" for r in pod["status"].get("conditions", ())):
                    return
            time.sleep(3)
        raise ValueError("rearmed candidate did not become Ready; serving pointer was not changed")

    def exact_actors(self):
        cfg = self.config
        if cfg.get("evidenceProtocol"):
            pilot = front.read("get", "node", cfg["node"], "-o", "json")
        else:
            pilot = self.roster()[cfg["node"]]
        require_worker_release_node(cfg, pilot)
        public = cfg["front"]
        svc = self.read_service(dict(public, node=cfg["node"]))
        selected, bound = self.service_front(svc, cfg["node"])
        if "probeIngress" in cfg:
            self.require_probe_ingress(cfg["probeIngress"], svc, selected)
        pin_image(selected, "edge-front", public["source"], public["imageDigest"])
        container = one([c for c in selected["spec"]["containers"] if c["name"] == "edge-front"], "Front container")
        validated = selected
        if "frontDiagnostic" in cfg:
            from scripts.observe_diagnostic_front import require_diagnostic_front

            validated, container = require_diagnostic_front(self.profile, selected, cfg["frontDiagnostic"])
        front.require_node_worker_mounts(self.profile, validated, container)
        require_drain_mode(cfg, selected, container)
        recipient = front.node_worker_recipient(self.profile, selected)
        expected = front.state(self.profile, selected)
        require(expected == cfg["expected"], "in-service Front does not match declared predecessor activation")
        if cfg.get("fixedRotation"):
            require(self.native(selected, "--worker-fixed-rotation") == expected,
                    "in-service Front cannot rotate its exact fixed Worker binding")
        guardian = self.deployment_actor(cfg["guardian"], "release-guardian")
        if "rearm" in cfg:
            self.rearm_candidate(selected, guardian, expected)
        local = self.pods(node=cfg["node"])
        prior_port = serving_predecessor(cfg, selected, expected)
        prior = self.worker_at(local, prior_port)
        pin_image(prior, "edge", expected["worker_source_commit"], expected["worker_image_digest"])
        if "retirement" in cfg:
            retire = cfg["retirement"]
            ds = self.get("daemonset", retire["daemonSet"])
            old_owner = controller(prior)
            require(old_owner["kind"] == "DaemonSet" and old_owner["name"] == retire["daemonSet"]
                    and old_owner["uid"] == obj_uid(ds) == retire["uid"] and ds["metadata"]["generation"] == retire["generation"]
                    and ds["spec"]["updateStrategy"]["type"] == "OnDelete", "retirement does not match the live old Worker controller")
        can = cfg["candidate"]
        if "daemonSet" in can:
            candidate = self.worker_at(local, 18443 if can["slot"] == "a" else 28443)
            pin_image(candidate, "edge", can["source"], can["imageDigest"])
            owner = controller(candidate)
            ds = self.get("daemonset", can["daemonSet"])
            require(owner["kind"] == "DaemonSet" and owner["name"] == can["daemonSet"] and owner["uid"] == obj_uid(ds)
                    and ds["spec"]["updateStrategy"]["type"] == "OnDelete",
                    "fixed Worker was not created by its declared OnDelete DaemonSet")
        else:
            candidate = self.deployment_actor(can, "edge")
            require(candidate["spec"]["nodeName"] == cfg["node"] and obj_uid(self.worker_at(local, 38443)) == obj_uid(candidate),
                    "independently monitored Worker is not the node's registered overlap process")
        journal = {"schema": "edge-node-worker-advance/v1", "recipient": recipient, "expected": expected,
                   "node_uid": cfg["nodeUID"], "service_uid": bound["service_uid"],
                   "predecessor_worker_uid": obj_uid(prior), "predecessor_process": worker_process(prior),
                   "candidate_worker_uid": obj_uid(candidate), "candidate_process": worker_process(candidate),
                   "candidate_component": can["component"], "release_digest": can["releaseDigest"],
                   "candidate": candidate_wire(can)}
        if "probeIngress" in cfg:
            journal["probe_service_uid"] = cfg["probeIngress"]["uid"]
        if "daemonSet" in can:
            journal["fixed_transport"] = True
        if cfg.get("fixedRotation"):
            journal["fixed_rotation"] = True
        if cfg.get("overlapPredecessor"):
            journal["overlap_predecessor"] = True
        return selected, guardian, journal

    def peer_snapshot(self):
        snapshots = {}
        roster = self.roster()
        pins = {peer["node"]: peer for peer in self.config.get("peers", [])}
        policy = self.participation_policy
        authorized = {m["node"]: m for m in policy["members"] if m["group"] == self.config["group"]} if policy else {}
        services = participation.serving_services(self.ns) if set(roster) - {self.config["node"]} else []
        for node, physical in sorted(roster.items()):
            if node == self.config["node"]:
                continue
            service = participation.node_service(services, node)
            peer = pins.get(node) if service is None else {
                "node": node, "service": service["metadata"]["name"], "uid": obj_uid(service),
                "generation": int(service["metadata"]["annotations"][stage.GENERATION]),
                "address": one(service["spec"]["externalIPs"], "peer public address"),
            }
            require(peer is not None, "peer has no unambiguous registered serving Front Service")
            svc = self.read_service(peer)
            excluded = participation.isolation(policy, authorized.get(node), physical, svc)
            if excluded is not None:
                snapshots[node] = excluded
                continue
            selected, endpoint = self.service_front(svc, node)
            related = [p for p in self.pods(node=node) if p["metadata"].get("labels", {}).get("fugue.io/edge-group-id") == self.config["group"]
                       and ({"edge", "caddy"} <= {c["name"] for c in p["spec"]["containers"]}
                            or "edge-front" in {c["name"] for c in p["spec"]["containers"]})]
            require(obj_uid(selected) in {obj_uid(p) for p in related}, "peer Front was absent from the group runtime")
            workers = [p for p in related if {"edge", "caddy"} <= {c["name"] for c in p["spec"]["containers"]}]
            serving = peer_serving_identity(self.ns, selected)
            selected_worker = peer_selected_worker(self, workers, serving)
            snapshot = {}
            for pod in related:
                r = controller(pod)
                require(r["kind"] in ("DaemonSet", "ReplicaSet"), "peer runtime lacks an exact declarative controller")
                owner = self.get(r["kind"].lower(), r["name"])
                require(obj_uid(owner) == r["uid"], "peer runtime controller UID changed")
                templates = {obj_uid(owner): kube.digest(peer_template(owner, self.config, getattr(self, "retirement_journal", None), self.rearm_decision))}
                if r["kind"] == "ReplicaSet":
                    ref = controller(owner)
                    require(ref["kind"] == "Deployment", "peer ReplicaSet lacks its parent Deployment")
                    deployment = self.get("deployment", ref["name"])
                    require(obj_uid(deployment) == ref["uid"], "peer Deployment UID changed")
                    templates[obj_uid(deployment)] = kube.digest(deployment["spec"]["template"])
                snapshot[obj_uid(pod)] = {"pod": pod["metadata"]["name"], "templates": templates,
                                          "processes": {c["name"]: process(pod, c["name"]) for c in pod["spec"]["containers"]}}
            snapshots[node] = {"node_uid": obj_uid(physical), "service": svc["spec"], "endpoint": endpoint,
                               "serving_identity": serving, "serving_worker_uid": selected_worker, "runtimes": snapshot}
        return snapshots

    def qualify_ingress(self, selected, guardian):
        cfg = self.config
        actor = cfg["guardian"]
        require(actor.get("proberDeployment"), "new independent claims require a pinned prober Deployment")
        prober = self.deployment_actor(dict(actor, deployment=actor["proberDeployment"]), "release-guardian")
        expected = dict(group=cfg["group"], node=cfg["node"], node_uid=cfg["nodeUID"], address=cfg["front"]["address"],
                        service_uid=cfg["front"]["uid"], probe_service_uid=cfg["probeIngress"]["uid"])
        for pod, role in ((guardian, "guardian"), (prober, "canary-prober")):
            container = one([item for item in pod["spec"]["containers"] if item["name"] == "release-guardian"], role)
            env = {item["name"]: item.get("value") for item in container["env"]}
            require(env.get("FUGUE_RELEASE_GUARDIAN_ROLE") == role and (role != "guardian" or
                    env.get("FUGUE_RELEASE_GUARDIAN_NODE_WORKER_INDEPENDENT") == "true"), "independent handoff is not enrolled on " + role)
            entries = json.loads(env.get("FUGUE_RELEASE_GUARDIAN_NODE_WORKER_INGRESSES", "[]"))
            require([entry for entry in entries if (entry["group"], entry["node"]) == (cfg["group"], cfg["node"])] == [expected],
                    role + " does not pin this exact node and both Services")
        profile = one([row.split(",") for row in env["FUGUE_RELEASE_GUARDIAN_CANDIDATE_CANARY"].split(";")
                       if row.split(",")[0] == cfg["group"]], "group canary profile")
        require(profile[3:6] == [cfg["probe"][key] for key in ("host", "path", "bodyDigest")], "installed canary route differs")
        uid = obj_uid(selected)
        result = json.loads(self.exec_guardian(prober, "node-worker-probe-readonly", b"", cfg["group"], selected["metadata"]["name"], uid))
        require(result.get("schema") == "edge-node-worker-prober-readonly/v1" and result.get("authorizes_traffic") is False
                and result.get("group") == cfg["group"] and result.get("samples") == 2, "missing independent canary qualification")
        slot = cfg["expected"]["active_slot"]
        port = predecessor_port(cfg, slot)
        sockets = [result[key] for key in ("public", "probe")]
        require(all(item["front_uid"] == uid and item["slot"] == slot and item["id"]
                    and item["target"] == handoff.socket_target(expected["address"], port) for item in sockets)
                and sockets[0]["id"] != sockets[1]["id"], "canary qualification does not select the exact predecessor on distinct sockets")
        return result

    def exec_guardian(self, pod, command, raw, *args):
        require(command in ("node-worker-seal", "node-worker-progress", "node-worker-claim", "node-worker-status", "node-worker-retirement-version", "node-worker-probe-readonly"),
                "unexpected Guardian command")
        name = pod["metadata"]["name"]
        current = self.get("pod", name)
        require(obj_uid(current) == obj_uid(pod) and process(current, "release-guardian") == process(pod, "release-guardian"),
                "configured Guardian incarnation changed")
        result = subprocess.run(["kubectl", "-n", self.ns, "exec", "-i", name, "-c", "release-guardian", "--",
                                 GUARDIAN, command, *args], input=raw, capture_output=True, timeout=49)
        if result.returncode != 0 or not 0 < len(result.stdout) <= 32 << 10:
            detail = result.stderr.decode("utf-8", "replace").strip()
            raise GuardianCommandError(f"Guardian {command} did not succeed: {detail[-500:]}")
        return result.stdout

    def get_config(self, name):
        return kube.kubectl("get", "configmap", name, "-n", self.ns, "--ignore-not-found", "-o", "json")


class ClaimedHandoff:
    def __init__(self, cluster, selected, journal, guardian):
        self.cluster, self.selected, self.journal = cluster, selected, journal
        self.guardian = guardian
        self.last_observation = None

    def phase(self, state):
        observation = front.canonical({"journal": self.journal, "activation": state}).encode()
        if observation != self.last_observation:
            phase = self.cluster.exec_guardian(self.guardian, "node-worker-progress", observation)
            require(phase in (b"pending", b"activated", b"reverted"), "unknown Guardian Worker phase")
            self.last_observation, self.last_phase = observation, phase.decode()
        return self.last_phase

    def selected_activation(self):
        return front.read("-n", self.cluster.ns, "exec", self.selected["metadata"]["name"], "-c", "edge-front", "--",
                          "cat", STATE, activation_exec=True)

    @staticmethod
    def connection_fact(profile, selected_front, sock):
        return connection.fact(profile, selected_front, sock)

    def drain_grant(self):
        recipient = self.journal["recipient"]
        name = front.node_worker_drain_name(recipient["group"], recipient["node"])
        obj = self.cluster.get_config(name)
        return drain_projection(obj, self.cluster.ns, recipient)

    def drain_metrics(self):
        return read_drain_metrics(self.selected)

    def forced_connection(self, conn_id, generation, deadline):
        name = self.selected["metadata"]["name"]
        pod = self.cluster.get("pod", name)
        require(obj_uid(pod) == obj_uid(self.selected) and process(pod, "edge-front") == process(self.selected, "edge-front"),
                "Front incarnation changed during drain observation")
        since = handoff.wire_time(deadline.replace(microsecond=0))
        logs = subprocess.run(["kubectl", "-n", self.cluster.ns, "logs", name, "-c", "edge-front",
                               "--timestamps", "--since-time=" + since, "--limit-bytes=2097152"],
                              capture_output=True, text=True, timeout=10)
        require(logs.returncode == 0 and len(logs.stdout) <= 2 << 20, "exact Front drain receipt logs unavailable")
        suffix = f"worker drain forced: generation={generation} connection={conn_id}"
        events = [front.timestamp(line.split(maxsplit=1)[0]) for line in logs.stdout.splitlines() if line.endswith(" " + suffix)]
        require(len(events) <= 1, "duplicate exact Front drain receipt")
        return events[0] if events else None

    def name(self, phase):
        return "fugue-node-worker-" + phase + "-" + self.journal["digest"][7:39]

    def require_record(self, obj, name, kind, key):
        meta = obj["metadata"]
        require(meta.get("name") == name and meta.get("namespace") == self.cluster.ns and meta.get("uid")
                and meta.get("resourceVersion") and not meta.get("deletionTimestamp") and obj.get("immutable") is True
                and meta.get("labels", {}).get("fugue.pro/group") == self.journal["recipient"]["group"]
                and meta.get("labels", {}).get("fugue.pro/authority-kind") == kind
                and set(obj.get("data", {})) == {key} and not obj.get("binaryData"),
                "node Worker transaction ConfigMap is not an exact immutable record")
        return obj["data"][key]

    def put_input(self, phase, kind, key, payload):
        name, data = self.name(phase), front.canonical(payload)
        cm = {"apiVersion": "v1", "kind": "ConfigMap", "immutable": True, "data": {key: data},
              "metadata": {"name": name, "namespace": self.cluster.ns, "labels": {
                  "fugue.pro/group": self.journal["recipient"]["group"], "fugue.pro/authority-kind": kind}}}
        try:
            got = kube.kubectl("create", "-f", "-", "-o", "json", body=front.canonical(cm))
        except (ValueError, subprocess.TimeoutExpired):
            # Do not issue a second write after a possibly lost API reply.
            got = self.cluster.get_config(name)
            if got is None:
                raise
        require(self.require_record(got, name, kind, key) == data, "another input already owns the journal")

    def arm(self, payload):
        self.put_input("armed", "node-worker-arm", "arm.json", payload)

    def witness(self, payload):
        self.put_input("connected", "node-worker-witness", "witness.json", payload)

    def result(self):
        name = self.name("result")
        obj = self.cluster.get_config(name)
        if obj is None:
            return None
        return json.loads(self.require_record(obj, name, "node-worker-result", "result.json"))

    def retire(self, declared):
        self.put_input("retirement", "node-worker-retirement", "retirement.json",
                       {"schema": "edge-node-worker-retirement/v1", "journal_digest": self.journal["digest"],
                        "daemonset": declared["daemonSet"], "daemonset_uid": declared["uid"],
                        "generation": declared["generation"]})

    def retired(self):
        name = self.name("retired")
        obj = self.cluster.get_config(name)
        if obj is None:
            return None
        require(obj["metadata"].get("labels", {}).get("app.kubernetes.io/managed-by") == "fugue-release-guardian",
                "retirement receipt does not belong to Guardian")
        return json.loads(self.require_record(obj, name, "node-worker-retired", "retired.json"))

    def require_claim(self, sealed):
        name = "fugue-authority-transition-prepared-" + self.journal["recipient"]["group"]
        obj = self.cluster.get_config(name)
        require(obj is not None and self.require_record(obj, name, "node-worker-journal", "journal.json").encode() == sealed,
                "Guardian did not persist the exact claimed journal")

    def wait_projection(self, sealed):
        end = time.monotonic() + 125
        expected = {"recipient": self.journal["recipient"], "content_digest": sha(sealed)}
        while time.monotonic() < end:
            require(self.phase(self.selected_activation()) == "pending", "activation moved before arm")
            projection = self.cluster.native(self.selected, "--worker-journal", allow_missing=True)
            if projection == expected:
                return
            if projection is not None:
                require(projection.get("recipient") == expected["recipient"], "Front incarnation changed during mount refresh")
            time.sleep(2)
        raise ValueError("the selected Front did not mount the exact Guardian journal")


def require_independent_submission(pod_spec):
    guardian = one([c for c in pod_spec.get("containers", []) if c.get("name") == "release-guardian"],
                   "release Guardian container")
    flag = "FUGUE_RELEASE_GUARDIAN_NODE_WORKER_INDEPENDENT"
    require([e for e in guardian.get("env", []) if e.get("name") == flag] == [{"name": flag, "value": "true"}],
            "independent node Worker submission is not enrolled on this Guardian")


def publication_advanced(previous, current):
    def parts(value):
        match = re.fullmatch(r"([a-zA-Z0-9_.:-]+)\.p([1-9][0-9]*)\.r(0|[1-9][0-9]*)", value)
        require(match, "unsupported publication version")
        return match[1], int(match[2]), int(match[3])

    generation, sequence, recovery = parts(previous)
    new_generation, new_sequence, new_recovery = parts(current)
    if new_recovery < recovery:
        return False
    if new_sequence == sequence:
        return new_generation == generation and new_recovery > recovery
    return new_sequence > sequence


class PublicationTimeout(TimeoutError):
    """The initial read of the public Worker publication returned no proof."""


def serving_publication(address, host, path, node, group, floor=None):
    try:
        proof = front.proof(address, host, path)
    except TimeoutError as exc:
        raise PublicationTimeout("public Worker publication unavailable") from exc
    require(proof["edge"] == node and proof["group"] == group, "foreign serving publication")
    if floor is not None and proof["version"] != floor:
        require(publication_advanced(floor, proof["version"]), "active publication regressed")
    return proof


def qualify_current_ingress(cluster, selected, guardian):
    """One new observation is allowed only across a proven publication advance."""
    cfg = cluster.config
    probe = cfg["probe"]

    address = cfg["front"]["address"]
    before = serving_publication(address, probe["host"], probe["path"], cfg["node"], cfg["group"],
                                 cfg["candidate"]["bundleGeneration"])
    try:
        return cluster.qualify_ingress(selected, guardian)
    except GuardianCommandError as refusal:
        try:
            after = serving_publication(address, probe["host"], probe["path"], cfg["node"], cfg["group"])
        except PublicationTimeout as exc:
            # Losing a later sample does not supersede a failed qualification.
            raise refusal from exc
        if not publication_advanced(before["version"], after["version"]):
            raise
        # Never accept a stable split or substitute the outer samples for
        # the two complete rounds on both pinned sockets.
        pair = front.stable_proof_pair(cfg["front"]["address"], cfg["probeIngress"]["port"],
                                       probe["host"], probe["path"], cfg["node"], cfg["group"])
        require(pair["proof"] == after, "ingress did not settle on the new publication")
        return cluster.qualify_ingress(selected, guardian)


def run_independent(config, evidence_path, *, before_claim=None):
    """Submit one exact local handoff and report only Guardian readback."""
    cluster = ActiveCluster(config)
    protocol, commit, declaration = config["evidenceProtocol"], os.environ["FUGUE_FLEET_COMMIT"], kube.digest(config)
    evidence = {"schema": "fugue.node-worker-handoff-evidence/v2", "source_commit": commit,
                "declaration_digest": declaration, "evidence_protocol": protocol}

    def record(**details):
        evidence.update(details)
        evidence_path.write_text(front.canonical(evidence) + "\n")

    guardian = cluster.deployment_actor(config["guardian"], "release-guardian")

    def readback():
        # A lost exec response says nothing about the independent transaction.
        # Repeat only its read, rechecking the same Guardian incarnation each
        # time. Never retry seal/claim or reinterpret a malformed receipt.
        for attempt in range(3):
            try:
                raw = cluster.exec_guardian(guardian, "node-worker-status", b"", config["group"], commit, declaration)
                break
            except (GuardianCommandError, OSError, subprocess.TimeoutExpired):
                if attempt == 2:
                    raise
                time.sleep(2 ** attempt)
        status = json.loads(raw)
        phase = status.get("phase")
        require(phase in ("not_found", "reserved", "claimed", "archived"), "unknown Guardian status")
        if phase != "not_found":
            require(matches(DIGEST, status.get("journal_digest")) and status["journal"]["digest"] == status["journal_digest"]
                    and status["journal"]["recipient"]["group"] == config["group"]
                    and status["journal"]["recipient"]["node"] == config["node"],
                    "Guardian returned another operation")
        if phase in ("claimed", "archived"):
            plan = status["plan"]
            require(plan["source_commit"] == commit and plan["declaration_digest"] == declaration
                    and plan["journal_digest"] == status["journal_digest"] and plan["probe_protocol"] == protocol
                    and plan["scope"] == "node_local_keep_predecessor" and not plan.get("retirement"),
                    "Guardian operation did not bind the exact local release declaration")
        record(guardian=status)
        return status

    record(observation="querying_submission")
    try:
        status = readback()
        if before_claim is not None:
            # Fleet recovers an existing transaction through its own immutable
            # attempt. Only a fresh submission can cross this write fence.
            require(status == NO_SUBMISSION,
                    "Fleet handoff already has a Guardian submission")
        if status["phase"] in ("not_found", "reserved"):
            if status["phase"] == "reserved":
                unsigned = {k: v for k, v in status["journal"].items() if k != "digest"}
            else:
                require_independent_submission(guardian["spec"])
                selected, observed_guardian, unsigned = cluster.exact_actors()
                require(obj_uid(observed_guardian) == obj_uid(guardian), "Guardian changed before submission")
                qualification = (qualify_current_ingress(cluster, selected, guardian) if before_claim is not None
                                 else cluster.qualify_ingress(selected, guardian))
                record(qualification=qualification)
                unsigned["created_at"] = handoff.wire_time(front.now())
            sealed = cluster.exec_guardian(guardian, "node-worker-seal", front.canonical(unsigned).encode())
            journal = json.loads(sealed)
            echoed = {k: v for k, v in journal.items() if k != "digest"}
            if front.timestamp(echoed["created_at"]) == front.timestamp(unsigned["created_at"]):
                echoed["created_at"] = unsigned["created_at"]
            require(matches(DIGEST, journal.get("digest")) and echoed == unsigned, "Guardian sealed another operation")
            if before_claim is not None:
                before_claim(journal)
            record(submitted_journal_digest=journal["digest"])
            reply_lost = False
            try:
                cluster.exec_guardian(guardian, "node-worker-claim", sealed, commit, declaration, protocol)
            except (ValueError, OSError, subprocess.TimeoutExpired) as err:
                status = readback()
                if status["phase"] not in ("claimed", "archived"):
                    raise err
                reply_lost = True
            else:
                status = readback()
            require(status["phase"] in ("claimed", "archived"), "Guardian claim has not been observed")
            require(status["journal_digest"] == journal["digest"], "another journal owns the release submission")
            if reply_lost:
                record(submission_reply="recovered_from_durable_claim")
        operation = status["journal_digest"]
        end = time.monotonic() + 17 * 60
        while True:
            require(status.get("journal_digest") == operation, "Guardian operation changed across observations")
            result = status.get("result") or {}
            if status["phase"] == "archived":
                require(result.get("outcome") == "verified", f"Guardian recorded {result.get('outcome')} for {operation}")
                require(status.get("front_drain") is not None, f"Guardian has no Front drain receipt for {operation}")
                handoff.require_drain_count(result, status["front_drain"], natural=config.get("drainMode") == "natural")
                record(observation="verified_and_drained")
                print(f"Guardian verified and drained {operation}; predecessor retained", flush=True)
                return
            retained = config.get("overlapPredecessor") or status.get("retained_on_node") is True
            if retained and status["phase"] == "claimed" and result.get("outcome") == "verified" and not status.get("front_drain"):
                record(observation="verified_drain_pending")
                print(f"Guardian verified {operation}; predecessor remains retained while existing connections drain", flush=True)
                return
            if time.monotonic() >= end:
                if config.get("drainMode") == "natural" and result.get("outcome") == "verified" and not status.get("front_drain"):
                    record(observation="verified_drain_pending")
                    print(f"Guardian verified {operation}; natural drain remains pending and the predecessor stays retained", flush=True)
                    return
                raise ValueError(f"CI did not observe a terminal Guardian receipt for {operation}; check the existing operation")
            time.sleep(6)
            status = readback()
    except (ValueError, KeyError, OSError, subprocess.TimeoutExpired) as err:
        record(observation_error=str(err))
        raise


def run(config, evidence_path, participation_policy=None):
    if config.get("evidenceProtocol"):
        return run_independent(config, evidence_path)
    cluster = ActiveCluster(config)
    cluster.participation_policy = participation_policy
    if "rearm" in config:
        cluster.rearm_decision = cluster.candidate_retirement()
    peers = cluster.peer_snapshot()
    selected, guardian, unsigned = cluster.exact_actors()
    require(cluster.peer_snapshot() == peers, "peer state changed across baseline observations")
    unsigned["created_at"] = handoff.wire_time(front.now())
    sealed = cluster.exec_guardian(guardian, "node-worker-seal", front.canonical(unsigned).encode())
    journal = json.loads(sealed)
    echoed = {k: v for k, v in journal.items() if k != "digest"}
    if front.timestamp(echoed["created_at"]) == front.timestamp(unsigned["created_at"]):
        echoed["created_at"] = unsigned["created_at"]
    require(matches(DIGEST, journal.get("digest")) and echoed == unsigned,
            "sealed Guardian journal differs from the observed declaration")
    adapter = ClaimedHandoff(cluster, selected, journal, guardian)
    evidence = {"schema": "fugue.node-worker-handoff-evidence/v1", "declaration_digest": kube.digest(config),
                "journal": journal, "peers_before": peers}

    def save():
        evidence_path.write_text(front.canonical(evidence) + "\n")

    def record(**details):
        evidence.update(details)
        save()
        for phase in ("drain_started", "drain_completed", "natural_drain_pending", "retirement_completed"):
            if phase in details:
                print(phase + ": " + front.canonical(details[phase]), flush=True)

    save()
    failure = None
    try:
        require(adapter.phase(adapter.selected_activation()) == "pending", "activation moved before claim")
        if "retirement" in config:
            transport = () if journal.get("fixed_transport") else ("overlap",)
            require(cluster.exec_guardian(guardian, "node-worker-retirement-version", b"", *transport).strip() == b"edge-node-worker-retirement/v1",
                    "the live Guardian does not support automatic old-slot retirement")
            cluster.retirement_journal = journal
            adapter.retire(config["retirement"])
        try:
            cluster.exec_guardian(guardian, "node-worker-claim", sealed)
        except (ValueError, subprocess.TimeoutExpired) as err:
            # If the claim reached Kubernetes, the Guardian owns it. A lost
            # claim reply is safe to observe, never grounds for a fresh claim.
            evidence["claim_command_error"] = str(err)
            try:
                adapter.require_claim(sealed)
            except (ValueError, OSError, subprocess.TimeoutExpired) as observe_err:
                evidence["claim_readback_error"] = str(observe_err)
                raise err from observe_err
            raise ValueError("an exact claim exists but Guardian completion was unproven; leave it unarmed") from err
        adapter.require_claim(sealed)
        adapter.wait_projection(sealed)
        evidence["guardian_result"] = handoff.handoff(adapter, cluster.profile, selected, config["front"]["address"],
                                                       config["probe"], journal,
                                                       probe_port=config.get("probeIngress", {}).get("port"),
                                                       drain_record=record if config.get("verifyDrain") else None,
                                                       retirement=config.get("retirement"))
    except (ValueError, OSError, subprocess.TimeoutExpired) as err:
        evidence["error"] = str(err)
        failure = err
    finally:
        save()
    try:
        current = cluster.peer_snapshot()
        evidence["peers_after"] = current
        evidence["peers_unchanged"] = current == peers and cluster.peer_snapshot() == current
    except (ValueError, OSError, subprocess.TimeoutExpired) as err:
        evidence["peer_observation_error"] = str(err)
        if failure is None:
            failure = err
    save()
    if failure is not None:
        raise failure
    require(evidence["peers_unchanged"], "non-target release template or process changed during the pilot")


def validate_declaration(path):
    cfg = validate(json.loads(path.read_text()))
    if cfg.get("evidenceProtocol") == "independent_canary_v1":
        resources = json.loads((Path(__file__).resolve().parents[1] / "deploy/releases/guardian/resources.json").read_text())
        deployment = one([item for item in resources["items"] if item["kind"] == "Deployment"
                          and item["metadata"]["name"] == cfg["guardian"]["deployment"]
                          and item["metadata"]["namespace"] == cfg["namespace"]], "declared Guardian deployment")
        require_independent_submission(deployment["spec"]["template"]["spec"])
    return cfg


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("validate", "run"))
    parser.add_argument("config", type=Path)
    parser.add_argument("--evidence", type=Path)
    parser.add_argument("--participation-policy", type=Path)
    args = parser.parse_args()
    if args.operation == "validate":
        validate_declaration(args.config)
        return
    cfg = validate(json.loads(args.config.read_text()))
    from deploy.native.attempt import require_attempt
    head = require_attempt(push=True)
    from scripts.release_operations import worker_declaration
    changes = subprocess.check_output(["git", "diff", "--name-status", "--no-renames", head+"^", head, "--"],
                                      text=True).splitlines()
    changed = {line.split("\t", 1)[1]: line[0] for line in changes}
    require(str(args.config) == worker_declaration(changed), "unselected node Worker handoff")
    require(args.evidence is not None and not args.evidence.exists(), "new evidence file required")
    policy = None
    if args.participation_policy and not cfg.get("evidenceProtocol"):
        from scripts.reconcile_node_participation import validate as validate_policy
        policy = validate_policy(json.loads(args.participation_policy.read_text()))
        require(policy["namespace"] == cfg["namespace"], "participation policy belongs to another namespace")
    run(cfg, args.evidence, policy)


if __name__ == "__main__":
    main()
