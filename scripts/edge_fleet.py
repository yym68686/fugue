"""Desired and observed capability versions for serving, node-local Edge transports."""
from collections import defaultdict
import hashlib
import ipaddress
import json
from pathlib import Path
import re

from scripts import edge_node_participation as participation
from scripts import edge_fleet_gateway as gateway
from scripts import observe_front_candidate as front
from scripts import run_node_worker_handoff as handoff
from scripts.check_http3_ingress import one, require, service_endpoint
from scripts.http3_worker_access import COMPONENT, NODE, GROUP, PORTS, SLOT

POLICY = Path("deploy/environments/production/edge-fleet/policy.json")
# Versioned wire values are shared with the historical Actions reader.
WIRE = "internal/releasequery/edge_v1.json"
CONTRACT = json.loads((Path(__file__).resolve().parents[1] / WIRE).read_text())
FEATURES = {"fixedWorkerRotation": 2, "http01Forwarding": 1, "http3WorkerAuthorities": 1,
            "verifiedAltSvc": CONTRACT["verifiedAltSvc"]}
FIXED = "fugue.worker-transport-fixed/v2"
ANNOUNCEMENT = CONTRACT["announcement"]
HOST_WITHDRAWAL = "fugue.io/withdrawn-edge-binding"


def validate(policy):
    handoff.fields(policy, "schema generation namespace features probe compatible target"
                   + (" rollout" if "rollout" in policy else ""))
    require(policy["schema"] == "fugue.edge-fleet/v1" and type(policy["generation"]) is int
            and 0 < policy["generation"] < 2**53 and handoff.matches(handoff.NAME, policy["namespace"]),
            "invalid Edge fleet identity")
    require(front.canonical(policy["features"]) == front.canonical(FEATURES), "unsupported Edge feature version")
    probe = policy["probe"]
    handoff.fields(probe, "host path")
    require(re.fullmatch(r"[a-z0-9][-a-z0-9.]*[a-z0-9]", probe["host"]) and len(probe["host"]) <= 253
            and re.fullmatch(r"/[a-zA-Z0-9_/.-]*", probe["path"]), "explicit HTTPS probe required")
    if "rollout" in policy:
        rollout = policy["rollout"]
        optional = ("frontDrainSeconds", "resumeExpired", "resumeUnsubmitted", "resumeUnchangedSelector", "gateways")
        gateway.validate(rollout.get("gateways", []))
        handoff.fields(rollout, "routes guardian" + "".join(" " + k for k in optional if k in rollout))
        if "resumeUnchangedSelector" in rollout:
            require(handoff.matches(handoff.DIGEST, rollout["resumeUnchangedSelector"]),
                    "exact unchanged selector baseline digest required")
        if "resumeUnsubmitted" in rollout:
            ref = rollout["resumeUnsubmitted"]
            handoff.fields(ref, "declaration artifactID artifactDigest")
            require(handoff.matches(handoff.DIGEST, ref["declaration"])
                    and handoff.matches(handoff.DIGEST, ref["artifactDigest"])
                    and type(ref["artifactID"]) is int and 0 < ref["artifactID"] < 2**53,
                    "exact unsubmitted declaration and immutable workflow artifact required")
        if "resumeExpired" in rollout:
            journals = rollout["resumeExpired"]
            require(isinstance(journals, list) and 0 < len(journals) <= 256
                    and all(handoff.matches(handoff.DIGEST, d) for d in journals)
                    and len(set(journals)) == len(journals), "unique expired Worker journal digests required")
        if "frontDrainSeconds" in rollout:
            require(type(rollout["frontDrainSeconds"]) is int
                    and rollout["frontDrainSeconds"] == CONTRACT["frontDrainSeconds"],
                    "bounded Front retirement requires a ten-minute grace period")
        actor = rollout["guardian"]
        handoff.fields(actor, "deployment proberDeployment source imageDigest")
        require(handoff.matches(handoff.NAME, actor["deployment"])
                and handoff.matches(handoff.NAME, actor["proberDeployment"])
                and actor["deployment"] != actor["proberDeployment"]
                and handoff.matches(handoff.SHA, actor["source"]) and handoff.matches(handoff.DIGEST, actor["imageDigest"]),
                "expected distinct Guardian and prober deployments on a pinned release")
        routes = rollout["routes"]
        require(isinstance(routes, list) and 2 <= len(routes) <= 256, "two independent route proofs required")
        for route in routes:
            handoff.fields(route, "host path")
            require(re.fullmatch(r"[a-z0-9][-a-z0-9.]*[a-z0-9]", route["host"]) and len(route["host"]) <= 253
                    and re.fullmatch(r"/[a-zA-Z0-9_/.-]*", route["path"]), "invalid rollout proof route")
        require(len({r["host"] for r in routes}) == len(routes), "rollout proof authorities must be distinct")
    handoff.fields(policy["compatible"], "front worker http3")
    target = policy["target"]
    handoff.fields(target, "repository revision digest")
    require(re.fullmatch(r"[a-z0-9.-]+/[a-z0-9._/-]+", target["repository"]), "invalid Edge repository")
    for role, versions in policy["compatible"].items():
        require(isinstance(versions, list), "expected a list of compatible releases")
        seen = set()
        for item in [target, *versions]:
            if item is not target:
                handoff.fields(item, "revision digest" + (" group" if "group" in item else "")
                               + (" repository" if "repository" in item else ""))
                if "repository" in item:
                    require(re.fullmatch(r"[a-z0-9.-]+/[a-z0-9._/-]+", item["repository"])
                            and item["repository"] != target["repository"], "invalid predecessor repository")
                if "group" in item:
                    require(handoff.matches(handoff.NAME, item["group"]), "invalid compatibility group")
            require(handoff.matches(handoff.SHA, item["revision"]) and handoff.matches(handoff.DIGEST, item["digest"])
                    and item["revision"] not in seen, "invalid or ambiguous " + role + " release")
            seen.add(item["revision"])
    return policy


def accepts(policy, role, release, *, group=None):
    versions = [policy["target"], *policy["compatible"][role]]
    return any(release["revision"] == item["revision"] and release["digest"] == item["digest"]
               and ("group" not in item or item["group"] == group) for item in versions)


def container(pod, name):
    return one((c for c in pod["spec"]["containers"] if c["name"] == name), name + " container")


def environment(pod, name):
    entries = container(pod, name).get("env", [])
    values = {e["name"]: e.get("value") for e in entries}
    require(len(values) == len(entries), "ambiguous container environment")
    return values


def release_of(pod, name, policy, *, isolated_unready=False, observe_listener=False):
    ann = pod["metadata"]["annotations"]
    revision = ann["fugue.pro/oci-revision"]
    image = container(pod, name)["image"]
    repository, _, digest = image.partition("@")
    approved = policy["target"]["repository"]
    role = {"edge": "worker", "edge-front": "front", "http3": "http3"}[name]
    for version in policy["compatible"][role]:
        if version["revision"] == revision and version["digest"] == digest:
            approved = version.get("repository", approved)
            if "group" in version:
                require(pod["metadata"]["labels"].get(GROUP) == version["group"], "different predecessor group")
            break
    require(repository == approved and handoff.matches(handoff.DIGEST, digest)
            and handoff.matches(handoff.SHA, revision) and revision == ann["fugue.pro/production-config-sha"],
            "unrecognized Edge release identity")
    if isolated_unready or observe_listener:
        role = "http3" if observe_listener else "edge-front"
        require(name == role and ann["fugue.pro/source-commit"] == revision,
                "unexpected degraded predecessor role or revision")
        proc = handoff.process(pod, name)
        require(not proc["ready"] and proc["runtime_image"].endswith("@" + digest),
                "isolated process differs from declared predecessor")
    else:
        handoff.pin_image(pod, name, revision, digest)
    return {"revision": revision, "digest": digest}


def node_key(node):
    meta = node["metadata"]
    return {"node": meta["name"], "nodeUID": meta["uid"], "group": meta["labels"].get(GROUP, "")}


def eligibility(node):
    meta = node["metadata"]
    if participation.ANNOTATION in meta.get("annotations", {}):
        return "held"
    if not participation.node_ready(node):
        return "offline"
    if any(c.get("type") in ("MemoryPressure", "DiskPressure", "PIDPressure")
           and c.get("status") != "False" for c in node["status"]["conditions"]):
        return "resource_pressure"
    try:
        handoff.require_worker_release_node(node_key(node), node)
    except ValueError:
        return "not_admitted"
    return ""


def selected(svc, pods, endpoints, *, require_ready=True):
    selector = svc["spec"]["selector"]
    require(selector and not svc["metadata"].get("deletionTimestamp"), "Service is not stable")
    pod = one((p for p in pods if all(p["metadata"]["labels"].get(k) == v for k, v in selector.items())),
              "selected Pod for " + svc["metadata"]["name"])
    service_endpoint(svc, endpoints, pod["metadata"]["uid"], require_ready=require_ready)
    return pod


def fixed_workers(pods, slot):
    def uses_slot(pod):
        if pod["metadata"]["labels"].get(SLOT) != slot:
            return False
        ports = [p["hostPort"] for c in pod["spec"]["containers"] if c["name"] == "caddy"
                 for p in c.get("ports", []) if p.get("hostPort") and p.get("protocol", "TCP") == "TCP"]
        return sorted(ports) == list(PORTS[slot])
    return [p for p in pods if uses_slot(p)]


def worker_on(pods, slot):
    return one(fixed_workers(pods, slot), "fixed Worker " + slot)


def ready_for(ready, key, active):
    expected = {"status": "ready", "group": key["group"], "node": key["node"], "slot": active["active_slot"],
                "generation": active["generation"], "worker": active["worker_source_commit"],
                "image": active["worker_image_digest"]}
    return (all(ready.get(k) == v for k, v in expected.items()) and ready.get("authorities") is True
            and front.timestamp(ready["valid_until"]) > front.now())


def worker_discovery(env, service, namespace):
    return (env.get("FUGUE_EDGE_CADDY_HTTP3_EXTERNAL_INGRESS") == "true"
            and env.get("FUGUE_EDGE_CADDY_HTTP3_ADVERTISE_PORT") == "443"
            and env.get("FUGUE_EDGE_CADDY_HTTP3_READY_URL") == f"http://{service}-health.{namespace}.svc:7834/readyz")


def managed_name(node):
    return "fleet-" + hashlib.sha256(node["metadata"]["uid"].encode()).hexdigest()[:16]


def withdrawn_service(service, node):
    marker = service["metadata"].get("annotations", {}).get(HOST_WITHDRAWAL)
    if marker is None:
        return False
    machine = node["metadata"]["labels"].get("fugue.io/machine-id")
    require(machine and re.fullmatch(re.escape(machine) + r"/[a-f0-9]{64}", marker)
            and not service["spec"].get("externalIPs") and not service["spec"].get("externalTrafficPolicy"),
            "ambiguous withdrawn binding")
    return True


class FleetInventory:
    """Index a single complete LIST. Preserve ambiguity and cross-node IP conflicts."""

    def __init__(self, services, slices):
        self.by_node = defaultdict(list)
        self.by_address = defaultdict(list)
        self.by_name = defaultdict(list)
        self.endpoints = defaultdict(list)
        for svc in services:
            spec = svc["spec"]
            self.by_node[spec.get("selector", {}).get(NODE)].append(svc)
            self.by_name[svc["metadata"]["name"]].append(svc)
            for address in spec.get("externalIPs", []):
                self.by_address[address].append(svc)
        for item in slices:
            self.endpoints[item["metadata"]["labels"].get("kubernetes.io/service-name")].append(item)

    def for_node(self, node):
        # Include every public peer regardless of its selector and the
        # readiness Service even when its selector is wrong. UID and owner
        # validation stay with the original consumer.
        name = node["metadata"]["name"]
        services = list(self.by_node.get(name, ()))
        serving = participation.node_service(services, name)
        if not serving or withdrawn_service(serving, node):
            return services, []
        address = one(serving["spec"]["externalIPs"], "public address")
        public = self.by_address[address]
        services.extend(s for s in public if s["spec"].get("selector", {}).get(NODE) != name)
        names = {s["metadata"]["name"] for s in public}
        names.add("fugue-edge-http3-" + managed_name(node))
        for workload in names:
            for health in self.by_name.get(workload + "-health", ()):
                if health not in services:
                    services.append(health)
        slices = [item for svc in services for item in self.endpoints.get(svc["metadata"]["name"], ())]
        return services, slices


def node_view(policy, node, services, endpoints, pods, active, *, observe_listener=False):
    """Resolve consumers, not just controllers. No desired template can prove selection."""
    key = node_key(node)
    group, name = key["group"], key["node"]
    require(not eligibility(node) and handoff.matches(handoff.NAME, group) and handoff.matches(handoff.NAME, name),
            "node unavailable for Edge convergence")
    serving = participation.node_service(services, name)
    require(serving and serving["metadata"]["labels"]["app.kubernetes.io/managed-by"] == participation.stage.MANAGER,
            "no managed serving Front")
    address = one(serving["spec"]["externalIPs"], "public address")
    ip = ipaddress.ip_address(address)
    require(ip.is_global and ip.version == 4 and address in {a["address"] for a in node["status"]["addresses"]},
            "serving address is not owned by node")
    local = [p for p in pods if p["spec"]["nodeName"] == name and p["status"]["phase"] not in ("Succeeded", "Failed")]
    tcp = selected(serving, local, endpoints)
    worker = worker_on(local, active["active_slot"])
    require(active["edge_group_id"] == group and worker["metadata"]["labels"][GROUP] == group
            and tcp["status"]["hostIP"] == worker["status"]["hostIP"] == address, "node or group mismatch")
    versions = {"front": release_of(tcp, "edge-front", policy), "worker": release_of(worker, "edge", policy)}
    require(versions["worker"] == {"revision": active["worker_source_commit"], "digest": active["worker_image_digest"]},
            "serving Worker differs from activation")
    binding = environment(tcp, "edge-front").get("FUGUE_EDGE_FRONT_WORKER_TRANSPORT") or "{}"
    transport_config = json.loads(binding)
    fixed = transport_config.get("schema") == FIXED
    if fixed:
        require(transport_config.get("group") == group and transport_config.get("node") == name,
                "Front binding belongs to another Edge")
    udp = [s for s in services if address in s["spec"].get("externalIPs", [])
           and any(p.get("protocol") == "UDP" and p["port"] == 443 for p in s["spec"]["ports"])]
    listener = service = None
    degraded = False
    workload = "fugue-edge-http3-" + managed_name(node)
    if udp:
        service = one(udp, "UDP Service")
        workload = service["metadata"]["name"]
        listener = selected(service, local, endpoints, require_ready=not observe_listener)
        degraded = observe_listener and not handoff.process(listener, "http3")["ready"]
        if observe_listener and not degraded:
            service_endpoint(service, endpoints, handoff.obj_uid(listener))
        labels = listener["metadata"]["labels"]
        require(labels[NODE] == name and labels[GROUP] == group and labels[COMPONENT].startswith("edge-client-http3-")
                and workload == "fugue-" + labels[COMPONENT].replace("edge-client-", "edge-", 1),
                "unmanaged UDP Service")
        versions["http3"] = release_of(listener, "http3", policy, observe_listener=degraded)
    return {**key, "address": address, "local": local, "versions": versions, "serving": serving, "tcp": tcp,
            "active": active, "worker": worker, "udp": service, "listener": listener, "workload": workload,
            "binding": binding if fixed else "", "namespace": policy["namespace"], "inventory": node,
            "services": services, "endpoints": endpoints, "listenerUnready": degraded, "transportSchema": transport_config.get("schema", ""),
            "discoveryEnabled": environment(worker, "edge").get("FUGUE_EDGE_CADDY_HTTP3_EXTERNAL_INGRESS") == "true"}


def bounded(pod):
    env = environment(pod, "edge-front")
    return ("FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE" not in env
            and env.get("FUGUE_EDGE_FRONT_WORKER_DRAIN_GRANT_PATH") == "/var/run/fugue-worker-drain/grant.json"
            and "FUGUE_EDGE_FRONT_WORKER_DRAIN_FRONT_UID" in env)


def forwards_http(pod):
    env = environment(pod, "edge-front")
    return (env.get("FUGUE_EDGE_FRONT_HTTP_MODE") == "tcp"
            and env.get("FUGUE_EDGE_FRONT_HTTP_LISTEN_ADDR") == ":80"
            and env.get("FUGUE_EDGE_FRONT_PROXY_PROTOCOL", "true") == "true")


def follows_rotation(view, env):
    """A new Front pins today's slots. A live QUIC listener can already
    follow them via the same fixed-rotation journal without a restart.
    The caller also requires the listener's fresh, exact readiness and
    matching public H2/H3 proofs before planning a transition.
    """
    if not view["binding"]:
        return False
    raw = env.get("FUGUE_HTTP3_WORKER_TRANSPORT")
    if raw == view["binding"]:
        return True
    if not raw:
        return False
    initial = json.loads(env["FUGUE_HTTP3_ACTIVATION"])
    binding = json.loads(raw)
    active = view["active"]
    # Beyond its initial activation the listener can only become ready by
    # verifying a sealed fixed-rotation journal for this node and group.
    if (binding.get("schema") != FIXED or binding.get("node") != view["node"]
            or binding.get("group") != view["group"] or initial["edge_group_id"] != view["group"]
            or initial["generation"] >= active["generation"]):
        return False
    return handoff.ActiveCluster(view).native(view["tcp"], "--worker-fixed-rotation") == active


def capabilities(policy, view, services, endpoints):
    versions, active = view["versions"], view["active"]
    front_ok = bool(view["binding"]) and accepts(policy, "front", versions["front"], group=view["group"]) and bounded(view["tcp"])
    worker_env = environment(view["worker"], "edge")
    worker_ok = accepts(policy, "worker", versions["worker"], group=view["group"]) and worker_discovery(
        worker_env, view["workload"], policy["namespace"])
    worker_ok = worker_ok and gateway.matches(gateway.assignment(policy,view), view["worker"]["spec"])
    listener = view["listener"]
    http3_ok = follows = False
    if listener:
        env = environment(listener, "http3")
        health = [s for s in services if s["metadata"]["name"] == view["workload"] + "-health"]
        if health:
            svc = one(health, "HTTP/3 readiness Service")
            require(svc["spec"]["internalTrafficPolicy"] == "Local" and not svc["spec"].get("externalIPs")
                    and svc["spec"]["selector"] == view["udp"]["spec"]["selector"]
                    and selected(svc, view["local"], endpoints, require_ready=not view.get("listenerUnready")) == listener,
                    "misdirected readiness Service")
        http3_ok = bool(health) and accepts(policy, "http3", versions["http3"], group=view["group"]) and env.get("FUGUE_HTTP3_AUTHORITIES") == "worker"
        follows = follows_rotation(view, env)
        if not follows and not env.get("FUGUE_HTTP3_WORKER_TRANSPORT"):
            require(json.loads(env["FUGUE_HTTP3_ACTIVATION"]) == active, "listener bootstrap is stale")
    return {"fixedRotation": front_ok, "http01Forwarding": forwards_http(view["tcp"]),
            "workerAuthorities": http3_ok, "followsActivation": follows,
            "discoveryWorker": worker_ok}


def observed_features(view, capabilities, witness=None):
    """Use the selected runtime for rotation, and a public witness for discovery."""
    rotation = 2 if capabilities["fixedRotation"] else 0
    if view.get("transportSchema") == "fugue.worker-transport-fixed/v1":
        rotation = 1
    authorities = capabilities["workerAuthorities"] and bool(witness)
    announced = authorities and capabilities["discoveryWorker"] and witness["altSvc"] == ANNOUNCEMENT
    return {"fixedWorkerRotation": rotation, "http01Forwarding": int(capabilities["http01Forwarding"]),
            "http3WorkerAuthorities": int(authorities),
            "verifiedAltSvc": int(announced)}
