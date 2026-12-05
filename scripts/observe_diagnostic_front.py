"""Read-only release evidence for a node Worker Front with a diagnostic renewer."""

from copy import deepcopy
import hashlib
import ipaddress
import time

from scripts import observe_front_candidate as front
from scripts import prepare_passive_asn_server_diagnostics as wiring
from scripts.prepare_observation_worker_diagnostic_wiring import RENEWER, RESERVED_VOLUMES, UID


def require_diagnostic_front(config, pod, diagnostic):
    """Validate the exact reviewed renewal sidecar before examining Front authority."""
    stripped = deepcopy(pod)
    spec = stripped["spec"]
    servers = [c for c in spec["containers"] if c["name"] == "edge-front"]
    helpers = [c for c in spec["containers"] if c["name"] == RENEWER]
    owners = [r for r in pod["metadata"].get("ownerReferences", []) if r.get("controller") is True]
    if (len(spec["containers"]) != 2 or len(servers) != 1 or len(helpers) != 1
            or len(owners) != 1 or owners[0].get("kind") != "DaemonSet"
            or spec.get("serviceAccountName") != owners[0].get("name")
            or spec.get("serviceAccountName") in (None, "", "default")
            or spec.get("securityContext", {}).get("fsGroup") != UID or spec.get("imagePullSecrets")):
        raise ValueError("diagnostic Front lacks its isolated renewal boundary")
    server = servers[0]
    if server.get("volumeDevices") or server.get("envFrom"):
        raise ValueError("diagnostic Front has unexpected credentials or devices")
    spec["containers"] = servers
    spec["volumes"] = [v for v in spec["volumes"] if v["name"] not in RESERVED_VOLUMES]
    server["volumeMounts"] = [m for m in server.get("volumeMounts", []) if m["name"] not in RESERVED_VOLUMES]
    server["env"] = [e for e in server["env"] if not e["name"].startswith(wiring.PREFIX)]
    server["ports"] = [p for p in server.get("ports", []) if p.get("name") != wiring.PORT_NAME]
    expected = wiring.prepare({"kind": "ComponentResourceSet", "items": [{"kind": "DaemonSet",
        "metadata": {"name": owners[0]["name"], "namespace": config["namespace"]},
        "spec": {"template": {"spec": spec}}}]}, kind="DaemonSet", workload=owners[0]["name"],
        container="edge-front", role="front", account=spec["serviceAccountName"],
        renewer_image=diagnostic["renewerImage"], trust=diagnostic["trustConfigMap"],
        origin=f"https://fugue-observation-identity.{config['namespace']}.svc:8443")["items"][0]["spec"]["template"]["spec"]

    def normal(container):
        result = deepcopy(container)
        for key, default in (("terminationMessagePath", "/dev/termination-log"), ("terminationMessagePolicy", "File")):
            if result.get(key) == default:
                result.pop(key)
        for item in result.get("volumeMounts", []):
            item.setdefault("readOnly", False)
        if result["name"] == "edge-front":
            # The diagnostic renderer appends independent, non-expanding
            # fields, while a later Front release can append its own env
            # entries after them. Preserve both relative orders and reject
            # references whose expansion could depend on the interleaving.
            ordinary, diagnostic_env = [], []
            for item in result.get("env", []):
                if item["name"].startswith(wiring.PREFIX):
                    diagnostic_env.append(item)
                else:
                    if "$(" + wiring.PREFIX in item.get("value", ""):
                        raise ValueError("Front environment depends on diagnostic field ordering")
                    ordinary.append(item)
            result["env"] = ordinary + diagnostic_env
        return result

    actual = pod["spec"]
    if (actual["volumes"] != expected["volumes"]
            or {v["name"]: normal(v) for v in actual["containers"]}
            != {v["name"]: normal(v) for v in expected["containers"]}):
        raise ValueError("diagnostic Front has undeclared mounts, process or renewal permissions")
    states = pod["status"]["containerStatuses"]
    renewers = [s for s in states if s["name"] == RENEWER]
    if (len(states) != 2 or len(renewers) != 1 or renewers[0].get("ready") is not True
            or not renewers[0].get("containerID") or renewers[0].get("state", {}).get("running") is None
            or renewers[0].get("imageID", "").removeprefix("docker-pullable://") != diagnostic["renewerImage"]):
        raise ValueError("diagnostic Front renewal image is not the exact running helper")
    return stripped, server


def pod(config, diagnostic, image_digest):
    """Read one explicit Service selector and apply the existing local-state fence."""
    query = ",".join(k + "=" + v for k, v in sorted(config["candidateSelector"].items()))
    response = front.read("get", "pods", "-n", config["namespace"], "-l", query, "-o", "json")
    if response.get("metadata", {}).get("continue") or len(response["items"]) != 1:
        raise ValueError("diagnostic Front selector must select one complete Pod")
    p = response["items"][0]
    meta, spec, status = p["metadata"], p["spec"], p["status"]
    if (meta.get("deletionTimestamp") or meta.get("namespace") != config["namespace"]
            or meta["annotations"].get("fugue.pro/source-commit") != config["candidateSource"]
            or spec.get("nodeName") != config["node"] or status.get("phase") != "Running"
            or not any(c.get("type") == "Ready" and c.get("status") == "True" for c in status.get("conditions", []))
            or spec.get("automountServiceAccountToken") is not False):
        raise ValueError("diagnostic Front is not the exact isolated Ready candidate")
    stripped, server = require_diagnostic_front(config, p, diagnostic)
    front.require_node_worker_mounts(config, stripped, server)
    runtime = [s for s in status["containerStatuses"] if s["name"] == "edge-front"]
    env = {row["name"]: row.get("value") for row in server["env"]}
    if (len(runtime) != 1 or runtime[0].get("ready") is not True or runtime[0].get("restartCount") != 0
            or not runtime[0].get("imageID", "").endswith("@" + image_digest)
            or not server.get("image", "").endswith("@" + image_digest)
            or any(x.get("hostPort") for x in server.get("ports", []))
            or env.get("FUGUE_EDGE_FRONT_EDGE_GROUP_ID") != config["group"]
            or env.get("FUGUE_EDGE_FRONT_ACTIVE_SLOT_FILE") != config["activationPath"]
            or env.get("FUGUE_EDGE_FRONT_REQUIRE_ACTIVATION_STATE") != "true"):
        raise ValueError("diagnostic Front is not bound to its declared image and activation")
    ipaddress.ip_address(status["podIP"])
    return p


def observe(config, diagnostic, image_digest):
    """Compare route and durable activation without performing any writes."""
    observations, incumbent_runtime = [], None
    for index in range(config["samples"]):
        old = front.pod(config, config["legacySelector"], False, singleton_selector=True)
        candidate = pod(config, diagnostic, image_digest)
        runtime = front.process_identity(candidate)
        if incumbent_runtime is not None and runtime != incumbent_runtime:
            raise ValueError("diagnostic Front process changed between observations")
        incumbent_runtime = runtime
        if old["metadata"]["uid"] == candidate["metadata"]["uid"]:
            raise ValueError("candidate reused the public Front")
        before = front.state(config, old)
        if before != front.state(config, candidate):
            raise ValueError("Front executors have different activation state")
        proofs = []
        for target in config["probes"]:
            previous = front.proof(old["status"]["podIP"], target["host"], target["path"])
            current = front.proof(candidate["status"]["podIP"], target["host"], target["path"])
            if previous != current or current["edge"] != config["node"] or current["group"] != config["group"]:
                raise ValueError("candidate Front route or publication differs")
            proofs.append({"host": target["host"], "path": target["path"],
                           "proof_digest": "sha256:" + hashlib.sha256(front.canonical(current).encode()).hexdigest()})
        if front.state(config, old) != before or front.state(config, candidate) != before:
            raise ValueError("activation changed during observation")
        latest_old = front.pod(config, config["legacySelector"], False, singleton_selector=True)
        latest_candidate = pod(config, diagnostic, image_digest)
        for observed, latest in ((old, latest_old), (candidate, latest_candidate)):
            if latest["metadata"]["uid"] != observed["metadata"]["uid"] or latest["spec"] != observed["spec"]:
                raise ValueError("Front identity changed during observation")
        if front.process_identity(latest_candidate) != incumbent_runtime:
            raise ValueError("diagnostic Front process changed during observation")
        observations.append({"at": front.now().isoformat(), "old_uid": old["metadata"]["uid"],
            "candidate_uid": candidate["metadata"]["uid"], "candidate_image": runtime["imageID"],
            "activation": before, "proofs": proofs})
        if index + 1 < config["samples"]:
            time.sleep(config["intervalSeconds"])
    if len({o["candidate_uid"] for o in observations}) != 1 or len({o["old_uid"] for o in observations}) != 1:
        raise ValueError("Front changed during observation window")
    return {"schema": "fugue.front-observation-evidence/v1", "authorizes_traffic": False,
            "declaration_digest": "sha256:" + hashlib.sha256(front.canonical(config).encode()).hexdigest(),
            "observations": observations, "candidate_runtime": incumbent_runtime}
