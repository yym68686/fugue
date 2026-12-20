"""Front transport transitions derived from the selected services and their verified standby."""
import copy
import http.client
import json
import secrets

from scripts import check_unselected_front_roll as standby
from scripts import edge_fleet_release as release
from scripts import http3_worker_access as isolation
from scripts import reconcile_front_probe_transport as transport
from scripts import reconcile_passive_asn_front_policy as diagnostic_policy
from scripts import replace_front_executor as replacement
from scripts import retire_front_hostport as parking
from scripts import verify_diagnostic_candidate as enrollment
from scripts.edge_fleet import (COMPONENT, FIXED, NODE, GROUP, PORTS, accepts, bounded, container, environment, forwards_http, front, handoff, one,
                                release_of, require, selected, worker_on)
from scripts.edge_fleet_ingress import owner


def service_id(service):
    meta = service["metadata"]
    return {"name": meta["name"], "uid": meta["uid"], "generation": int(meta["annotations"][transport.GENERATION]),
            "digest": meta["annotations"][transport.DIGEST]}


def probe_service(v, services):
    return one((s for s in services if s["metadata"].get("labels", {}).get("app.kubernetes.io/managed-by") == transport.MANAGER
                and s["spec"].get("externalIPs") == [v["address"]]
                and any(p["port"] == 15443 and p.get("protocol", "TCP") == "TCP" for p in s["spec"]["ports"])),
               "independent node probe Service")


def standby_front(v):
    others = [p for p in v["local"] if p["metadata"]["labels"].get(NODE) == v["node"]
                and p["metadata"]["labels"].get(GROUP) == v["group"]
                and p["metadata"]["labels"].get(COMPONENT, "").startswith("edge-client-front-")
                and p["metadata"]["uid"] != v["tcp"]["metadata"]["uid"]]
    return one(others, "standby Front") if others else None


def binding_for(policy, v, policies):
    """Emit Go's canonical declaration order, including the complete activation fence."""
    pins, listeners = [], {}
    for slot in PORTS:
        worker = worker_on(v["local"], slot)
        release_id = release_of(worker, "edge", policy)
        pins.append({"slot": slot, "source": release_id["revision"], "image": release_id["digest"]})
        isolated = any(isolation.worker_policies(policies, worker["metadata"]["labels"]))
        listeners[slot] = {"caddyImage": container(worker, "caddy")["image"], "isolated": isolated}
    active = v["active"]
    order = ("schema", "edge_group_id", "generation", "active_slot", "previous_slot", "bundle_generation",
             "worker_source_commit", "worker_image_digest", "authority", "operation", "rollback_of_generation",
             "reason", "updated_at")
    bootstrap = {key: active[key] for key in order if key in active}
    require(bootstrap == active, "unsupported activation schema")
    binding = {"schema": FIXED, "group": v["group"], "node": v["node"], "retained": pins, "bootstrap": bootstrap}
    return json.dumps(binding, separators=(",", ":")), listeners


def set_env(server, values):
    entries = server.setdefault("env", [])
    require(len(entries) == len({e["name"] for e in entries}), "ambiguous template environment")
    for key, value in values.items():
        found = next((e for e in entries if e["name"] == key), None)
        if found is None:
            entries.append({"name": key, "value": value})
        else:
            require("valueFrom" not in found, "cannot override a dynamic binding")
            found["value"] = value


def retain_diagnostic_selector(ds, manifest, policies, node):
    # Independent policy reconciliation can tighten the selector after
    # the last image release. Never reintroduce the wider historical scope.
    name = ds["metadata"]["name"] + "-asn-observation"
    owned = [o for o in manifest["items"] if o["kind"] == "NetworkPolicy" and o["metadata"]["name"] == name]
    if not owned:
        return
    prior = one(owned, "diagnostic policy")
    live = one((p for p in policies if p["metadata"]["name"] == name), "live diagnostic policy")
    require(not live["metadata"].get("deletionTimestamp") and live["metadata"]["namespace"] == ds["metadata"]["namespace"]
            and live["metadata"].get("uid") and live["spec"]["podSelector"] == ds["spec"]["selector"],
            "diagnostic policy does not match the Front controller")
    # Only retain a restriction that already applies. No live selector
    # changes here, so there is no old vs new Pod membership to evaluate.
    if prior["spec"] != live["spec"]:
        diagnostic_policy.policy_change(prior["spec"], live["spec"], [], ds["metadata"]["namespace"], node)
        prior["spec"]["podSelector"] = copy.deepcopy(ds["spec"]["selector"])


def separate_liveness(server):
    # A retired Front may have a stale Worker binding while its established
    # sockets are still serving. Only readiness depends on that binding.
    for field in ("startupProbe", "livenessProbe"):
        http = server[field]["httpGet"]
        require(http.get("port") == "health" and http.get("path") in ("/healthz", "/livez"),
                "unexpected Front process probe")
        http["path"] = "/livez"
    admission = server["readinessProbe"]["httpGet"]
    require(admission.get("path") == "/readyz" and admission.get("port") == "health", "missing Front admission probe")


def process_probes(pod):
    server = container(pod, "edge-front")
    for field in ("startupProbe", "livenessProbe", "readinessProbe"):
        http = server.get(field, {}).get("httpGet", {})
        path = "/readyz" if field == "readinessProbe" else "/livez"
        if http.get("path") != path or http.get("port") != "health":
            return False
    return True


def static_standby(pod):
    # Static bindings cannot follow a recycled Worker slot. A subsequent
    # activation can turn an otherwise healthy old process into a crash loop.
    if not pod:
        return False
    binding = environment(pod, "edge-front").get("FUGUE_EDGE_FRONT_WORKER_TRANSPORT")
    return json.loads(binding or "{}").get("schema") == "fugue.worker-transport-fixed/v1"


def sessions(v, pod, *, maximum=None):
    # Scheduling uses the actual count. Every mutation has an independent
    # limit and also requires both complete kernel inventories and listeners.
    raw = front.read_text("-n", v["namespace"], "exec", pod["metadata"]["name"], "-c", "edge-front",
                          "--", "cat", "/proc/net/tcp", "/proc/net/tcp6", activation_exec=True, timeout=16)
    require(len(raw) < 2 << 20, "old Front kernel TCP inventory is not bounded")
    if maximum is not None:
        return standby.check_sessions(raw, maximum)
    count = parking.retirable_tcp(raw)
    if not count:
        standby.check_sessions(raw, 0)
    return count


def isolation_guard(v, old, ds, probe):
    ref = owner(old)
    meta = ds["metadata"]
    serving = service_id(v["serving"])
    require(ref["uid"] == meta["uid"] and ref["name"] == meta["name"]
            and probe["spec"]["selector"] == v["serving"]["spec"]["selector"]
            and probe["metadata"]["annotations"].get(transport.FOLLOWS_SERVING) == serving["uid"],
            "standby must be independent of serving and probe transports")
    return {"schema": standby.PINNED_TRANSPORT, "namespace": v["namespace"], "node": v["node"],
             "group": v["group"], "address": v["address"], "daemonSet": meta["name"], "daemonSetUID": meta["uid"],
             "daemonSetGeneration": meta["generation"], "oldUID": handoff.obj_uid(old),
             "frontUID": handoff.obj_uid(v["tcp"]), "maxSessions": 0, "serving": serving,
             "probe": service_id(probe), "probeFollowsServing": True, "verifyImagesBeforeRoll": True}


def require_edge_placement(spec, node):
    # The hostname is also the release and image-verification boundary.
    # Use required affinity so the DaemonSet controller withdraws this
    # executor when Edge is disabled, independently of authoritative DNS.
    require(spec.get("nodeSelector") == {"kubernetes.io/hostname": node},
            "standby placement differs from the enrolled node")
    role = {"key": "fugue.io/role.edge", "operator": "In", "values": ["true"]}
    affinity = {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {
        "nodeSelectorTerms": [{"matchExpressions": [role]}]}}}
    require(spec.setdefault("affinity", affinity) == affinity, "unrecognized standby placement constraint")


def render(policy, v, previous, old, ds, probe, policies, retained=None):
    meta = ds["metadata"]
    binding, listeners = binding_for(policy, v, policies)
    guard = isolation_guard(v, old, ds, probe)
    guard["workerListeners"] = listeners
    if retained:
        guard["retainedDrain"] = retained
    if ds["status"]["numberReady"] == 0:
        guard["unready"] = True
    standby.validate(guard)
    standby.check_workload(guard, ds, [old])
    manifest = copy.deepcopy(previous)
    desired = one((item for item in manifest["items"] if item["kind"] == "DaemonSet"), "standby controller")
    require(desired["metadata"]["name"] == meta["name"], "changed standby identity")
    require(desired["spec"]["selector"] == ds["spec"]["selector"], "standby controller selector changed")
    retain_diagnostic_selector(ds, manifest, policies, v["node"])
    pod = desired["spec"]["template"]
    require_edge_placement(pod["spec"], v["node"])
    server = container(pod, "edge-front")
    separate_liveness(server)
    # Fleet transitions require the Front's default deadline handling. Only
    # the idle template changes. Never mutate a selected natural-only Front.
    server["env"] = [e for e in server["env"] if e["name"] != "FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE"]
    values = {"FUGUE_EDGE_FRONT_WORKER_TRANSPORT": binding,
              "FUGUE_EDGE_FRONT_HTTP_MODE": "tcp", "FUGUE_EDGE_FRONT_HTTP_LISTEN_ADDR": ":80"}
    for slot, ports in PORTS.items():
        prefix = "FUGUE_EDGE_FRONT_SLOT_" + slot.upper()
        values.update({prefix + "_HTTP_PORT": str(ports[0]), prefix + "_HTTPS_PORT": str(ports[1])})
    set_env(server, values)
    require(forwards_http(pod), "fixed Front must forward HTTP with PROXY protocol")
    server["image"] = "fugue-artifact://" + pod["metadata"]["labels"][COMPONENT]
    replaced = standby.worker_policies(guard, manifest)
    expected = standby.worker_ingress(guard, manifest, v["local"], policies)
    require({p["metadata"]["name"] for p in replaced} <= {p["metadata"]["name"] for p in expected},
            "standby cannot drop an existing grant")
    manifest["items"] = [item for item in manifest["items"] if item not in replaced] + expected
    return manifest, guard


def ready(pod):
    return any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"].get("conditions", []))


def diagnostic(pod):
    if len(pod["spec"]["containers"]) == 1:
        return None
    helper = container(pod, "diagnostic-renewer")
    volume = one((v for v in pod["spec"]["volumes"] if v["name"] == "passive-asn-trust"), "diagnostic trust")
    return {"renewerImage": helper["image"], "trustConfigMap": volume["configMap"]["name"]}


def pending_admission(pod):
    """A release can be installed before the issuer admits its image.
    This comparison only delays scheduling. Selection still proves the
    running backend, the mounted binding and the exact issuer Service.
    """
    if not diagnostic(pod):
        return None
    image = container(pod, "edge-front")["image"]
    try:
        binding, _, _ = enrollment.candidate_binding(pod, "front")
        status = {"workload": binding["name"], "installed": image, "declared": binding["image"]}
        if binding["image"] != image:
            return status
        # Another main push can see the declaration while its issuer job is still pending.
        released = enrollment.released_image(binding)
        if released != image:
            return {**status, "released": released}
    except enrollment.ProvisionError as exc:
        raise ValueError("invalid diagnostic Front admission evidence: " + str(exc)) from exc
    return None


def candidate(policy, v, pod):
    version = release_of(pod, "edge-front", policy, isolated_unready=not ready(pod))
    env = environment(pod, "edge-front")
    binding = json.loads(env.get("FUGUE_EDGE_FRONT_WORKER_TRANSPORT") or "{}")
    usable = (accepts(policy, "front", version, group=v["group"]) and binding.get("schema") == FIXED
              and binding.get("node") == v["node"] and binding.get("group") == v["group"]
              and bounded(pod) and forwards_http(pod))
    return {"podUID": handoff.obj_uid(pod), "version": version, "ready": ready(pod), "compatible": usable}


def declaration(policy, v, guard):
    pod = standby_front(v)
    require(pod, "missing isolated standby")
    version = candidate(policy, v, pod)["version"]
    release.require_upgrade(policy, version)
    previous, manifest = release.predecessor(v["namespace"], pod, version)
    workload = previous["workload"]
    require(workload["container"] == "edge-front" and workload["rolloutMode"] == "rolling",
            "unsupported standby release")
    ds = release.ingress.kubectl("get", "daemonset", "-n", v["namespace"], workload["name"], "-o", "json")
    policies = release.ingress.kubectl("get", "networkpolicies", "-n", v["namespace"], "-o", "json")
    require(not policies["metadata"].get("continue"), "incomplete ingress policy inventory")
    retained = None
    if guard:
        actor = policy["rollout"]["guardian"]
        retained = {"journalDigest": guard["journal"],
                    "guardian": {k: actor[k] for k in ("deployment", "source", "imageDigest")}}
    manifest, fence = render(policy, v, manifest, pod, ds, probe_service(v, v["services"]), policies["items"], retained)
    return release.component_files(policy, v, previous["component"], workload, previous["health"], manifest,
                                   fence, previous, version)


def check_standby(directory, component, policy, work, *, images=False):
    path = directory / "unselected-front.json"
    require(path.read_bytes() == (directory / "guard.json").read_bytes(), "standby guard changed")
    guard = standby.validate(json.loads(path.read_text()))
    if images:
        release.command(["python3", "-B", "-m", "scripts.verify_front_rollout_images", path, work / "execution",
                         "--component", component, "--revision", policy["target"]["revision"],
                         "--evidence", work / "images.json"], timeout=390)
    release.command(["python3", "-B", "-m", "scripts.check_unselected_front_roll", path,
                     "--target", guard["daemonSet"], "--namespace", guard["namespace"]], timeout=180)


def verify_http(address, host):
    # No CA order or tenant route is needed. A fresh unknown proof must
    # reach the challenge handler before any attempt to redirect to HTTPS.
    token = secrets.token_urlsafe(24)
    for path, status, location in (("/.well-known/acme-challenge/" + token, 404, None),
                                   ("/?http-check=" + token, 308, "https://" + host + "/?http-check=" + token)):
        conn = http.client.HTTPConnection(address, 80, timeout=6)
        try:
            conn.request("GET", path, headers={"Host": host, "Connection": "close"})
            response = conn.getresponse()
            require(response.status == status and response.getheader("Location") == location,
                    f"Front HTTP expected {status}, received {response.status}")
        finally:
            conn.close()


def selection(policy, v, action):
    """Bind exactly one selector update. The probe may only follow the public consumer."""
    parking.Cluster(v).no_worker_transaction()
    serving = v["serving"]
    probe = probe_service(v, v["services"])
    current_probe = selected(probe, v["local"], v["endpoints"])
    follow = action == "follow_probe"
    require(action in ("select_front", "follow_probe"), "unknown Front transition")
    require(probe["metadata"]["annotations"].get(transport.FOLLOWS_SERVING) == handoff.obj_uid(serving)
            and (current_probe == v["tcp"]) != follow, "probe baseline changed")
    baseline = probe if follow else serving
    pod = v["tcp"] if follow else standby_front(v)
    require(pod, "missing replacement executor")
    info = candidate(policy, v, pod)
    require(info["compatible"] and info["ready"], "replacement Front is not ready for rotation")
    version = info["version"]
    release.predecessor(v["namespace"], pod, version)
    require(handoff.ActiveCluster(v).native(pod, "--worker-fixed-rotation") == v["active"],
            "candidate did not prove the live activation")
    if not follow:
        verify_http(pod["status"]["podIP"], policy["probe"]["host"])
    labels = pod["metadata"]["labels"]
    selector = {key: labels[key] for key in serving["spec"]["selector"]}
    require(selector.get(NODE) == v["node"] and selector.get(COMPONENT) == labels[COMPONENT],
            "incomplete serving selector")
    meta = service_id(baseline)
    generation = meta["generation"]
    profile = {"schema": "fugue.front-observation/v1", "namespace": v["namespace"], "node": v["node"],
               "group": v["group"], "activationPath": handoff.STATE, "probes": policy["rollout"]["routes"],
               "samples": 3, "intervalSeconds": 10, "candidateSource": version["revision"],
               "legacySelector": baseline["spec"]["selector"], "candidateSelector": selector}
    config = {"schema": "fugue.front-executor-replacement/v2", "service": meta["name"], "serviceUID": meta["uid"],
              "address": v["address"], "expectedGeneration": generation, "generation": generation + 1,
              "rollbackGeneration": generation + 2, "verificationSeconds": 60, "observation": profile,
              "candidateAuthority": "node-worker-v1", "candidateImageDigest": version["digest"]}
    helper = diagnostic(pod)
    if helper:
        config["candidateDiagnostic"] = helper
    if follow:
        source = service_id(serving)
        config.update(schema=replacement.PROBE_FOLLOW, probePort=15443,
                      servingSource={"service": source["name"], "serviceUID": source["uid"],
                                     "generation": source["generation"], "podUID": info["podUID"]})
    return replacement.validate(config)


def probe_state(v):
    probe = probe_service(v, v["services"])
    consumer = selected(probe, v["local"], v["endpoints"])
    require(probe["metadata"]["annotations"].get(transport.FOLLOWS_SERVING) == handoff.obj_uid(v["serving"]),
            "probe belongs to a different serving Service")
    follows = probe["spec"]["selector"] == v["serving"]["spec"]["selector"]
    require(follows == (consumer == v["tcp"]), "ambiguous probe selector")
    return {**service_id(probe), "podUID": handoff.obj_uid(consumer), "follows": follows}


def verify_external(config, receipt, started):
    profile = config["observation"]
    expected = [(p["host"], p["path"]) for p in profile["probes"]]
    require(receipt["schema"] == "fugue.front-executor-external-evidence/v1"
            and receipt["declaration_digest"] == transport.digest(config)
            and receipt.get("listener_port") == config.get("probePort")
            and len(receipt["observations"]) == 5, "external evidence belongs to another change")
    before = front.timestamp(started)
    now = front.now()
    for sample in receipt["observations"]:
        at = front.timestamp(sample["at"])
        require(before < at <= now and (now - at).total_seconds() < 1800
                and [(r["host"], r["path"]) for r in sample["proofs"]] == expected,
                "stale or incomplete external samples")
        before = at
        for route in sample["proofs"]:
            proof = route["proof"]
            require(proof["edge"] == profile["node"] and proof["group"] == profile["group"]
                    and handoff.matches(handoff.DIGEST, proof["digest"]), "foreign route witness")


def service_digest(service, spec, annotations):
    meta = service["metadata"]
    return transport.digest([meta["uid"], meta.get("labels"), spec, annotations])


def selection_witness(config, evidence):
    # Keep only the expected public state and process identities. Re-observation
    # after job loss never needs permission to restore an old selector.
    previous = evidence["baseline"]
    spec, annotations = replacement.selected(config, previous)
    return {"service": service_digest(previous, spec, annotations),
            "source": transport.digest(evidence.get("serving_source")),
            "runtime": evidence["observations"].get("candidate_runtime")}


def verify_selection(v, attempt):
    config, expected = attempt["config"], attempt["selected"]
    live = probe_service(v, v["services"]) if "probePort" in config else v["serving"]
    require(service_digest(live, live["spec"], live["metadata"]["annotations"]) == expected["service"]
            and handoff.obj_uid(selected(live, v["local"], v["endpoints"])) == attempt["candidateUID"],
            "live Service or EndpointSlice differs from the verified selector")
    old, new = replacement.executors(config)
    require(handoff.obj_uid(old) == attempt["oldUID"] and handoff.obj_uid(new) == attempt["candidateUID"],
            "one of the two retained Fronts changed")
    require(transport.digest(replacement.serving_source(config, new)) == expected["source"],
            "serving Service or endpoint changed before final verification")
    replacement.require_candidate_runtime(config, new, {"candidate_runtime": expected["runtime"]})
    require(handoff.ActiveCluster(v).native(new, "--worker-fixed-rotation") == v["active"],
            "selected Front lost fixed rotation")
    if "probePort" not in config:
        verify_http(v["address"], config["observation"]["probes"][0]["host"])
