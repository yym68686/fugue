"""Bounded retirement of an isolated Front after both ingress paths moved.

This action never changes a release, a selector or a Worker. The DaemonSet
recreates its own Pod at the same revision. A later image rollout must still
pass the ordinary zero-session guard.
"""
import datetime
from contextlib import ExitStack

from scripts import check_unselected_front_roll as standby
from scripts import edge_fleet_front as fronts
from scripts import edge_fleet_release as release
from scripts import reconcile_front_probe_transport as transport
from scripts import retire_front_hostport as parking
from scripts.edge_fleet import COMPONENT, bounded, eligibility, front, handoff, node_key, release_of, require
from scripts.edge_fleet_ingress import owner

from scripts.edge_fleet_plan import RETIRE as ACTION


def route_check(policy, v):
    for route in policy["rollout"]["routes"]:
        front.stable_proof_pair(v["address"], 15443, route["host"], route["path"], v["node"], v["group"])


def snapshot(v, pod, scope):
    old, serving = standby.snapshot(scope, parking.Cluster(scope))
    require(standby.identity(old) == standby.identity(pod) and standby.identity(serving) == standby.identity(v["tcp"]),
            "Front process changed during retirement")
    return old


def observe(policy, v, pod, previous, before, count):
    ref = owner(pod)
    ds = parking.Cluster(v).get("daemonset", ref["name"])
    scope = standby.validate(fronts.isolation_guard(v, pod, ds, fronts.probe_service(v, v["services"])))
    pin = transport.digest([v["nodeUID"], before, scope, front.process_identity(pod), policy["rollout"]["routes"]])
    interval = datetime.timedelta(seconds=policy["rollout"]["frontDrainSeconds"])
    if previous and previous["pin"] == pin:
        start = front.timestamp(previous["start"])
        require(previous["scope"] == scope and front.timestamp(previous["deadline"]) == start + interval,
                "invalid Front retirement deadline")
        return previous, front.now() >= start + interval
    route_check(policy, v)
    snapshot(v, pod, scope)
    start = front.now()
    return {"pin": pin, "start": start.isoformat(), "deadline": (start + interval).isoformat(),
            "sessionsAtStart": count, "scope": scope}, False


def remaining(v, pod, drain):
    count = fronts.sessions(v, pod, maximum=drain["sessionsAtStart"])
    require(count > 0, "old Front is already idle")
    path = f"/api/v1/namespaces/{v['namespace']}/pods/{pod['metadata']['name']}:7831/proxy/edge/tcp-connections"
    value = front.read("get", "--raw", path)
    active = value["active"]
    start = front.timestamp(drain["start"])
    limit = (front.timestamp(drain["deadline"]) - start).total_seconds() * 1000
    require(value["count"] == len(active) == count and len({c["id"] for c in active}) == count,
            "kernel and Front disagree on retained connections")
    require(all(c["id"] and front.timestamp(c["started_at"]) <= start and c["elapsed_ms"] >= limit for c in active),
            "a retained connection is newer than the verified cutover")
    return {"count": count, "connections": transport.digest(sorted(c["id"] for c in active))}


def eviction(pod):
    meta = pod["metadata"]
    require(meta["uid"] and meta["resourceVersion"] and not meta.get("deletionTimestamp"), "unfenced old Front")
    return {"apiVersion": "policy/v1", "kind": "Eviction",
            "metadata": {"name": meta["name"], "namespace": meta["namespace"]},
            "deleteOptions": {"preconditions": {k: meta[k] for k in ("uid", "resourceVersion")}}}


def submit(request, *, preview):
    meta = request["metadata"]
    path = f"/api/v1/namespaces/{meta['namespace']}/pods/{meta['name']}/eviction"
    if preview:
        path += "?dryRun=All"
    result = transport.kubectl("create", "--raw", path, "-f", "-", body=front.canonical(request))
    require(result["status"] == "Success", "isolated Front eviction was not accepted")


def plan(policy, v, drain):
    old = fronts.standby_front(v)
    require(front.now() >= front.timestamp(drain["deadline"]) and bounded(old) and fronts.ready(old),
            "no expired bounded Front")
    old = snapshot(v, old, drain["scope"])
    version = release_of(old, "edge-front", policy)
    release.predecessor(v["namespace"], old, version)
    config = {"drain": drain, "component": old["metadata"]["labels"][COMPONENT], "version": version,
              "request": eviction(old), "process": front.process_identity(old),
              "node": node_key(v["inventory"]), "worker": v["worker"]["metadata"]["name"]}
    remaining(v, old, drain)
    return config


def execute(policy, config, before):
    drain = config["drain"]
    scope, component = drain["scope"], config["component"]
    cluster = parking.Cluster(scope)
    locks = [
        ("fugue-production-" + component, {"app.kubernetes.io/managed-by": "fugue-declarative-release",
                                           "fugue.pro/component": component}, 900),
        ("fugue-authority-" + scope["group"], {"app.kubernetes.io/managed-by": "fugue-release-guardian",
                                               "fugue.pro/group": scope["group"]}, 120),
    ]
    with ExitStack() as cleanup:
        held = []
        for args in locks:
            lock = cluster.lock(*args)
            cleanup.callback(cluster.unlock, lock)
            held.append(lock)
        route_check(policy, scope)
        old, selected = standby.snapshot(scope, cluster)
        node = cluster.get("node", scope["node"])
        worker = cluster.get("pod", config["worker"])
        require(node_key(node) == config["node"] and not eligibility(node)
                and handoff.obj_uid(worker) == before["workerUID"]
                and handoff.worker_process(worker) == before["workerProcess"]
                and all(handoff.process(worker, name)["ready"] for name in ("edge", "caddy")),
                "physical node or serving Worker changed during retirement")
        require(transport.digest(handoff.process(selected, "edge-front")) == before["frontProcess"]
                and transport.digest(front.state(cluster.profile, selected)) == before["activation"]
                and front.process_identity(old) == config["process"] and eviction(old) == config["request"]
                and front.now() >= front.timestamp(drain["deadline"]), "retirement authority changed")
        evidence = remaining(scope, old, drain)
        for lock in held:
            cluster.held(lock)
        submit(config["request"], preview=False)
        evidence["acceptedAt"] = front.now().isoformat()
    ns = scope["namespace"]
    release.command(["kubectl", "wait", "-n", ns, "--for=delete", "--timeout=120s",
                     "pod/" + old["metadata"]["name"]], timeout=130)
    release.command(["kubectl", "wait", "-n", ns, "--for=jsonpath={.status.numberReady}=1", "--timeout=180s",
                     "daemonset/" + scope["daemonSet"]], timeout=190)
    return evidence


def observed(policy, v, config):
    scope = config["drain"]["scope"]
    if any(handoff.obj_uid(p) == scope["oldUID"] for p in v["local"]):
        return False
    pod = fronts.standby_front(v)
    if not pod or not fronts.ready(pod) or owner(pod)["uid"] != scope["daemonSetUID"]:
        return False
    if (fronts.service_id(v["serving"]) != scope["serving"]
            or fronts.service_id(fronts.probe_service(v, v["services"])) != scope["probe"]
            or pod["metadata"]["labels"][COMPONENT] != config["component"]
            or release_of(pod, "edge-front", policy) != config["version"]):
        return False
    release.predecessor(v["namespace"], pod, config["version"])
    route_check(policy, v)
    snapshot(v, pod, {**scope, "oldUID": handoff.obj_uid(pod)})
    return fronts.sessions(v, pod, maximum=0) == 0
