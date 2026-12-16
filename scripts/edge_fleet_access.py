"""Complete an existing, verified HTTP/3 Worker path without changing either workload."""
import time

from scripts import check_http3_ingress as ingress
from scripts import edge_fleet_release as release
from scripts import edge_fleet_worker as workers
from scripts import http3_worker_access as access
from scripts import reconcile_front_probe_transport as transport
from scripts.edge_fleet import PORTS, accepts, front, handoff, one, release_of, require, worker_on
from scripts.edge_fleet_ingress import owner

ACTION = "grant_listener_egress"


def missing(v, slot):
    member = worker_on(v["local"], slot)
    policies = access.inventory(v["namespace"])
    issue = access.path_issue(policies, [], member, slot, v["tcp"]["metadata"]["labels"],
                              v["listener"]["metadata"]["labels"])
    if not issue:
        return None
    return {"reason": issue, "slot": slot, "port": PORTS[slot][1], "podUID": handoff.obj_uid(member),
            "process": handoff.worker_process(member)}


def decision(facts, gap):
    action = ACTION if gap["reason"] == "listener_egress_missing" else "check_worker_ingress"
    return {**facts, "reason": gap["reason"], "path": gap, "next": action}


def verified_policy(forward, policies, pod):
    """Bind the actual object to the release, including ancillary resource ownership."""
    ref = owner(pod)
    name = ref["name"]
    controller = one((o for o in forward["items"] if o["kind"] == "DaemonSet"), "recorded DaemonSet")
    require(ref["apiVersion"] == "apps/v1" and ref.get("uid") and controller["metadata"]["name"] == name,
            "unrecognized network policy owner")
    declared = one((o for o in forward["items"] if o["kind"] == "NetworkPolicy"
                    and o["metadata"]["name"] == name), "recorded policy for " + name)
    live = one((o for o in policies if o["metadata"]["name"] == name), "live policy for " + name)
    meta = live["metadata"]
    require(meta.get("uid") and meta.get("resourceVersion") and not meta.get("deletionTimestamp")
            and meta["namespace"] == declared["metadata"]["namespace"] == pod["metadata"]["namespace"]
            and live["spec"] == declared["spec"]
            and live["spec"]["podSelector"] == controller["spec"]["selector"]
            and meta.get("labels", {}) == declared["metadata"].get("labels", {}),
            "network policy differs from the verified release")
    for key in ("fugue.pro/production-config-sha", "fugue.pro/release-plan-digest", "fugue.pro/artifact-receipt-digest"):
        require(meta["annotations"][key] == declared["metadata"]["annotations"][key] == pod["metadata"]["annotations"][key],
                "network policy release evidence changed")
    pin = {key: meta[key] for key in ("name", "uid", "generation", "resourceVersion")}
    return pin, live["spec"]


def declaration(policy, v, gap, tool):
    """Only the missing Pod grant is additive. Both base policies must already isolate their endpoints."""
    slot = gap["slot"]
    policies = access.inventory(v["namespace"])
    require(gap["reason"] == "listener_egress_missing", "Worker ingress requires a verified component release")
    member, listener = worker_on(v["local"], slot), v["listener"]
    require(handoff.worker_process(member) == gap["process"] and handoff.obj_uid(member) == gap["podUID"]
            and gap["port"] == PORTS[slot][1], "Worker path changed")
    version = release_of(member, "edge", policy)
    require(accepts(policy, "worker", version, group=v["group"])
            and accepts(policy, "http3", v["versions"]["http3"], group=v["group"])
            and member["status"]["hostIP"] == listener["status"]["hostIP"] == v["address"]
            and not listener["spec"].get("hostNetwork") and handoff.process(member, "caddy")["ready"],
            "unverified Worker or listener on the serving node")
    prior, forward = workers.verified_worker(policy, member, tool)
    target = prior["workerTarget"]
    require(target["slot"] == slot and target["scope"] == "node"
            and all(target[k] == v[k] for k in ("node", "nodeUID", "group")),
            "Worker installation is not bound to this slot and physical node")
    ann = listener["metadata"]["annotations"]
    _, previous = release.predecessor(v["namespace"], listener, v["versions"]["http3"],
                                      plan_digest=ann["fugue.pro/release-plan-digest"])
    source, base = verified_policy(previous, policies, listener)
    dest, inbound = verified_policy(forward, policies, member)
    require(source["name"] == v["workload"], "foreign listener controller")
    services = [o for o in previous["items"] if o["kind"] == "Service"]
    require({s["metadata"]["name"] for s in services} == {v["workload"], v["workload"] + "-health"}
            and len(services) == 2, "expected verified UDP and health Services")
    endpoints = {}
    for svc in services:
        live = one((o for o in v["services"] if o["metadata"]["name"] == svc["metadata"]["name"]), "listener Service")
        endpoints[live["metadata"]["name"]] = handoff.obj_uid(live)
        require(not live["metadata"].get("deletionTimestamp") and not live["spec"].get("publishNotReadyAddresses")
                and all(live["spec"].get(k) == value for k, value in svc["spec"].items()), "listener Service changed")
    labels = {k: listener["metadata"]["labels"][k] for k in access.IDENTITY}
    selector = {"matchLabels": labels}
    require(access.path_issue(policies, [], member, slot, v["tcp"]["metadata"]["labels"], labels)
            == gap["reason"], "effective network path changed")
    rule = access.egress_rule(member, slot, labels)
    require(base["podSelector"] == selector and "Egress" in base["policyTypes"]
            and inbound["podSelector"] == rule["to"][0]["podSelector"]
            and access.grants(inbound["ingress"], "from", labels, gap["port"]),
            "release policies do not isolate the serving pair")
    # A different Pod may now own the old host port. The original image
    # release must already authorize this node address and HTTPS port.
    require(any({"ipBlock": {"cidr": v["address"] + "/32"}} in entry.get("to", [])
                and entry.get("ports") == rule["ports"] for entry in base["egress"]),
            "listener never authorized this fixed HTTPS address")
    ref = owner(member)
    suffix = transport.digest([v["nodeUID"], owner(listener)["uid"], ref["uid"], rule])[7:39]
    name = "fugue-http3-worker-" + suffix
    require(not any(p["metadata"]["name"] == name for p in policies), "existing Worker grant needs review")
    grant = {"apiVersion": "networking.k8s.io/v1", "kind": "NetworkPolicy",
             "metadata": {"name": name, "namespace": v["namespace"],
                          "labels": {"app.kubernetes.io/managed-by": "fugue-edge-fleet"},
                          "ownerReferences": [{k: ref[k] for k in ("apiVersion", "kind", "name", "uid")}]},
             "spec": {"podSelector": selector, "policyTypes": ["Egress"], "egress": [rule]}}
    access.require_paths(policies, [grant], {slot: member}, v["tcp"]["metadata"]["labels"], labels)
    return {"source": source, "destination": dest, "grant": grant, "services": endpoints}


def verify_grant(expected, observed):
    meta = observed["metadata"]
    require(not meta.get("deletionTimestamp") and all(meta.get(k) == value for k, value in expected["metadata"].items())
            and observed["spec"] == expected["spec"], "listener grant identity or scope changed")


def create(config, *, preview):
    grant = config["grant"]
    flags = ["--dry-run=server"] if preview else []
    result = transport.kubectl("create", "-f", "-", "-o", "json", *flags, body=front.canonical(grant))
    verify_grant(grant, result)
    if not preview:
        require(result["metadata"].get("uid"), "listener grant has no identity")
        return handoff.obj_uid(result)


def wait_ready(attempt):
    """Kubelet readiness precedes EndpointSlice propagation and Worker sampling."""
    cfg = attempt["config"]
    ns = cfg["grant"]["metadata"]["namespace"]
    release.command(["kubectl", "wait", "-n", ns, "--for=condition=Ready", "--timeout=120s",
                     "pod/" + attempt["listener"]], timeout=130)
    for delay in (0, 3, 6, 12):
        if delay:
            time.sleep(delay)
        inventory = ingress.kubectl("get", "endpointslices", "-n", ns, "-o", "json")
        require(not inventory["metadata"].get("continue"), "incomplete listener endpoints")
        for name, uid in cfg["services"].items():
            service = {"metadata": {"name": name, "uid": uid}}
            pod_uid = attempt["before"]["listener"]["podUID"]
            ingress.service_endpoint(service, inventory["items"], pod_uid, require_ready=False)
            try:
                ingress.service_endpoint(service, inventory["items"], pod_uid)
            except ValueError:
                break
        else:
            return
    raise ValueError("listener endpoints did not become ready")


def observed(v, row, attempt):
    if "witness" not in row or v.get("listenerUnready"):
        return False
    cfg = attempt["config"]
    require(transport.digest(cfg) == attempt["input"], "changed listener grant declaration")
    expected = cfg["grant"]
    services = {s["metadata"]["name"]: handoff.obj_uid(s) for s in v["services"]}
    require(all(services.get(k) == uid for k, uid in cfg["services"].items()), "listener Service replaced")
    policies = access.inventory(v["namespace"])
    live = {p["metadata"]["name"]: p for p in policies}
    for pin in (cfg["source"], cfg["destination"]):
        meta = live[pin["name"]]["metadata"]
        require(not meta.get("deletionTimestamp") and all(meta[k] == value for k, value in pin.items()),
                "base policy changed while restoring HTTP/3")
    grant = live.get(expected["metadata"]["name"])
    if not grant:
        return False
    verify_grant(expected, grant)
    uid = handoff.obj_uid(grant)
    require(uid and attempt.get("grantUID", uid) == uid, "listener grant was replaced")
    slot = attempt["path"]["slot"]
    member = worker_on(v["local"], slot)
    require(handoff.obj_uid(member) == attempt["path"]["podUID"]
            and handoff.worker_process(member) == attempt["path"]["process"], "Worker changed during access verification")
    access.require_paths(policies, [], {slot: member}, v["tcp"]["metadata"]["labels"], v["listener"]["metadata"]["labels"])
    attempt["grantUID"] = uid
    return True
