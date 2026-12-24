"""Publish or move the one private TCP route to the verified active Worker."""
import ipaddress
import json
import os
import re
import subprocess
import time
import zipfile

from scripts import edge_fleet_access as access
from scripts import edge_fleet_gateway as gateway
from scripts import edge_fleet_worker as workers
from scripts import edge_fleet_release as release
from scripts import edge_host_standalone as host
from scripts.edge_host_enrollment import last_edit
from scripts import reconcile_front_probe_transport as transport
from scripts import retire_front_hostport as parking
from scripts.check_http3_ingress import service_endpoint
from scripts.edge_fleet import COMPONENT, GROUP, NODE, SLOT, front, handoff, one, require, selected
from scripts.edge_fleet_ingress import owner
from scripts.edge_gateway_pair import canonical, digest, private_address, PAIRING

ACCESS = PAIRING.with_name("gateway-access.json")
SCHEMA = "fugue.edge-gateway-access/v1"


def same_activation(previous, desired):
    return previous["worker"]["activation"] == desired["worker"]["activation"]


def transition(previous, desired, binding):
    if desired == previous:
        return None
    handoff.fields(desired, "schema generation action pair worker" + (" replace" if "replace" in desired else ""))
    require(desired["schema"] == previous["schema"] == SCHEMA and type(desired["generation"]) is int
            and desired["generation"] == previous["generation"] + 1 and desired["action"] == "publish",
            "invalid gateway access generation")
    pair = binding["pair"]
    require(binding["action"] == "bind-peer" and desired["pair"] == digest(canonical(pair)) and
            private_address(pair["sender_ip"]) and private_address(pair["receiver_ip"]) and
            ipaddress.ip_address(pair["receiver_ip"]).version == ipaddress.ip_address(pair["sender_ip"]).version
            and pair["sender_ip"] != pair["receiver_ip"] and 1024 <= pair["port"] <= 65535,
            "gateway was not paired on distinct private addresses")
    if previous.get("action") == "publish":
        require("replace" in desired, "pin the existing Service and network policy")
    if "replace" in desired:
        old = desired["replace"]
        handoff.fields(old, "serviceUID networkPolicyUID")
        require(all(handoff.matches(handoff.UID, value) for value in old.values())
                and previous["action"] == "publish" and previous["pair"] == desired["pair"]
                and previous.get("replace", old)["serviceUID"] == old["serviceUID"],
                "expected an exact predecessor on the same private gateway")
        before, after = previous["worker"], desired["worker"]
        if same_activation(previous, desired):
            require(before != after and after == dict(before, process=after["process"])
                    and handoff.matches(handoff.DIGEST, after["process"]),
                    "only the process can change within a gateway activation")
        else:
            require(before["activation"] < after["activation"] and before["controllerUID"] != after["controllerUID"],
                    "expected a later activation on a different controller")
    return pair


def worker_identity(v):
    member = v["worker"]
    return {"podUID": handoff.obj_uid(member), "controllerUID": owner(member)["uid"],
            "process": handoff.worker_process(member), "activation": v["active"]["generation"],
            **v["versions"]["worker"]}


def scope(policy, v, binding, desired):
    pair = binding["pair"]
    assignment = gateway.assignment(policy,v)
    require(assignment and assignment["pair"] == desired["pair"] and pair["receiver"] == v["node"]
            and binding["members"]["receiver"]["nodeUID"] == v["nodeUID"] and pair["group"] == v["group"]
            and gateway.matches(assignment,v["worker"]["spec"]) and worker_identity(v) == desired["worker"],
            "gateway needs this exact active Worker and paired directory")
    return {k:v[k] for k in ("node","nodeUID","group")}


def resources(v, pair, pair_hash):
    member = v["worker"]
    ref = owner(member)
    labels = member["metadata"]["labels"]
    selector = {k:labels[k] for k in (COMPONENT,GROUP,NODE,SLOT)}
    require(selector[NODE] == v["node"] and selector[GROUP] == v["group"]
            and selector[SLOT] == v["active"]["active_slot"], "wrong Worker selector")
    name = "fugue-edge-gateway-" + transport.digest([pair_hash, ref["uid"]])[7:39]
    metadata = {"name": name, "namespace": v["namespace"],
                "labels": {"app.kubernetes.io/managed-by": "fugue-edge-fleet"},
                "ownerReferences": [{k:ref[k] for k in ("apiVersion","kind","name","uid")}]}
    port = {"protocol":"TCP","port":pair["port"]}
    source = str(ipaddress.ip_network(pair["sender_ip"]))
    grant = {"apiVersion": "networking.k8s.io/v1", "kind":"NetworkPolicy","metadata":metadata,
             "spec":{"podSelector":{"matchLabels":selector},"policyTypes":["Ingress"],
                     "ingress":[{"from":[{"ipBlock":{"cidr":source}}],"ports":[port]}]}}
    service = {"apiVersion":"v1","kind":"Service","metadata":metadata,
               "spec":{"type":"ClusterIP","selector":selector,"externalIPs":[pair["receiver_ip"]],
                       "externalTrafficPolicy":"Local","internalTrafficPolicy":"Local",
                       "ports":[{**port,"name":"gateway","targetPort":pair["port"]}]}}
    return grant,service


def verify_service(expected, live):
    meta=live["metadata"]
    require(not meta.get("deletionTimestamp") and all(meta.get(k)==v for k,v in expected["metadata"].items())
            and transport.service_projection(expected["spec"],probe=True) ==
            transport.service_projection(live["spec"],probe=True),
            "different receiver, address or traffic policy")


def collision_free(service, services, prior=None):
    ip, = service["spec"]["externalIPs"]
    port, = service["spec"]["ports"]
    for other in services:
        if prior and handoff.obj_uid(other) == prior["uid"]:
            continue
        spec=other["spec"]
        if ip in spec.get("externalIPs",[]):
            require(not any(p["port"]==port["port"] and p.get("protocol","TCP")=="TCP" for p in spec["ports"]),
                    "private address and port already assigned")


def create(service, *, preview):
    flags = ["--dry-run=server"] if preview else []
    live = transport.kubectl("create","-f","-","-o","json",*flags,body=front.canonical(service))
    verify_service(service,live)
    return live


def sender_window(binding, now):
    """Use the withdrawn process that the enrolled updater actually observed."""
    sender = binding["members"]["sender"]
    intent = host.transition(host.read(host.HOSTS))
    waiting = {"state": "gateway_sender_not_withdrawn"}
    if not intent or intent["action"] != "verify-host":
        return waiting
    if intent["machine"] != sender["machine"] or intent["nodeUID"] != sender["nodeUID"]:
        return waiting
    require(intent["gateway"] == digest(canonical(binding["pair"])), "sender was verified for another gateway")
    head = os.environ["FUGUE_FLEET_COMMIT"]
    if last_edit(head, host.HOSTS) == head:
        # This push has not yet executed the independent host lane.
        return waiting
    commit, proof = host.published_receipt(os.environ["FUGUE_FLEET_REPOSITORY"], head, host.HOSTS)
    require(proof["head"] == commit and proof["action"] == intent["action"] and
            all(proof[k] == intent[k] for k in ("machine", "detachment", "fence")),
            "wrong sender withdrawal receipt")
    if "admission" in proof:
        return waiting
    selected = proof["selected"]
    live = selected["live"]
    host.check_target(selected, host.selection(intent, live["current"]["configuration"]))
    withdrawal = host.verified_withdrawal(proof)
    deadline = withdrawal["discoveryExpiresAtUnix"]
    if not withdrawal["idle"]:
        return dict(state="gateway_sender_draining", withdrawal=withdrawal, deadline=deadline, head=commit)
    return {"state": "drained" if now >= deadline else "gateway_sender_cache_live",
            "deadline": deadline, "head": commit, "receipt": digest(canonical(proof))}


def receiver_window(policy, v, action):
    """A public slot change also disables the old Worker's private dispatch."""
    assignment = gateway.assignment(policy, v)
    if not assignment:
        return None
    current = host.read(ACCESS)
    if current["action"] != "publish":
        return None
    binding = host.read(PAIRING)
    require(binding["action"] == "bind-peer" and current["pair"] == assignment["pair"] == digest(canonical(binding["pair"])),
            "gateway access and receiver binding differ")
    if worker_identity(v) != current["worker"]:
        # Never reclaim the old slot while it still owns the private Service.
        return {"state": "gateway_selection_pending"}
    scope(policy, v, binding, current)
    if action == "handoff_worker":
        try:
            return sender_window(binding, time.time())
        except (KeyError, IndexError, TypeError, ValueError, OSError, subprocess.SubprocessError, zipfile.BadZipFile) as exc:
            # A missing receipt blocks the next rotation. It does not
            # invalidate another transition already confirmed on the wire.
            return {"state": "gateway_evidence_unavailable", "error": type(exc).__name__}
    return None


def verify_existing(v, pair, pair_hash, pins, policies, live):
    grant, service = resources(v, pair, pair_hash)
    policy = one((p for p in policies if handoff.obj_uid(p) == pins["networkPolicyUID"]), "previous gateway grant")
    access.verify_grant(grant, policy)
    # The Service retains its original name across all rotations.
    service["metadata"] = dict(service["metadata"], name=live["metadata"]["name"])
    verify_service(service, live)
    return handoff.obj_uid(policy)


def confirm_restart(v, pair, previous, pins, policies):
    """A new process in the same Pod can be observed without moving its Service."""
    pod, before = v["worker"], previous["worker"]
    ids = {}
    for name in ("edge", "caddy"):
        current = handoff.pin_image(pod, name, before["revision"], before["digest"])
        ids[name] = [current["id"]]
        status = one((s for s in pod["status"]["containerStatuses"] if s["name"] == name), name)
        last = status.get("lastState", {}).get("terminated", {})
        if current["restarts"] > 0 and last.get("containerID") and last.get("finishedAt"):
            require(front.timestamp(last["finishedAt"]) <= front.timestamp(current["started_at"]),
                    "inconsistent gateway restart history")
            ids[name].append(last["containerID"])
    history = {handoff.worker_process_digest(edge, caddy) for edge in ids["edge"] for caddy in ids["caddy"]}
    require(before["process"] in history,
            "previous gateway process is absent from container history")
    live = one((s for s in v["services"] if handoff.obj_uid(s) == pins["serviceUID"]), "existing gateway Service")
    require(selected(live, v["local"], v["endpoints"]) == pod, "restarted gateway is not the sole ready endpoint")
    grant_uid = verify_existing(v, pair, previous["pair"], pins, policies, live)
    return {"service": live["metadata"]["name"], "serviceUID": handoff.obj_uid(live),
            "networkPolicyUID": grant_uid, "pair": previous["pair"], "worker": worker_identity(v)}


def predecessor(v, pair, previous, pins, policies):
    """Bind the live private endpoint to the very Worker the Guardian drained."""
    proof = workers.head(v, parking.Cluster(v))
    require(proof, "private receiver requires a completed public handoff")
    drain, journal = proof
    live = one((s for s in v["services"] if handoff.obj_uid(s) == pins["serviceUID"]), "previous gateway Service")
    pod = selected(live, v["local"], v["endpoints"], require_ready=False)
    expected = journal["expected"]
    version = {"revision": expected["worker_source_commit"], "digest": expected["worker_image_digest"]}
    old = dict(v, worker=pod, active=expected, versions={"worker": version})
    identity = worker_identity(old)
    require(identity == previous["worker"] and identity["podUID"] == journal["predecessor_worker_uid"]
            and identity["process"] == journal["predecessor_process"],
            "private Service did not select the drained Worker")
    verify_existing(old, pair, previous["pair"], pins, policies, live)
    meta = live["metadata"]
    return {"uid": meta["uid"], "name": meta["name"], "resourceVersion": meta["resourceVersion"],
            "owners": meta["ownerReferences"], "selector": live["spec"]["selector"], "drain": drain,
            "worker": identity, "pair": previous["pair"]}


def select_receiver(service, prior, *, preview):
    if not prior:
        return create(service, preview=preview)
    meta = service["metadata"]
    require(meta["name"] == prior["name"], "private Service identity changed")
    # Only owner and selector move, together. Never allocate another IP or
    # bind two Services to the private address, even during recovery.
    patch = [
        {"op": "test", "path": "/metadata/uid", "value": prior["uid"]},
        {"op": "test", "path": "/metadata/resourceVersion", "value": prior["resourceVersion"]},
        {"op": "test", "path": "/metadata/ownerReferences", "value": prior["owners"]},
        {"op": "test", "path": "/spec/selector", "value": prior["selector"]},
        {"op": "replace", "path": "/metadata/ownerReferences", "value": meta["ownerReferences"]},
        {"op": "replace", "path": "/spec/selector", "value": service["spec"]["selector"]},
    ]
    flags = ["--dry-run=server"] if preview else []
    live = transport.kubectl("patch", "service", meta["name"], "-n", meta["namespace"], "--type=json",
                             "--patch-file", "-", "-o", "json", *flags, body=front.canonical(patch))
    require(handoff.obj_uid(live) == prior["uid"], "private Service was replaced")
    verify_service(service, live)
    return live


def eligible(prior, row, key):
    # Only attempts are durable. A new engine may have no stored node rows.
    # Both admission and execution must use a decision for their own view.
    require(not prior or prior["phase"] == "verified", "unresolved gateway receiver operation")
    require(row and all(row.get(k) == v for k, v in key.items()) and row.get("reason") == "verified"
            and row.get("next") == "observe" and row.get("selection") and row.get("witness"),
            "gateway receiver has not completed Fleet convergence")


def prepare(policy, state, views, tool, *, base, head, list_items):
    desired = json.loads(ACCESS.read_bytes())
    if desired["action"] == "disabled":
        return None
    require(re.fullmatch("[a-f0-9]{40}", base), "missing gateway predecessor")
    previous = json.loads(subprocess.check_output(["git", "show", base+":"+str(ACCESS)]))
    binding = json.loads(PAIRING.read_bytes())
    pair = transition(previous, desired, binding)
    if not pair:
        return None
    require(release.command(["git", "rev-parse", "FETCH_HEAD"]) == head and
            release.command(["git", "diff", "--name-only", base, head]) == str(ACCESS),
            "gateway admission requires its own current main declaration")
    uid = binding["members"]["receiver"]["nodeUID"]
    key = {"node":pair["receiver"], "nodeUID":uid, "group":pair["group"]}
    row = state["nodes"].get(uid)
    eligible(state["attempts"].get(uid), row, key)
    initial = views.get(uid)
    require(initial and all(row["capabilities"].values()) and scope(policy, initial, binding, desired) == key,
            "receiver no longer selected")
    prior, forward, _ = workers.verified_worker(policy, initial["worker"], tool)
    target = prior["workerTarget"]
    require(target["scope"] == "node" and target["slot"] == initial["active"]["active_slot"]
            and all(target[k] == val for k,val in key.items()), "unverified gateway controller")
    policies = list_items("networkpolicies", "-n", policy["namespace"])
    pin, _ = access.verified_policy(forward, policies, initial["worker"])
    # Bind the stable identity of both public listeners and the independent
    # witness. Timestamps and resource usage samples naturally change.
    evidence = {k: row["witness"][k] for k in ("host", "proof", "body", "altSvc")}
    plan = {"base":base, "head":head, "key":key, "desired":desired, "policy":pin,
            "selection":row["selection"], "witness":evidence}
    grant, service = resources(initial, pair, desired["pair"])
    former = window = None
    if "replace" in desired:
        window = sender_window(binding, time.time())
        require(window["state"] == "drained", "verify gateway sender withdrawal and wait for discovery expiry")
        if same_activation(previous, desired):
            confirmed = confirm_restart(initial, pair, previous, desired["replace"], policies)
            collision_free(service, list_items("services", "-A"), {"uid": confirmed["serviceUID"]})
            return {**plan, "confirmed": confirmed, "sender": window}
        former = predecessor(initial, pair, previous, desired["replace"], policies)
        service["metadata"] = dict(service["metadata"], name=former["name"])
    collision_free(service, list_items("services", "-A"), former)
    access.create({"grant":grant}, preview=True)
    select_receiver(service, former, preview=True)
    return {**plan, "grant":grant, "service":service, "former":former, "sender":window}


def publish(policy, state, args, plan, *, head, current, decide, list_items, write):
    # This runs in a new process. Never certify the target by reloading a
    # cached "verified" row, or rely on plan having stored any observations.
    key = plan["key"]
    uid = key["nodeUID"]
    view, caps = current(policy, key)
    row = decide(policy, view, caps, {}, args.probe)
    fresh = {"attempts": state["attempts"], "nodes": {uid: row}}
    observed = prepare(policy, fresh, {uid: view}, args.tool, base=plan["base"], head=head, list_items=list_items)
    require(observed == plan, "private access changed after archival")
    if "confirmed" in observed:
        write(args.work/"gateway-selected.json", {**observed["confirmed"], "head": head})
        return
    ns = policy["namespace"]
    desired, grant, service = plan["desired"], plan["grant"], plan["service"]
    binding = json.loads(PAIRING.read_bytes())

    def check():
        view, caps = current(policy, plan["key"])
        require(all(caps.values()) and scope(policy, view, binding, desired) == plan["key"],
                "gateway receiver no longer selected")
        return view

    policy_uid = access.create({"grant":grant}, preview=False)
    receipt = {"pair":desired["pair"], "worker":desired["worker"], "head":head, "networkPolicyUID":policy_uid}
    write(args.work/"gateway-granted.json", receipt)
    verified = check()
    former = plan["former"]
    if former:
        policies = list_items("networkpolicies", "-n", ns)
        require(predecessor(verified, binding["pair"], former, desired["replace"], policies) == former,
                "gateway predecessor changed before selection")
    collision_free(service, list_items("services", "-A"), former)
    live = select_receiver(service, former, preview=False)
    name = service["metadata"]["name"]
    receipt = {**receipt, "service":name, "serviceUID":handoff.obj_uid(live)}
    write(args.work/"gateway-created.json", receipt)
    for delay in (1,3,6,10,15):
        time.sleep(delay)
        slices = list_items("endpointslices", "-n", ns, "-l", "kubernetes.io/service-name="+name)
        try:
            service_endpoint(live, slices, desired["worker"]["podUID"])
        except ValueError:
            # An existing Service can still report its previous endpoint.
            continue
        break
    view = check()
    service_after = one((s for s in view["services"] if s["metadata"]["name"] == name), "gateway Service")
    verify_service(service, service_after)
    policy_name = grant["metadata"]["name"]
    grant_after = one(list_items("networkpolicies", "-n", ns, "--field-selector", "metadata.name=" + policy_name),
                      "gateway policy")
    access.verify_grant(grant, grant_after)
    require(handoff.obj_uid(grant_after) == policy_uid and handoff.obj_uid(service_after) == receipt["serviceUID"]
            and selected(service_after, view["local"], view["endpoints"]) == view["worker"],
            "gateway selected a different endpoint")
    write(args.work/"gateway-selected.json", receipt)
