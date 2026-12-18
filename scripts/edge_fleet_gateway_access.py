"""Publish one private TCP route only after the paired Worker owns the node."""
import ipaddress
import json
import re
import subprocess
import time

from scripts import edge_fleet_access as access
from scripts import edge_fleet_gateway as gateway
from scripts import edge_fleet_worker as workers
from scripts import edge_fleet_release as release
from scripts import reconcile_front_probe_transport as transport
from scripts.edge_fleet import COMPONENT, GROUP, NODE, SLOT, front, handoff, one, require, selected
from scripts.edge_fleet_ingress import owner
from scripts.edge_gateway_pair import canonical, digest, private_address, PAIRING

ACCESS = PAIRING.with_name("gateway-access.json")
SCHEMA = "fugue.edge-gateway-access/v1"


def transition(previous, desired, binding):
    if desired == previous:
        return None
    handoff.fields(desired, "schema generation action pair worker")
    require(desired["schema"] == previous["schema"] == SCHEMA and type(desired["generation"]) is int
            and desired["generation"] == previous["generation"] + 1 and desired["action"] == "publish",
            "invalid gateway access generation")
    pair = binding["pair"]
    require(binding["action"] == "bind-peer" and desired["pair"] == digest(canonical(pair)) and
            private_address(pair["sender_ip"]) and private_address(pair["receiver_ip"]) and
            ipaddress.ip_address(pair["receiver_ip"]).version == ipaddress.ip_address(pair["sender_ip"]).version
            and pair["sender_ip"] != pair["receiver_ip"] and 1024 <= pair["port"] <= 65535,
            "gateway was not paired on distinct private addresses")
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


def collision_free(service, services):
    ip, = service["spec"]["externalIPs"]
    port, = service["spec"]["ports"]
    for other in services:
        spec=other["spec"]
        if ip in spec.get("externalIPs",[]):
            require(not any(p["port"]==port["port"] and p.get("protocol","TCP")=="TCP" for p in spec["ports"]),
                    "private address and port already assigned")


def create(service, *, preview):
    flags = ["--dry-run=server"] if preview else []
    live = transport.kubectl("create","-f","-","-o","json",*flags,body=front.canonical(service))
    verify_service(service,live)
    return live


def eligible(state, uid):
    # Successful Fleet attempts stay in the journal. Only an unfinished
    # operation or a change of the current receiver blocks publication.
    prior = state["attempts"].get(uid)
    require((not prior or prior["phase"] == "verified") and state["nodes"][uid]["reason"] == "verified",
            "gateway receiver has not completed Fleet convergence")


def prepare(policy, state, tool, *, base, head, current, list_items):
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
    eligible(state, uid)
    key = {"node":pair["receiver"], "nodeUID":uid, "group":pair["group"]}
    initial, caps = current(policy, key)
    require(all(caps.values()) and scope(policy, initial, binding, desired) == key, "receiver no longer selected")
    prior, forward, _ = workers.verified_worker(policy, initial["worker"], tool)
    target = prior["workerTarget"]
    require(target["scope"] == "node" and target["slot"] == initial["active"]["active_slot"]
            and all(target[k] == val for k,val in key.items()), "unverified gateway controller")
    grant, service = resources(initial, pair, desired["pair"])
    policies = list_items("networkpolicies", "-n", policy["namespace"])
    pin, _ = access.verified_policy(forward, policies, initial["worker"])
    collision_free(service, list_items("services", "-A"))
    access.create({"grant":grant}, preview=True)
    create(service, preview=True)
    return {"base":base, "head":head, "key":key, "desired":desired, "policy":pin,
            "grant":grant, "service":service}


def publish(policy, state, args, plan, *, head, current, list_items, write):
    require(prepare(policy, state, args.tool, base=plan["base"], head=head, current=current,
                    list_items=list_items) == plan, "private access changed after archival")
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
    check()
    collision_free(service, list_items("services", "-A"))
    live = create(service, preview=False)
    name = service["metadata"]["name"]
    receipt = {**receipt, "service":name, "serviceUID":handoff.obj_uid(live)}
    write(args.work/"gateway-created.json", receipt)
    for delay in (1,3,6,10,15):
        time.sleep(delay)
        slices = list_items("endpointslices", "-n", ns, "-l", "kubernetes.io/service-name="+name)
        if any(s.get("endpoints") for s in slices):
            break
    view = check()
    service_after = one((s for s in view["services"] if s["metadata"]["name"] == name), "gateway Service")
    verify_service(service, service_after)
    grant_after = one(list_items("networkpolicies", "-n", ns, "--field-selector", "metadata.name="+name),
                      "gateway policy")
    access.verify_grant(grant, grant_after)
    require(handoff.obj_uid(grant_after) == policy_uid and handoff.obj_uid(service_after) == receipt["serviceUID"]
            and selected(service_after, view["local"], view["endpoints"]) == view["worker"],
            "gateway selected a different endpoint")
    write(args.work/"gateway-selected.json", receipt)
