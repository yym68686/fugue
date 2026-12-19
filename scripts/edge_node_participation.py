"""Read-only observations shared by node-local release and participation recovery."""
import hashlib
import json
import os
import urllib.parse
import urllib.request

from scripts.configure_edge_release_hold import ANNOTATION, hold
from scripts import observe_front_candidate as front
from scripts import reconcile_front_probe_transport as kube
from scripts import stage_front_serving_transport as stage

STATE = "fugue.io/automatic-edge-participation"
STATE_SCHEMA = "fugue.automatic-edge-participation/v1"


def participation_owner(member):
    identity = {k: member[k] for k in ("node", "node_uid", "group", "component")}
    return "sha256:" + hashlib.sha256(front.canonical(identity).encode()).hexdigest()


def items(value, limit=256):
    if value.get("metadata", {}).get("continue") or len(value["items"]) > limit:
        raise ValueError("Participation inventory is incomplete")
    return value["items"]


def node_ready(node):
    ready = [c["status"] for c in node.get("status", {}).get("conditions", []) if c["type"] == "Ready"]
    if len(ready) != 1 or ready[0] not in ("True", "False", "Unknown"):
        raise ValueError("Node readiness observation is missing or ambiguous")
    return ready[0] == "True"


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args, **kwargs):
        return None


def read_edge_node(policy, member):
    key = os.environ.get("FUGUE_API_KEY", "")
    if not key:
        raise ValueError("Edge participation observation credential unavailable")
    path = "/v1/edge/nodes/" + urllib.parse.quote(member["node"], safe="")
    origin = policy.get("_local_origin", policy["origin"])
    # The installed controller must not use an ambient proxy or redirect
    # when sending its credential to the in-process API.
    req = urllib.request.Request(origin + path, headers={"Authorization": "Bearer " + key})
    with urllib.request.build_opener(urllib.request.ProxyHandler({}), NoRedirect()).open(req, timeout=15) as response:
        raw = response.read(131073)
    if len(raw) > 131072:
        raise ValueError("Edge participation observation exceeds bound")
    value = json.loads(raw)["node"]
    if value["id"] != member["node"] or value["edge_group_id"] != member["group"]:
        raise ValueError("Edge participation observation belongs to another node")
    return value


def serving_services(namespace):
    selector = "app.kubernetes.io/managed-by=" + stage.MANAGER
    return items(front.read("get", "services", "-n", namespace, "-l", selector, "-o", "json"))


def node_service(services, node):
    selected = [s for s in services if s["spec"].get("selector", {}).get("fugue.io/edge-node") == node
                and s["metadata"].get("annotations", {}).get("transport.fugue.dev/phase") == "serving"]
    if len(selected) > 1:
        raise ValueError("Multiple serving Front Services select the same node")
    return selected[0] if selected else None


def require_isolated_service(namespace, svc, node, *, allow_serving=False):
    """An Unknown Node or one failed HTTP probe alone is not a traffic fence."""
    meta, spec = svc["metadata"], svc["spec"]
    if (spec["selector"].get("fugue.io/edge-node") != node or
            meta["annotations"].get(stage.DIGEST) != kube.digest(kube.service_projection(spec))):
        raise ValueError("Cannot isolate a peer without its exact node-local public transport")
    slices = items(front.read("get", "endpointslices", "-n", namespace,
                              "-l", "kubernetes.io/service-name=" + meta["name"], "-o", "json"))
    uids, serving = [], False
    for item in slices:
        m = item["metadata"]
        if (not m.get("uid") or m.get("deletionTimestamp") or
                not any(o.get("controller") is True and o.get("kind") == "Service" and o.get("uid") == meta["uid"]
                        for o in m.get("ownerReferences", []))):
            raise ValueError("Offline peer EndpointSlice has foreign ownership")
        uids.append(m["uid"])
        for endpoint in item.get("endpoints", []):
            conditions = endpoint.get("conditions", {})
            # An omitted ready flag means ready per the Kubernetes contract.
            if endpoint.get("nodeName") != node:
                raise ValueError("Offline peer still has a serving or unproven Front endpoint")
            serving |= conditions.get("ready") is not False or conditions.get("serving") is True
    if serving and not allow_serving:
        raise ValueError("Offline peer still has a serving or unproven Front endpoint")
    return None if serving else sorted(uids)


def serving_excludes(intent):
    """The API proves exclusion on the verified full or on both sides of a rollout."""
    return (intent.get("state") == "suspended" and
            intent.get("serving_evidence") in ("excluded_from_verified_full", "excluded_across_full_transition"))


def verified_dns_exclusion(value, svc):
    intent = value.get("observation", {}).get("dns_admission_intent", {})
    return (serving_excludes(intent) and bool(value.get("public_ipv4")) and
            svc["spec"]["externalIPs"] == [value["public_ipv4"]])


def observe_handoff_participation(policy, member, node, svc, observed):
    """Read-only preview. DNS exclusion is scoped; it does not fence direct traffic."""
    meta, spec = svc["metadata"], svc["spec"]
    node_meta = node["metadata"]
    if (node_meta.get("name") != member["node"] or node_meta.get("uid") != member["node_uid"]
            or node_meta.get("deletionTimestamp") or meta.get("deletionTimestamp") or not meta.get("uid")
            or spec.get("type") != "ClusterIP" or spec.get("externalTrafficPolicy") != "Local"
            or spec.get("publishNotReadyAddresses") or meta.get("labels", {}).get("app.kubernetes.io/managed-by") != stage.MANAGER
            or meta.get("annotations", {}).get("transport.fugue.dev/phase") != "serving"
            or observed.get("id") != member["node"] or observed.get("edge_group_id") != member["group"]):
        raise ValueError("Handoff participation observation is not bound to the exact member and transport")
    owned = node_meta.get("annotations", {}).get(ANNOTATION)
    observation = observed.get("observation", {})
    intent = observation.get("dns_admission_intent", {})
    if owned is not None and json.loads(owned) != hold(member):
        dns_state = "hold_conflict"
    elif verified_dns_exclusion(observed, svc) and intent.get("reason") == member["reason"]:
        dns_state = "excluded"
    else:
        dns_state = "exclusion_unproven"
    slices = require_isolated_service(policy["namespace"], svc, member["node"], allow_serving=True)
    return {
        "schema": "fugue.handoff-participation-shadow/v1",
        "node_uid": node_meta["uid"],
        "service_uid": meta["uid"],
        "global_dns": dns_state,
        "global_dns_evidence": intent.get("serving_evidence", "not_evaluated"),
        "front_endpoints": "serving" if slices is None else "not_serving",
        "heartbeat": ("fresh" if observation.get("heartbeat_fresh") is True else
                      "stale" if observation.get("reason") == "heartbeat_stale" else "unknown"),
    }


def isolation(policy, member, node, svc):
    """Require policy authorization, exact live hold, and verified DNS exclusion."""
    if member is None:
        return None
    ready = node_ready(node)
    meta = node["metadata"]
    ann = meta.get("annotations", {})
    owned = json.loads(ann.get(ANNOTATION, "null"))
    # The current main policy is standing authorization. A missed CI tick
    # must not require a redundant Node annotation before a local handoff.
    # A conflicting/manual hold, however, still belongs to its own owner.
    if meta["uid"] != member["node_uid"] or ANNOTATION in ann and owned != hold(member):
        return None
    state = json.loads(ann.get(STATE, "null"))
    recovering = (owned == hold(member) and isinstance(state, dict) and state.get("schema") == STATE_SCHEMA
                  and state.get("owner") == participation_owner(member) and state.get("phase") in ("offline", "recovering"))
    # Ready describes the kubelet, not the Edge data plane. After the
    # transport lost all serving endpoints, a stalled controller tick must
    # not leave a permitted node in the live verification set.
    slices = None
    if ready and not recovering:
        slices = require_isolated_service(policy["namespace"], svc, member["node"], allow_serving=True)
        if slices is None:
            return None
    observed = read_edge_node(policy, member)
    o = observed.get("observation", {})
    stale = o.get("heartbeat_fresh") is False and o.get("reason") == "heartbeat_stale"
    if (not (stale or recovering and o.get("heartbeat_fresh") is True) or
            not verified_dns_exclusion(observed, svc) or
            o.get("dns_admission_intent", {}).get("reason") != member["reason"]):
        return None
    # An already-recovering member may have a usable direct Front before DNS
    # admission. In that case observe it like a live peer, not as absent.
    if slices is None:
        slices = require_isolated_service(policy["namespace"], svc, member["node"], allow_serving=recovering and (ready or not stale))
    if slices is None:
        return None
    return {"state": "isolated", "node_uid": meta["uid"], "authorization": hold(member), "service_uid": svc["metadata"]["uid"],
            "service": svc["spec"], "endpoint_slices": slices}
