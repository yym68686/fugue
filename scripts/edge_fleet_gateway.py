"""Compile and verify the same private identity on one selected Worker."""
import re

from scripts import run_node_worker_handoff as handoff
from scripts.check_http3_ingress import require, one

VOLUME = "private-service-gateway"
ROOT = "/etc/fugue-gateway/"
MOUNT = "/run/fugue/gateway"
DIRECTORY = "FUGUE_EDGE_SERVICE_GATEWAY_DIR"
ADDRESS = "FUGUE_EDGE_GATEWAY_POD_IP"
CONFIG = "FUGUE_EDGE_GATEWAY_SHA256"


def validate(items):
    require(isinstance(items, list), "expected gateway assignments")
    seen = set()
    for item in items:
        handoff.fields(item, "node nodeUID group pair configuration")
        require(handoff.matches(handoff.NAME, item["node"]) and handoff.matches(handoff.UID, item["nodeUID"])
                and handoff.matches(handoff.NAME, item["group"]) and item["node"] not in seen
                and all(re.fullmatch("[a-f0-9]{64}", item[k]) for k in ("pair", "configuration")),
                "invalid or duplicate gateway assignment")
        seen.add(item["node"])


def assignment(policy, view):
    for item in policy.get("rollout", {}).get("gateways", []):
        if item["node"] == view["node"]:
            require(item["nodeUID"] == view["nodeUID"] and item["group"] == view["group"],
                    "receiver no longer belongs to this node and group")
            return item
    return None


def inputs(item):
    volume = {"name": VOLUME, "hostPath": {"type": "Directory", "path": ROOT+item["pair"]}}
    mount = {"name": VOLUME, "mountPath": MOUNT, "readOnly": True}
    env = [{"name": DIRECTORY, "value": MOUNT}, {"name": CONFIG, "value": item["configuration"]},
           {"name": ADDRESS, "valueFrom": {"fieldRef": {"apiVersion": "v1", "fieldPath": "status.podIP"}}}]
    return volume, mount, env


def parts(spec):
    edge = one((c for c in spec["containers"] if c["name"] == "edge"), "gateway container")
    volumes = [v for v in spec.get("volumes", []) if v["name"] == VOLUME or
               v.get("hostPath", {}).get("path", "").startswith(ROOT)]
    bindings = [(c,m) for c in spec["containers"] + spec.get("initContainers", []) + spec.get("ephemeralContainers", [])
                for m in c.get("volumeMounts", []) if m["name"] == VOLUME or m["mountPath"] == MOUNT]
    require(all(c is edge for c,_ in bindings), "private identity must stay in the Edge container")
    env = [e for e in edge.get("env", []) if e["name"] in (DIRECTORY, ADDRESS, CONFIG)]
    return edge, volumes, [m for _,m in bindings], env


def matches(item, spec):
    _, volumes, mounts, env = parts(spec)
    if item is None:
        return not (volumes or mounts or env)
    volume, mount, expected = inputs(item)
    return volumes == [volume] and mounts == [mount] and len(env) == len(expected) and all(e in env for e in expected)


def configure(spec, item):
    edge, volumes, mounts, env = parts(spec)
    for field, owner, previous in (("volumes",spec,volumes), ("volumeMounts",edge,mounts), ("env",edge,env)):
        for entry in previous:
            owner[field].remove(entry)
    if item is not None:
        volume, mount, env = inputs(item)
        spec.setdefault("volumes", []).append(volume)
        edge.setdefault("volumeMounts", []).append(mount)
        edge.setdefault("env", []).extend(env)
    require(matches(item, spec), "ambiguous gateway identity in Worker template")
