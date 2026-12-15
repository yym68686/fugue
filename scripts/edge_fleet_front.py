"""Front transport transitions derived from the selected services and their verified standby."""
import copy
import json

from scripts import check_unselected_front_roll as standby
from scripts import edge_fleet_release as release
from scripts import http3_worker_access as isolation
from scripts.edge_fleet import (COMPONENT, FIXED, NODE, GROUP, PORTS, container, environment, handoff, one,
                                release_of, require, selected, transport, worker_on)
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


def other_front(v):
    return one((p for p in v["local"] if p["metadata"]["labels"].get(NODE) == v["node"]
                and p["metadata"]["labels"].get(GROUP) == v["group"]
                and p["metadata"]["labels"].get(COMPONENT, "").startswith("edge-client-front-")
                and p["metadata"]["uid"] != v["tcp"]["metadata"]["uid"]), "standby Front")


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


def render(policy, v, previous, old, ds, probe, policies, retained=None):
    ref = owner(old)
    meta = ds["metadata"]
    serving = service_id(v["serving"])
    require(ref["uid"] == meta["uid"] and ref["name"] == meta["name"]
            and probe["spec"]["selector"] == v["serving"]["spec"]["selector"]
            and probe["metadata"]["annotations"].get(transport.FOLLOWS_SERVING) == serving["uid"],
            "standby must be independent of serving and probe transports")
    binding, listeners = binding_for(policy, v, policies)
    guard = {"schema": standby.PINNED_TRANSPORT, "namespace": v["namespace"], "node": v["node"],
             "group": v["group"], "address": v["address"], "daemonSet": meta["name"], "daemonSetUID": meta["uid"],
             "daemonSetGeneration": meta["generation"], "oldUID": handoff.obj_uid(old),
             "frontUID": handoff.obj_uid(v["tcp"]), "maxSessions": 0, "serving": serving,
             "probe": service_id(probe), "probeFollowsServing": True, "verifyImagesBeforeRoll": True,
             "workerListeners": listeners}
    if retained:
        guard["retainedDrain"] = retained
    if ds["status"]["numberReady"] == 0:
        guard["unready"] = True
    standby.validate(guard)
    standby.check_workload(guard, ds, [old])
    manifest = copy.deepcopy(previous)
    desired = one((item for item in manifest["items"] if item["kind"] == "DaemonSet"), "standby controller")
    require(desired["metadata"]["name"] == meta["name"], "changed standby identity")
    pod = desired["spec"]["template"]
    server = container(pod, "edge-front")
    values = {"FUGUE_EDGE_FRONT_WORKER_TRANSPORT": binding, "FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE": "natural"}
    for slot, ports in PORTS.items():
        prefix = "FUGUE_EDGE_FRONT_SLOT_" + slot.upper()
        values.update({prefix + "_HTTP_PORT": str(ports[0]), prefix + "_HTTPS_PORT": str(ports[1])})
    set_env(server, values)
    server["image"] = "fugue-artifact://" + pod["metadata"]["labels"][COMPONENT]
    replaced = standby.worker_policies(guard, manifest)
    expected = standby.worker_ingress(guard, manifest, v["local"], policies)
    require({p["metadata"]["name"] for p in replaced} <= {p["metadata"]["name"] for p in expected},
            "standby cannot drop an existing grant")
    manifest["items"] = [item for item in manifest["items"] if item not in replaced] + expected
    return manifest, guard
