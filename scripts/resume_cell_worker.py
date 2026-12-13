"""Restore one previously retired isolated executor at its installed revision.

This is the inverse of the retirement lane's scale-to-zero, never a release
promotion. Only the original Deployment may start, on its original volume.
"""
import argparse
import json
import os
from pathlib import Path
import re
import time

from scripts import bootstrap_cell_inventory as cell
from scripts import retire_edge_workloads as retirement
from scripts.bootstrap_cell_producer import selected, authority_identity
from scripts.observe_front_candidate import now, timestamp
from scripts.publish_agent_edge_shadow import API, ArtifactTransportError
from scripts.reconcile_agent_edge_trust import strict_json


def transition(previous, current):
    retirement.validate(previous)
    retirement.validate(current)
    pin = current["resume"]
    if set(pin) != {"cell", "uid", "generation", "specDigest", "revision", "receipt", "nodeUID", "pvcUID",
                    "imageDigest", "full", "gray"} or not re.fullmatch(r"cell-[a-z0-9]+(?:-[a-z0-9]+)*", pin["cell"]):
        raise ValueError("exact isolated Cell predecessor required")
    enrollment = cell.validate(strict_json(Path("deploy/environments/production/cell-inventory", pin["cell"] + ".json").read_text()))
    worker = enrollment["worker"]
    if (pin["cell"] != enrollment["authority_cell_id"] or current["namespace"] != enrollment["namespace"]
            or pin["uid"] != worker["deployment_uid"] or type(pin["generation"]) is not int
            or pin["generation"] <= 0 or not re.fullmatch("[a-f0-9]{40}", pin["revision"])
            or not all(re.fullmatch("sha256:[a-f0-9]{64}", pin[key]) for key in ("receipt", "specDigest", "imageDigest"))):
        raise ValueError("Cell enrollment or executable identity changed")
    remaining = [w for w in previous["workloads"] if (w["kind"], w["name"]) != ("Deployment", worker["deployment"])]
    if len(remaining) != len(previous["workloads"]) - 1 or current != dict(previous,
            generation=previous["generation"] + 1, workloads=remaining, resume=pin):
        raise ValueError("resume must withdraw exactly the enrolled Deployment from retirement")
    return enrollment


def verify_publications(api, pin, node):
    scope = "authority-cell:" + pin["cell"]
    for channel in ("full", "gray"):
        try:
            state = selected(api, scope, channel, "release_set")
        except ArtifactTransportError:
            time.sleep(2)
            state = selected(api, scope, channel, "release_set")
        if authority_identity(state) != pin[channel]:
            raise ValueError("Cell publication changed")
        topology = state["artifact"]["content"]["consumer_topology"]
        if (topology["authority_cell_id"] != pin["cell"] or topology["publication_role"] != "cell-routes"
                or topology["edge_node_ids"] != [node] or topology.get("dns_node_ids")
                or state["release"]["released_by_id"] != "platform-config-producer"
                or state["release"]["released_by_type"] != "bootstrap"):
            raise ValueError("not the sole required route consumer")
        if channel == "full":
            lkg = state["lkg"]
            if (state["release"]["verification_state"] != "verified" or lkg["verified_by_release_id"] != pin[channel]["release_id"]
                    or lkg["artifact_id"] != pin[channel]["artifact_id"] or lkg["content_hash"] != pin[channel]["content_hash"]
                    or not lkg["verification_evidence_hash"] or timestamp(lkg["expires_at"]) <= now()):
                raise ValueError("no unexpired verified full baseline")


def inspect(config, enrollment, kube):
    ns, pin, w = config["namespace"], config["resume"], enrollment["worker"]
    obj = retirement.read_workload(kube, ns, {"kind": "Deployment", "name": w["deployment"]})
    live = retirement.inventory(kube, config)
    proof = retirement.inspect_workload(obj, config, live)
    meta, template = obj["metadata"], obj["spec"]["template"]
    spec = template["spec"]
    node = json.loads(kube("get", "node", w["node"], "-o", "json"))
    pvc = json.loads(kube("-n", ns, "get", "pvc", w["pvc"], "-o", "json"))
    if (not proof["verified"] or not proof["alreadyRetired"] or proof["scopes"] != ["authority-cell:" + pin["cell"]]
            or meta["uid"] != pin["uid"] or meta["generation"] != pin["generation"]
            or retirement.digest(obj["spec"]) != pin["specDigest"]
            or meta["annotations"]["fugue.pro/production-config-sha"] != pin["revision"]
            or meta["annotations"]["fugue.pro/artifact-receipt-digest"] != pin["receipt"]
            or template["metadata"]["annotations"]["fugue.pro/source-commit"] != pin["revision"]):
        raise ValueError("retired Deployment changed or still in use")
    for resource in (obj, template, pvc):
        if (resource["metadata"].get("deletionTimestamp") or
                resource["metadata"]["annotations"]["fugue.pro/authority-transition-role"] != "isolated-candidate"):
            raise ValueError("isolated executor ownership required")
    containers = spec["containers"] + spec.get("initContainers", [])
    edge = next(c for c in containers if c["name"] == w["container"])
    if (spec.get("hostNetwork") or any(p.get("hostPort") for c in containers for p in c.get("ports", []))
            or spec.get("automountServiceAccountToken") is not False or spec["serviceAccountName"] != w["service_account"]
            or not edge["image"].endswith("@" + pin["imageDigest"]) or w["node"] not in live.ready
            or node["metadata"]["uid"] != pin["nodeUID"] or node["metadata"].get("deletionTimestamp")
            or spec["nodeSelector"]["kubernetes.io/hostname"] != w["node"]
            or node["metadata"]["labels"]["kubernetes.io/hostname"] != w["node"]
            or spec.get("nodeName", w["node"]) != w["node"]):
        raise ValueError("executor isolation or node identity changed")
    if (pvc["metadata"]["uid"] != pin["pvcUID"] or pvc["status"]["phase"] != "Bound"
            or pvc["spec"]["accessModes"] != ["ReadWriteOnce"]
            or [v["persistentVolumeClaim"]["claimName"] for v in spec["volumes"] if "persistentVolumeClaim" in v] != [w["pvc"]]
            or any(v.get("persistentVolumeClaim", {}).get("claimName") == w["pvc"]
                   for pod in live.pods for v in pod["spec"].get("volumes", []))):
        raise ValueError("isolated volume changed or mounted")
    if proof["matchingServices"] != [w["deployment"]]:
        raise ValueError("unexpected Service selection")
    svc = json.loads(kube("-n", ns, "get", "service", w["deployment"], "-o", "json"))["spec"]
    if (svc["type"] != "ClusterIP" or svc.get("externalIPs") or
            [(p["port"], p["targetPort"]) for p in svc["ports"]] != [(7832, "health")]):
        raise ValueError("only the internal health Service is allowed")
    return proof


def run(config, previous, api, kube, plan=None):
    enrollment = transition(previous, config)
    pin, w, ns = config["resume"], enrollment["worker"], config["namespace"]
    verify_publications(api, pin, w["node"])
    proof = inspect(config, enrollment, kube)
    evidence = {"declarationDigest": retirement.digest(config), "before": proof, "applied": False}
    if plan is None:
        return evidence
    if plan != evidence:
        raise ValueError("resume observation changed")
    patch = [{"op": "test", "path": "/metadata/" + key, "value": proof[key]} for key in ("uid", "resourceVersion")]
    patch += [{"op": "test", "path": "/spec/replicas", "value": 0}, {"op": "replace", "path": "/spec/replicas", "value": 1}]
    kube("-n", ns, "patch", "deployment", w["deployment"], "--type=json", "-p", json.dumps(patch))
    kube("-n", ns, "rollout", "status", "deployment/" + w["deployment"], "--timeout=120s")
    pods = retirement.listed_resources(kube, ns, "pods")
    candidates = [p for p in pods if p["spec"].get("serviceAccountName") == w["service_account"]]
    if len(candidates) != 1:
        raise ValueError("expected exactly one isolated Pod")
    pod = candidates[0]["metadata"]
    w.update(pod=pod["name"], instance_uid=pod["uid"], source_sha=pin["revision"], image_digest=pin["imageDigest"])
    cell.isolated_worker(enrollment)
    return dict(evidence, applied=True, podUID=pod["uid"])


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("config", type=Path)
    parser.add_argument("previous", type=Path)
    parser.add_argument("--plan", type=Path)
    parser.add_argument("--evidence", type=Path, required=True)
    args = parser.parse_args()
    current = strict_json(args.config.read_text())
    previous = strict_json(args.previous.read_text())
    enrollment = transition(previous, current)
    api = API(enrollment["origin"], os.environ.pop("FUGUE_API_KEY"), response_limit=128 << 20, timeout=45)
    reviewed = strict_json(args.plan.read_text()) if args.plan else None
    if args.plan and not reviewed:
        raise ValueError("missing resume preview")
    result = run(current, previous, api, retirement.run_kubectl, reviewed)
    args.evidence.write_text(json.dumps(result, indent=2) + "\n")
