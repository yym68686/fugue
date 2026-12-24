"""Suspend only Fugue SSH slots on a verified detached node. Preserve their rollback identity."""

import json
import os
import re

from scripts import edge_fleet_host as hosts
from scripts import edge_host_bindings as bindings
from scripts import edge_host_checkpoint as checkpoints
from scripts.check_http3_ingress import kubectl, one
from scripts.edge_fleet import require
from scripts.edge_gateway_pair import canonical
from scripts.edge_host_enrollment import (
    HOSTS,
    PAIRING,
    digest,
    invoke,
    last_edit,
    previous_receipt,
    read,
)
from scripts.edge_host_handoff import check_isolation
from scripts.edge_node_participation import node_ready
from scripts.observe_managed_ssh_front import endpoint_witness
from scripts.stage_managed_ssh_fronts import DIGEST as STAGE
from scripts.stage_managed_ssh_fronts import MANAGER, staged_slot

CONFIG = HOSTS.with_name("cluster-ssh.json")
RUNTIME = HOSTS.parent.parent / "managed-ssh" / "runtime.json"
SLOT = "fugue.pro/ssh-front-slot"
COMPONENT = "app.kubernetes.io/component"
OWNER = "app.kubernetes.io/managed-by"
MARK = "fugue.io/suspended-ssh-front"
REPLICAS = {"suspend": 0, "restore": 1}


def transition(old, new):
    require(
        new.keys() == {"schema", "generation", "action", "hostRevision", "deployments"}
        and new["schema"] == old["schema"] == "fugue.edge-cluster-ssh/v1"
        and type(new["generation"]) is int
        and new["generation"] == old["generation"] + 1
        and new["action"] in REPLICAS
        and re.fullmatch("[a-f0-9]{40}", new["hostRevision"]),
        "invalid cluster SSH operation",
    )
    pins = new["deployments"]
    require(isinstance(pins, list) and 1 <= len(pins) <= 64, "exact SSH Deployment set required")
    for pin in pins:
        require(
            pin.keys() == {"name", "uid", "spec"}
            and re.fullmatch("ssh-front-[a-f0-9]{24}", pin["name"])
            and re.fullmatch("[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}", pin["uid"])
            and hosts.DIGEST.fullmatch(pin["spec"]),
            "invalid SSH Deployment identity",
        )
    require(all(len({p[k] for p in pins}) == len(pins) for k in ("name", "uid")), "duplicate SSH Deployment")


def authorized(config, intent, report, anchor, row):
    """A stale Kubernetes Node status can neither grant nor lift the fence."""
    require(
        report["head"] == config["hostRevision"]
        and report["action"] == intent["action"]
        and anchor["head"] == intent["detachment"] == report["detachment"]
        and anchor["action"] == "detach"
        and anchor["machine"] == report["machine"] == intent["machine"] == row["machine"]
        and anchor["fence"]["result"]["fence"] == report["fence"] == intent["fence"]
        and anchor["inspection"]["result"]["ssh"]["copies"] == len(config["deployments"])
        and row["nodeUID"] == intent["nodeUID"]
        and row["roles"] == {"edge": True, "dns": False},
        "different SSH detachment",
    )
    if config["action"] == "restore":
        require(
            report["action"] == "return-cluster"
            and report["task"]
            and row["state"] in ("candidate", "blocked")
            and not row["clusterRoles"]
            and set(row["dependencies"]) <= {"ssh_handoff"}
            and row["bootID"]
            and row["bootID"] != anchor["boot"],
            "cluster must return before restoring SSH assignments",
        )
        return
    require(
        report["action"] in ("resume-host", "verify-host")
        and report.get("admission")
        and row["state"] == "held"
        and row["bootID"] == anchor["boot"]
        and report["coverage"]["ssh"]["digest"] == anchor["exit"]["ssh"]
        and report["coverage"]["address"] == anchor["coverage"]["address"],
        "missing SSH replacement or admission",
    )
    (proof,) = [r for r in report["receipts"] if r["action"] == "inspect-fence"]
    selected = check_isolation(proof, row, dict(row, bootID=report["boot"]), anchor["fence"])
    require(
        proof["head"] == report["head"]
        and selected == report["selected"]
        and selected["state"] == "committed"
        and selected["live"]["current"]["revision"] == intent["revision"],
        "different independent boot or selection",
    )


def slot(item, pin, row, namespace, fence):
    meta, spec = item["metadata"], item["spec"]
    template = spec["template"]
    pod = template["spec"]
    labels = {
        SLOT: pin["name"],
        OWNER: MANAGER,
        COMPONENT: "fugue-ssh-front",
        "fugue.pro/ssh-front-node": row["node"],
    }
    require(
        item["kind"] == "Deployment"
        and meta["name"] == pin["name"]
        and meta["uid"] == pin["uid"]
        and meta["namespace"] == namespace
        and not meta.get("deletionTimestamp")
        and not meta.get("ownerReferences")
        and labels.items() <= meta["labels"].items()
        and labels.items() <= template["metadata"]["labels"].items()
        and spec["selector"] == {"matchLabels": {SLOT: pin["name"]}}
        and pod["nodeName"] == row["node"]
        and [c["name"] for c in pod["containers"]] == ["ssh-front"]
        and not pod.get("hostNetwork")
        and not pod.get("initContainers")
        and not pod.get("ephemeralContainers")
        and not spec.get("paused")
        and digest(canonical(dict(spec, replicas=1))) == pin["spec"],
        "SSH slot identity or template changed",
    )
    annotations = meta["annotations"]
    stage = annotations[STAGE]
    require(
        re.fullmatch("sha256:[a-f0-9]{64}", stage) and pin["name"] == staged_slot(stage, row["node"]),
        "SSH staging identity changed",
    )
    marker = digest(canonical({"pin": pin, "machine": row["machine"], "nodeUID": row["nodeUID"], "fence": fence}))
    require(
        (spec["replicas"], annotations.get(MARK)) in ((1, None), (0, marker)),
        "SSH replica count is not owned by this detachment",
    )
    return {
        "name": pin["name"],
        "uid": meta["uid"],
        "version": meta["resourceVersion"],
        "marker": marker,
        "replicas": spec["replicas"],
        "generation": meta["generation"],
    }


def inventory(config, row, namespace, fence, services, ssh_uid, query):
    ns = ("-n", namespace)
    objects = query("deployments", *ns, "-l", OWNER + "=" + MANAGER)
    deployments = {
        d["metadata"]["name"]: d for d in objects if d["spec"]["template"]["spec"].get("nodeName") == row["node"]
    }
    require(set(deployments) == {p["name"] for p in config["deployments"]}, "SSH Deployment set changed")
    for hpa in query("horizontalpodautoscalers", *ns):
        ref = hpa["spec"]["scaleTargetRef"]
        require(ref["kind"] != "Deployment" or ref["name"] not in deployments, "SSH slot has an autoscaler")
    result = []
    for pin in config["deployments"]:
        d = deployments[pin["name"]]
        labels = d["spec"]["template"]["metadata"]["labels"]
        for svc in services:
            selector = svc["spec"].get("selector")
            if selector and svc["metadata"]["namespace"] == namespace and selector.items() <= labels.items():
                require(svc["metadata"]["uid"] == ssh_uid, "unexpected SSH selector")
        result.append(slot(d, pin, row, namespace, fence))
    return result


def check_replacement(services, peer, coverage, namespace, query):
    """Bind the current public SSH endpoint to the consumer that proved the handoff."""
    service = one(
        (s for s in services if s["metadata"].get("labels", {}).get(OWNER) == bindings.SSH
         and coverage["address"] in s["spec"].get("externalIPs", [])),
        "public SSH replacement",
    )
    meta, spec = service["metadata"], service["spec"]
    require(
        meta["namespace"] == namespace
        and bindings.binding_kind(service, peer) == "ssh"
        and spec["externalTrafficPolicy"] == "Local",
        "unexpected SSH replacement",
    )
    selector = SLOT + "=" + spec["selector"][SLOT]
    pod = one(query("pods", "-n", namespace, "-l", selector), "selected SSH replacement")
    uid = pod["metadata"]["uid"]
    require(
        not pod["metadata"].get("deletionTimestamp")
        and pod["spec"]["nodeName"] == peer["node"]
        and any(f["uid"] == uid and f["ready"] and not f["hostNetwork"] for f in peer["sshFronts"])
        and uid in {r["uid"] for r in coverage["ssh"]["receipts"]},
        "current SSH replacement has no handoff proof",
    )
    slices = query("endpointslices", "-n", namespace, "-l", "kubernetes.io/service-name=" + meta["name"])
    endpoint_witness(service, pod, {"items": slices}, [p["port"] for p in spec["ports"]])


def observe(config, namespace, query):
    head = config["hostRevision"]
    require(last_edit("HEAD", HOSTS) == head, "host transition superseded")
    intent = hosts.transition(read(HOSTS))
    repo = os.environ["FUGUE_FLEET_REPOSITORY"]
    saved = checkpoints.retained(namespace, intent, repo)
    history = checkpoints.History(repo, intent["machine"], intent["detachment"], saved, checkpoints.issuer())
    report = previous_receipt(repo, head, history)
    anchor = previous_receipt(repo, intent["detachment"], history)
    nodes = query("nodes", "-l", "fugue.io/role.edge=true")
    snapshot = hosts.snapshot(nodes, namespace, query, None, head)
    row, peer = bindings.peer_rows(snapshot, intent, read(PAIRING))
    (target,) = [n for n in nodes if n["metadata"]["uid"] == row["nodeUID"]]
    require(
        not target["metadata"].get("deletionTimestamp") and node_ready(target) == (config["action"] == "restore"),
        "retained node state changed",
    )
    authorized(config, intent, report, anchor, row)
    services = query("services", "-A")
    if config["action"] == "suspend":
        check_replacement(services, peer, report["coverage"], namespace, query)
    retained = bindings.inventory(
        services, row, intent["listen"], namespace, required={"ssh", "front", "probe", "http3"}
    )
    require(
        bindings.fingerprint(retained) == anchor["bindings"]
        and not any(s["attached"] for s in retained.values()),
        "public address no longer withdrawn",
    )
    runtime = read(RUNTIME)
    bindings.check_ssh_retirement(
        row,
        peer,
        anchor["coverage"]["address"],
        runtime,
        kubectl(
            "get", "configmap", runtime["runtimeConfigMap"], "-n", runtime["controllerNamespace"], "-o", "json"
        ),
    )
    slots = inventory(config, row, namespace, intent["fence"], services, retained["ssh"]["uid"], query)
    require(retained["ssh"]["selector"] in [{SLOT: s["name"]} for s in slots], "different retained SSH slot")
    return slots


def change(namespace, current, count, *, preview):
    metadata = {
        "uid": current["uid"],
        "resourceVersion": current["version"],
        "annotations": {MARK: current["marker"] if count == 0 else None},
    }
    args = [
        "patch",
        "deployment",
        current["name"],
        "-n",
        namespace,
        "--type=merge",
        "-o",
        "json",
        "-p",
        json.dumps({"metadata": metadata, "spec": {"replicas": count}}),
    ]
    if preview:
        args.append("--dry-run=server")
    result = kubectl(*args)
    require(
        result["metadata"]["uid"] == current["uid"]
        and result["spec"]["replicas"] == count
        and result["metadata"]["annotations"].get(MARK) == metadata["annotations"][MARK],
        "unexpected SSH Deployment readback",
    )


def plan(base, head, namespace, query):
    config = read(CONFIG)
    if config["action"] == "disabled":
        return
    old = json.loads(invoke("git", "show", base + ":" + str(CONFIG)))
    if config == old:
        return
    transition(old, config)
    require(
        invoke("git", "rev-parse", "FETCH_HEAD").decode().strip() == head
        and invoke("git", "diff", "--name-only", base, head).decode().strip() == str(CONFIG)
        and os.environ["FUGUE_FLEET_ATTEMPT"] == "1",
        "SSH suspension requires a separate main push",
    )
    slots = observe(config, namespace, query)
    count = REPLICAS[config["action"]]
    for s in slots:
        if s["replicas"] != count:
            change(namespace, s, count, preview=True)
    return {"head": head, "config": config, "slots": slots}


def apply(plan, head, namespace, query, save):
    config = read(CONFIG)
    require(
        os.environ["FUGUE_FLEET_EVENT"] == "push"
        and os.environ["FUGUE_FLEET_ATTEMPT"] == "1"
        and plan["head"] == head
        and config == plan["config"],
        "different SSH release",
    )
    slots = observe(config, namespace, query)
    require(slots == plan["slots"], "SSH predecessor changed after archiving")
    count = REPLICAS[config["action"]]
    for s in slots:
        if s["replicas"] == count:
            continue
        require(
            invoke("git", "ls-remote", "origin", "refs/heads/main").decode().split() == [head, "refs/heads/main"],
            "superseded SSH assignment",
        )
        change(namespace, s, count, preview=False)
    results = observe(config, namespace, query)
    save({"head": head, "observed": results})
    require(all(s["replicas"] == count for s in results), "SSH desired state did not persist")
    print("Verified retained cluster SSH assignments", len(results), "replicas each", count)
