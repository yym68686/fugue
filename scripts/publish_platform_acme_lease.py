"""Publish only bounded signed ACME leases to exact observed DNS readers."""

import base64
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
import hashlib
import ipaddress
import json
import re
import subprocess
import time

from scripts import platform_acme_signer
from scripts import reconcile_dns_transport as transport
from scripts import recover_dns_transport

FILE = "/var/run/fugue/platform-acme/lease.json"
KEY = "lease.json"
OWNER = "fugue.pro/platform-acme-declaration"
MODE = "--verify-platform-acme-predecessor"
REVISION = "fugue.pro/oci-revision"
NAME = r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?"
UID = r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}"
IMAGE = r"[a-z0-9][a-z0-9./_-]+@sha256:[a-f0-9]{64}"


def validate_config(config, renewal, *, active=False):
    if (not isinstance(config, dict) or set(config) != {"schema", "namespace", "namespace_uid", "zone",
            "signer_generation", "public_key", "readers"} or config["schema"] != "fugue.platform-acme-readers/v1" or
            config["namespace"] != renewal["namespace"] or config["namespace_uid"] != renewal["namespace_uid"] or
            config["zone"] != renewal["domain"] or type(config["signer_generation"]) is not int or
            not 1 <= config["signer_generation"] <= 1000 or not isinstance(config["public_key"], str) or
            len(base64.b64decode(config["public_key"], validate=True)) != 32):
        raise ValueError("invalid platform ACME reader declaration or signer pin")
    fields = {"workload", "workload_uid", "node_uid", "address", "port", "revision", "image", "config_map"}
    if active:
        fields |= {"public_service", "public_service_uid"}
    readers = config["readers"]
    if not isinstance(readers, list) or not 1 <= len(readers) <= 8:
        raise ValueError("invalid number of declared ACME readers")
    for reader_config in readers:
        if (not isinstance(reader_config, dict) or set(reader_config) not in (fields, fields | {"diagnostic_renewer_image"}) or
                ("diagnostic_renewer_image" in reader_config and (
                    not isinstance(reader_config["diagnostic_renewer_image"], str) or
                    not re.fullmatch(IMAGE, reader_config["diagnostic_renewer_image"]))) or
                any(not isinstance(reader_config[k], str) or not re.fullmatch(p, reader_config[k])
                    for k, p in (("workload", NAME), ("config_map", NAME), ("workload_uid", UID),
                                 ("node_uid", UID), ("revision", r"[a-f0-9]{40}"), ("image", IMAGE))) or
                not isinstance(reader_config["address"], str) or
                not ipaddress.ip_address(reader_config["address"]).is_global or
                str(ipaddress.ip_address(reader_config["address"])) != reader_config["address"] or
                type(reader_config["port"]) is not int or reader_config["port"] != 53):
            raise ValueError("invalid exact ACME reader identity")
        if active and (not isinstance(reader_config["public_service"], str) or
                not re.fullmatch(NAME, reader_config["public_service"]) or
                not isinstance(reader_config["public_service_uid"], str) or
                not re.fullmatch(UID, reader_config["public_service_uid"])):
            raise ValueError("active ACME reader requires an exact public Service")
    keys = ["workload", "workload_uid", "node_uid", "config_map"]
    if active:
        keys += ["public_service", "public_service_uid"]
    if (sorted(reader_config["address"] for reader_config in readers) != sorted(renewal["authorities"]) or
            any(len({reader_config[k] for reader_config in readers}) != len(readers) for k in
                keys)):
        raise ValueError("ACME reader declarations must cover all authorities without shared projections")
    return config


def authenticated_checkpoint(backend, ns, image, verifier, zone, node_name):
    pod = backend["pod"]
    meta = pod["metadata"]
    request = recover_dns_transport.candidate_request(backend, {"namespace": ns, "recovery": {
        "candidate_image": image, "candidate_pod_uid": meta["uid"]}})
    result = subprocess.run([verifier, MODE], input=json.dumps(request), text=True, capture_output=True, timeout=30)
    if result.returncode:
        raise ValueError("ACME reader checkpoint authentication or signed runtime binding failed")
    witness = json.loads(result.stdout)
    if (witness.get("schema") != "fugue.platform-acme-predecessor/v1" or
            witness.get("authorizes_traffic") is not False or witness.get("zone") != zone or
            witness.get("node_id") != node_name):
        raise ValueError("ACME verifier did not confirm the declared zone and node")
    fresh = transport.read_json("get", "pod", meta["name"], "-n", ns, "-o", "json")
    if fresh["metadata"]["uid"] != meta["uid"] or fresh["metadata"]["resourceVersion"] != meta["resourceVersion"]:
        raise ValueError("ACME reader changed during checkpoint verification")
    return {**{k: witness[k] for k in ("release_id", "parent_hash", "fence", "valid_until")},
            "assignment": request["snapshot"]["assignment"], "plan_digest": request["snapshot"]["plan_digest"]}


def reader(config, item, verifier, *, require_unselected=False, require_selected=False):
    ns = config["namespace"]
    workload = transport.read_json("get", "daemonset", item["workload"], "-n", ns, "-o", "json")
    meta = workload["metadata"]
    if (meta.get("uid") != item["workload_uid"] or meta.get("deletionTimestamp") or
            workload["status"].get("observedGeneration") != meta["generation"] or
            workload["status"].get("desiredNumberScheduled") != 1):
        raise ValueError("ACME reader workload identity or generation differs")
    selector = workload["spec"]["selector"]
    if set(selector) != {"matchLabels"} or not selector["matchLabels"]:
        raise ValueError("ACME reader DaemonSet has no exact label selector")
    listener = {"address": item["address"]}
    node = transport.listener_node(listener)["metadata"]
    if node["uid"] != item["node_uid"]:
        raise ValueError("ACME reader node identity differs")
    port = item["port"]
    current = transport.handoff_backend(ns, selector["matchLabels"], node["name"], port, read_runtime=False)
    pod = current["pod"]
    pmeta = pod["metadata"]
    owners = [o for o in pmeta.get("ownerReferences", []) if o.get("controller") is True]
    if (len(owners) != 1 or owners[0].get("kind") != "DaemonSet" or owners[0].get("uid") != meta["uid"] or
            pmeta.get("annotations", {}).get(REVISION) != item["revision"] or
            pod["spec"].get("hostNetwork") is True):
        raise ValueError("ACME reader Pod is not owned by the exact released workload")
    if require_unselected:
        from scripts import check_unselected_dns_roll
        check_unselected_dns_roll.verify(
            {"namespace": ns, "workload": item["workload"], "workloadUID": meta["uid"], "podUID": pmeta["uid"],
             "generation": meta["generation"], "image": item["image"]}, workload, [pod],
            transport.read_json("get", "services", "-n", ns, "-o", "json")["items"],
            transport.read_json("get", "endpointslices", "-A", "-o", "json")["items"],
            diagnostic_renewer_image=item.get("diagnostic_renewer_image"))
    if "diagnostic_renewer_image" in item:
        verify_diagnostic_renewer(workload, pod, item)
    if require_selected:
        verify_public_selection(config, item, selector["matchLabels"], pod)
    containers = [c for c in pod["spec"]["containers"] if c["name"] == "dns"]
    status = [c for c in pod["status"].get("containerStatuses", []) if c["name"] == "dns"]
    if (len(containers) != 1 or len(status) != 1 or containers[0]["image"] != item["image"] or
            status[0].get("imageID", "").removeprefix("docker-pullable://") != item["image"] or
            not status[0].get("ready") or not status[0].get("containerID")):
        raise ValueError("ACME reader running image differs from the release")
    env = {e["name"]: e.get("value") for e in containers[0].get("env", [])}
    if (env.get("FUGUE_DNS_PLATFORM_ACME_LEASE_FILE") != FILE or
            env.get("FUGUE_DNS_PLATFORM_ACME_PUBLIC_KEY") != config["public_key"]):
        raise ValueError("ACME reader does not load the pinned signer and lease path")
    mounts = [m for m in containers[0].get("volumeMounts", []) if m.get("mountPath") == FILE.rsplit("/", 1)[0]]
    volumes = [v for v in pod["spec"].get("volumes", []) if len(mounts) == 1 and v["name"] == mounts[0]["name"]]
    source = volumes[0].get("configMap", {}) if len(volumes) == 1 else {}
    if (len(mounts) != 1 or source.get("name") != item["config_map"] or
            source.get("items") != [{"key": KEY, "path": KEY}] or not mounts[0].get("readOnly") or
            "subPath" in mounts[0] or "subPathExpr" in mounts[0]):
        raise ValueError("ACME reader ConfigMap projection differs")
    witness = authenticated_checkpoint(current, ns, item["image"], verifier, config["zone"], node["name"])
    if require_selected:
        verify_public_selection(config, item, selector["matchLabels"], pod)
    return {"pod_uid": pmeta["uid"], "pod_ip": pod["status"]["podIP"], "selector": selector["matchLabels"], **witness}


def verify_diagnostic_renewer(workload, pod, item):
    """Do not admit a different sidecar or share the ACME volume with it."""
    images = {"dns": item["image"], "diagnostic-renewer": item["diagnostic_renewer_image"]}
    for spec in (workload["spec"]["template"]["spec"], pod["spec"]):
        containers = spec["containers"]
        if (len(containers) != len(images) or {c["name"]: c["image"] for c in containers} != images
                or spec.get("hostNetwork") or spec.get("initContainers") or spec.get("ephemeralContainers")):
            raise ValueError("ACME diagnostics require the exact two-container template")
        by_name = {c["name"]: c for c in containers}
        renewer = by_name["diagnostic-renewer"]
        mounts = by_name["dns"].get("volumeMounts", [])
        acme = [m["name"] for m in mounts if m.get("mountPath") == FILE.rsplit("/", 1)[0]]
        acme_names = {v["name"] for v in spec.get("volumes", [])
                      if v.get("configMap", {}).get("name") == item["config_map"]}
        via_projected = any(
            source.get("configMap", {}).get("name") == item["config_map"]
            for volume in spec.get("volumes", [])
            for source in volume.get("projected", {}).get("sources", [])
        )
        if (not acme_names or set(acme) != acme_names or len(acme) != 1 or renewer.get("ports")
                or via_projected or renewer.get("volumeDevices")
                or any(m.get("name") in acme_names for m in renewer.get("volumeMounts", []))
                or any(p.get("hostPort") for container in containers for p in container.get("ports", []))
                or renewer.get("securityContext", {}).get("privileged")
                or renewer.get("securityContext", {}).get("allowPrivilegeEscalation") is not False):
            raise ValueError("ACME diagnostic renewer has unexpected listener or projection access")
    statuses = pod["status"].get("containerStatuses", [])
    renewers = [s for s in statuses if s["name"] == "diagnostic-renewer"]
    if (len(statuses) != len(images) or len(renewers) != 1 or not renewers[0].get("ready")
            or not renewers[0].get("containerID")
            or renewers[0].get("imageID", "").removeprefix("docker-pullable://") != images["diagnostic-renewer"]):
        raise ValueError("ACME diagnostic renewer is not the exact running image")


def verify_public_selection(config, item, selector, pod):
    ns, name = config["namespace"], item["public_service"]
    args = ("get", "service", name, "-n", ns, "-o", "json")
    current = transport.read_json(*args)
    metadata, spec = current["metadata"], current["spec"]
    desired = transport.service({"namespace": ns, "generation": int(metadata["annotations"][transport.GENERATION])},
                                {"name": name, "address": item["address"], "port": 53, "targetPort": item["port"],
                                 "selector": selector})
    transport.validate_existing(current, desired)
    if (metadata.get("name") != name or metadata.get("namespace") != ns or metadata.get("uid") != item["public_service_uid"] or
            spec["selector"] != selector or any(p["port"] != 53 for p in spec["ports"]) or
            metadata["annotations"][transport.DIGEST] != desired["metadata"]["annotations"][transport.DIGEST]):
        raise ValueError("declared public Service does not select the exact ACME reader")
    slices = transport.read_json("get", "endpointslices", "-n", ns, "-l", "kubernetes.io/service-name=" + name,
                                 "-o", "json")["items"]
    if not slices or any(ep.get("targetRef", {}).get("uid") != pod["metadata"]["uid"]
                         for slice_ in slices for ep in slice_.get("endpoints", [])):
        raise ValueError("public ACME Service has an unexpected endpoint")
    transport.validate_handoff_endpoints(current, pod, slices, item["port"])
    if transport.read_json(*args)["metadata"]["resourceVersion"] != metadata["resourceVersion"]:
        raise ValueError("public ACME selection changed during observation")


def config_map(declared, item, ownership):
    raw = transport.kubectl("get", "configmap", item["config_map"], "-n", declared["namespace"],
                            "--ignore-not-found", "-o", "json")
    if not raw.strip():
        return None
    value = json.loads(raw)
    metadata = value["metadata"]
    if (metadata["namespace"] != declared["namespace"] or metadata["name"] != item["config_map"] or
            metadata.get("annotations", {}).get(OWNER) != ownership or metadata.get("deletionTimestamp") or
            metadata.get("ownerReferences") or set(value.get("data", {})) - {KEY} or value.get("binaryData") or
            value.get("immutable") is True):
        raise ValueError("ACME ConfigMap is not owned by the declared reader projection")
    return value


def project(config, item, ownership, envelope, *, expected=None, require_empty=False):
    prior = config_map(config, item, ownership)
    if require_empty and prior and prior.get("data"):
        raise ValueError("ACME reader preview cannot replace an existing projection")
    if expected is not None and prior != expected:
        raise ValueError("ACME projection changed before compare-and-swap")
    data = {KEY: envelope} if envelope else {}
    if prior is None:
        if not data:
            return
        command = ["create", "-f", "-", "-o", "name"]
        body = {"apiVersion": "v1", "kind": "ConfigMap", "metadata": {"name": item["config_map"],
                "namespace": config["namespace"], "annotations": {OWNER: ownership}}, "data": data}
    else:
        command = ["patch", "configmap", item["config_map"], "-n", config["namespace"], "--type=json",
                   "--patch-file=/dev/stdin", "-o", "name"]
        body = [{"op": "test", "path": "/metadata/" + k, "value": prior["metadata"][k]}
                for k in ("uid", "resourceVersion")]
        body.append({"op": "add", "path": "/data", "value": data})
    error = None
    try:
        transport.kubectl(*command, body=json.dumps(body))
    except (RuntimeError, subprocess.TimeoutExpired) as caught:
        error = caught
    live = config_map(config, item, ownership)
    if not live or live.get("data", {}) != data or prior and prior["metadata"]["uid"] != live["metadata"]["uid"]:
        raise ValueError("ACME ConfigMap CAS readback differs or outcome is unknown") from error


def project_all(config, home, values, process_verifier, *, fence_release, require_unselected=False, require_selected=False):
    """Sign per reader only after all checkpoints and the release are verified."""
    if not 1 <= len(config["readers"]) <= 8 or require_unselected == require_selected:
        raise ValueError("choose exactly one binding mode for a bounded set of ACME readers")
    fence_release()
    with ThreadPoolExecutor(max_workers=len(config["readers"])) as pool:
        observed = list(pool.map(lambda item: reader(config, item, process_verifier,
                                                   require_unselected=require_unselected,
                                                   require_selected=require_selected), config["readers"]))
    now = int(time.time())
    pending = []
    for item, receipt in zip(config["readers"], observed, strict=True):
        valid_until = datetime.fromisoformat(receipt["valid_until"].replace("Z", "+00:00"))
        expiry = min(now + (300 if require_unselected else 900), int(valid_until.timestamp()))
        if valid_until.tzinfo != timezone.utc or expiry <= now + 60:
            raise ValueError("ACME reader checkpoint expires before the challenge window")
        envelope = platform_acme_signer.sign(home, config["signer_generation"], config["public_key"], config["zone"],
                    receipt["release_id"], receipt["parent_hash"], receipt["fence"], values, expires=expiry, now=now) if values else None
        pending.append((item, envelope))
    fence_release()
    for item, envelope in pending:
        project(config, item, ownership(config, item), envelope, require_empty=require_unselected)
    return observed


def clear_preview(config, token):
    """Remove only the signed value from this run, even after a partial projection."""
    for item in config["readers"]:
        owner = ownership(config, item)
        existing = config_map(config, item, owner)
        if not existing or not existing.get("data"):
            continue
        envelope = existing["data"][KEY]
        platform_acme_signer.check_signature(config["public_key"], envelope)
        lease = json.loads(base64.b64decode(json.loads(envelope)["payload"], validate=True))
        if lease["values"] != [token]:
            raise ValueError("ACME projection changed; refusing to clear a different challenge")
        project(config, item, owner, None, expected=existing)


def ownership(config, item):
    identity = [config["namespace_uid"], config["zone"], config["public_key"], item["workload_uid"], item["config_map"]]
    return "sha256:" + hashlib.sha256(json.dumps(identity, separators=(",", ":")).encode()).hexdigest()
