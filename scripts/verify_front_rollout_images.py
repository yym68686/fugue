"""Check the prepared Front images on the target node before replacing its Pod."""

import argparse
from hashlib import sha256
import json
from pathlib import Path
import re
import subprocess
import time

from scripts import check_unselected_dns_roll as kube
from scripts import check_unselected_front_roll as guard


PREFIX = "fugue-front-image-check-"
MARKER = "release.fugue.dev/front-image-check"
DEADLINE = 300
# Keep the controller's Pod teardown outside the runner's proof window.
# The client still rejects evidence after DEADLINE and never re-creates the Job.
JOB_DEADLINE = DEADLINE + 30
SHA = re.compile(r"[a-f0-9]{40}")
DIGEST = re.compile(r"sha256:[a-f0-9]{64}")
WAIT_REASONS = {
    "ErrImagePull": "image pull failed",
    "ImagePullBackOff": "image pull backoff",
    "InvalidImageName": "invalid image reference",
    "ErrImageNeverPull": "image not present",
    "CreateContainerConfigError": "container configuration error",
    "CreateContainerError": "container creation error",
    "RunContainerError": "container start error",
    "ContainerCreating": "container creation pending",
    "PodInitializing": "Pod initialization pending",
}


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(directory, name):
    with (directory / name).open("rb") as handle:
        raw = handle.read((4 << 20) + 1)
    require(0 < len(raw) <= 4 << 20, "prepared Front release document exceeds its bound")
    raw = raw.strip()
    return json.loads(raw), "sha256:" + sha256(raw).hexdigest()


def images(config, directory, *, component, revision):
    require(config.get("verifyImagesBeforeRoll") is True and kube.valid(kube.NAME, component)
            and component.startswith("edge-client-front-") and kube.valid(SHA, revision),
            "expected an exact opted-in Front release")
    prepared, _ = read(directory, "execution-plan.json")
    artifact, _ = read(directory, "artifact-receipt.json")
    require(prepared["component"] == artifact["component"] == component
            and prepared["configSha"] == artifact["configSha"] == revision
            and prepared["artifactDigest"] == artifact["receiptDigest"]
            and prepared["forward"]["imageRef"] == artifact["immutableRef"]
            and prepared["forward"]["ociRevision"] == artifact["ociRevision"] == revision
            and prepared["prewrite"]["uid"] == config["daemonSetUID"]
            and prepared["prewrite"]["generation"] == config["daemonSetGeneration"]
            and not prepared.get("degradedPredecessor") and not prepared.get("alreadyConverged")
            and artifact["platform"] == "linux/amd64" and kube.valid(DIGEST, artifact["platformManifestDigest"]),
            "candidate image check is not bound to the prepared Front release")
    pinned, tolerations = {}, None
    for target_key, filename in (("lkg", "lkg.json"), ("forward", "forward.json")):
        target = prepared[target_key]
        manifest, digest = read(directory, filename)
        require(target["present"] is True and digest == target["manifestDigest"]
                and manifest["kind"] == "ComponentResourceSet",
                "Front image check manifest differs from the prepared release")
        workloads = [obj for obj in manifest["items"] if obj["kind"] == "DaemonSet"]
        require(len(workloads) == 1 and
                (workloads[0]["metadata"]["namespace"], workloads[0]["metadata"]["name"]) ==
                (config["namespace"], config["daemonSet"]), "expected the exact one-node Front DaemonSet")
        spec = workloads[0]["spec"]["template"]["spec"]
        require(spec.get("nodeSelector") == {"kubernetes.io/hostname": config["node"]}
                and not any(spec.get(field) for field in ("initContainers", "ephemeralContainers", "imagePullSecrets")),
                "Front image check requires the reviewed node and no additional image sources")
        if tolerations is None:
            tolerations = spec.get("tolerations", [])
        require(spec.get("tolerations", []) == tolerations, "Front image check cannot change node tolerations")
        containers = spec["containers"]
        named = {container["name"]: container for container in containers}
        require(len(named) == len(containers) and named.keys() <= {"edge-front", "diagnostic-renewer"}
                and "edge-front" in named and named["edge-front"]["image"] == target["imageRef"],
                "unexpected executable in the prepared Front template")
        for container in containers:
            image = container["image"]
            require(kube.valid(kube.IMAGE, image) and container.get("imagePullPolicy") == "IfNotPresent",
                    "Front image check requires an immutable image with IfNotPresent")
            pinned.setdefault(image, set()).add(image.rsplit("@", 1)[1])
    pinned[artifact["immutableRef"]].add(artifact["platformManifestDigest"])
    return pinned, tolerations


def job(config, pinned, tolerations):
    containers = [
        {"name": f"check-{index}", "image": image, "imagePullPolicy": "IfNotPresent",
         "command": ["/bin/sh", "-ec", "exit 0"],
         "resources": {"requests": {"cpu": "5m", "memory": "8Mi"}, "limits": {"cpu": "100m", "memory": "24Mi"}},
         "securityContext": {"runAsNonRoot": True, "runAsUser": 65532, "runAsGroup": 65532,
                             "allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                             "capabilities": {"drop": ["ALL"]}, "seccompProfile": {"type": "RuntimeDefault"}}}
        for index, image in enumerate(pinned)
    ]
    affinity = {"nodeAffinity": {"requiredDuringSchedulingIgnoredDuringExecution": {"nodeSelectorTerms": [
        {"matchFields": [{"key": "metadata.name", "operator": "In", "values": [config["node"]]}]},
    ]}}}
    return {"apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"generateName": PREFIX, "namespace": config["namespace"], "labels": {MARKER: "true"}},
            "spec": {"backoffLimit": 0, "activeDeadlineSeconds": JOB_DEADLINE, "ttlSecondsAfterFinished": 120,
                     "template": {"metadata": {"labels": {MARKER: "true"}},
                                  "spec": {"automountServiceAccountToken": False, "enableServiceLinks": False,
                                           "restartPolicy": "Never", "terminationGracePeriodSeconds": 1,
                                           "nodeSelector": {"kubernetes.io/hostname": config["node"]},
                                           "affinity": affinity, "tolerations": tolerations, "containers": containers}}}}


def node_identity(config, read_live):
    node = read_live("get", "node", config["node"], "-o", "json")
    meta, status = node["metadata"], node["status"]
    ready = [row for row in status["conditions"] if row["type"] == "Ready"]
    require(meta["name"] == config["node"] and kube.valid(kube.UID, meta["uid"])
            and not meta.get("deletionTimestamp") and not node["spec"].get("unschedulable")
            and len(ready) == 1 and ready[0]["status"] == "True"
            and (status["nodeInfo"]["operatingSystem"], status["nodeInfo"]["architecture"]) == ("linux", "amd64"),
            "Front target node is not Ready for the image check")
    return meta["uid"], ready[0]["lastTransitionTime"]


def result(pod, declared, config, name, uid, pinned):
    meta, spec = pod["metadata"], pod["spec"]
    expected = declared["spec"]["template"]["spec"]
    refs = [ref for ref in meta.get("ownerReferences", ()) if ref.get("controller") is True]
    require(meta["namespace"] == config["namespace"] and kube.valid(kube.UID, meta["uid"])
            and meta.get("labels", {}).get(MARKER) == "true"
            and len(refs) == 1 and (refs[0]["apiVersion"], refs[0]["kind"], refs[0]["name"], refs[0]["uid"]) ==
            ("batch/v1", "Job", name, uid), "Front image check Pod belongs to a different Job")
    require(not meta.get("deletionTimestamp"), "Front image check Pod is terminating")
    require(all(spec.get(key) == expected[key] for key in (
                "automountServiceAccountToken", "enableServiceLinks", "restartPolicy", "nodeSelector", "affinity"))
            and spec.get("nodeName") in (None, "", config["node"])
            and not any(spec.get(key) for key in ("volumes", "imagePullSecrets", "hostNetwork", "hostPID", "hostIPC",
                                                  "shareProcessNamespace", "initContainers", "ephemeralContainers")),
            "Front image check Pod no longer has its isolated execution boundary")
    actual = spec["containers"]
    require(len(actual) == len(expected["containers"]) and all(
        all(got.get(k) == v for k, v in want.items())
        and not any(got.get(k) for k in ("args", "env", "envFrom", "ports", "volumeMounts", "volumeDevices"))
        for got, want in zip(actual, expected["containers"], strict=True)), "Front image check does not run its fixed command")
    status = pod["status"]
    if status.get("phase") not in ("Succeeded", "Failed"):
        return None
    require(status["phase"] == "Succeeded" and spec.get("nodeName") == config["node"],
            "Front image check did not complete on the target node")
    states = status.get("containerStatuses", [])
    require(len(states) == len(actual) and {s["name"] for s in states} == {c["name"] for c in actual},
            "Front image check is missing container results")
    expected_images = {c["name"]: c["image"] for c in actual}
    for state in states:
        image = expected_images[state["name"]]
        identity = state.get("imageID", "").rsplit("@", 1)[-1].rsplit("://", 1)[-1]
        require(identity in pinned[image] and state.get("restartCount") == 0
                and state.get("state", {}).get("terminated", {}).get("exitCode") == 0,
                "Front image check did not start the exact image")
    return meta["uid"]


def create(declared):
    response = subprocess.run(["kubectl", "--request-timeout=8s", "create", "-f", "-", "-o", "json"],
                              input=json.dumps(declared), capture_output=True, text=True, timeout=12, check=True)
    return json.loads(response.stdout)


def pending_stage(pod, declared):
    """Describe only allowlisted status for a verified check Pod."""
    status = pod["status"]
    if not pod["spec"].get("nodeName"):
        for condition in status.get("conditions", []):
            if (condition.get("type"), condition.get("status"), condition.get("reason")) == (
                    "PodScheduled", "False", "Unschedulable"):
                return "Pod unschedulable"
        return "Pod not yet scheduled"
    expected = {container["name"] for container in declared["spec"]["template"]["spec"]["containers"]}
    waits = {}
    for container in status.get("containerStatuses", []):
        name = container.get("name")
        if name not in expected or name in waits:
            continue
        reason = container.get("state", {}).get("waiting", {}).get("reason")
        if reason is not None:
            waits[name] = WAIT_REASONS.get(reason, "unclassified wait") if isinstance(reason, str) else "unclassified wait"
    if waits:
        return ", ".join(f"{name}: {waits[name]}" for name in sorted(waits))
    return "scheduled Pod has not completed its image checks"


def observe(config, pinned, tolerations, *, read_live=kube.kubectl, start=create, clock=time.monotonic, sleep=time.sleep):
    before = node_identity(config, read_live)
    declared = job(config, pinned, tolerations)
    ns = config["namespace"]
    created = start(declared)
    meta, submitted = created["metadata"], created["spec"]
    uid, name = meta["uid"], meta["name"]
    require(kube.valid(kube.UID, uid) and kube.valid(kube.NAME, name) and name.startswith(PREFIX)
            and meta["namespace"] == ns and not meta.get("deletionTimestamp") and meta.get("labels", {}).get(MARKER) == "true"
            and all(submitted.get(key) == declared["spec"][key]
                    for key in ("backoffLimit", "activeDeadlineSeconds", "ttlSecondsAfterFinished")),
            "cannot bind the created Front image check")
    deadline = clock() + DEADLINE
    stage = "no check Pod observed"
    while clock() < deadline:
        listing = read_live("get", "pods", "-n", ns, "-l", "batch.kubernetes.io/controller-uid=" + uid, "-o", "json")
        if clock() >= deadline:
            break
        require(not listing.get("metadata", {}).get("continue") and len(listing["items"]) <= 1,
                "Front image check Pod listing is ambiguous")
        if listing["items"]:
            observed = listing["items"][0]
            pod = result(observed, declared, config, name, uid, pinned)
            if pod:
                require(node_identity(config, read_live) == before and clock() < deadline,
                        "Front target node or image check window changed")
                return {"nodeUID": before[0], "jobUID": uid, "podUID": pod, "images": sorted(pinned)}
            stage = pending_stage(observed, declared)
        else:
            stage = "no check Pod observed"
        sleep(2)
    raise ValueError("Front images were not verified on the target node before the release deadline: " + stage)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("guard", type=Path)
    parser.add_argument("execution", type=Path)
    parser.add_argument("--component", required=True)
    parser.add_argument("--revision", required=True)
    args = parser.parse_args()
    try:
        config = guard.validate(json.loads(args.guard.read_text()))
        pinned, tolerations = images(config, args.execution, component=args.component, revision=args.revision)
        guard.snapshot(config, guard.transport.Cluster(config))
        print(json.dumps(observe(config, pinned, tolerations), sort_keys=True))
    except (KeyError, OSError, ValueError, TypeError, subprocess.SubprocessError) as exc:
        detail = str(exc) if isinstance(exc, ValueError) and not isinstance(exc, json.JSONDecodeError) else "unavailable or malformed check evidence"
        parser.exit(1, f"Front image preflight refused: {detail}\n")


if __name__ == "__main__":
    main()
