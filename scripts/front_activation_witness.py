"""Capture a shared Front activation file through kubelet status, not exec."""

import json
import re
import subprocess
import time

from scripts import observe_front_candidate as front


DIRECTORY = "/var/lib/fugue-edge-front"
ACTIVATION = DIRECTORY + "/activation.json"
CONTAINER = "activation-witness"
LABEL = "fugue.dev/front-activation-witness"
MAX_BYTES = 2048
JOB_PREFIX = "fugue-front-activation-"
JOB_DEADLINE_SECONDS = 65
OBSERVATION_DEADLINE_SECONDS = 72
NAME = re.compile(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?")
UID = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}")
IMAGE = re.compile(r"[a-z0-9./_-]+@sha256:[a-f0-9]{64}")
REASON = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._:/-]{7,255}")


def shared_file(profile, old, candidate):
    """Permit one file only if both exact-node Fronts mount it read-only."""
    front.validate(profile)
    if (profile["activationPath"] != ACTIVATION
            or any(not NAME.fullmatch(profile[k]) for k in ("namespace", "node", "group"))
            or not 3 <= profile["samples"] <= 5):
        raise ValueError("node-local activation witness requires a bounded fixed-path profile")
    directory = "/var/lib/fugue/edge-owned/" + profile["group"] + "/front"
    uids, images = set(), []
    for pod in (old, candidate):
        meta, spec = pod["metadata"], pod["spec"]
        uid = meta.get("uid", "")
        if (not UID.fullmatch(uid) or uid in uids or meta.get("deletionTimestamp")
                or meta.get("namespace") != profile["namespace"] or spec.get("nodeName") != profile["node"]):
            raise ValueError("activation witness Front identity changed")
        uids.add(uid)
        containers = [c for c in spec.get("containers", []) if c.get("name") == "edge-front"]
        if len(containers) != 1:
            raise ValueError("activation witness Front container is ambiguous")
        container = containers[0]
        # Do not inherit arbitrary mounts or open a sibling file. Unambiguous
        # read-only directory mounts must resolve to the same single host file.
        mounts = container.get("volumeMounts", [])
        names = [m.get("name", "") for m in mounts]
        if (len(names) != 1 or not NAME.fullmatch(names[0])
                or mounts != [{"name": names[0], "mountPath": DIRECTORY, "readOnly": True}]
                or spec.get("volumes") != [{"name": names[0],
                                            "hostPath": {"path": directory, "type": "Directory"}}]):
            raise ValueError("Fronts do not share the declared read-only activation directory")
        if (not IMAGE.fullmatch(container.get("image", ""))
                or front.process_identity(pod)["imageID"].removeprefix("docker-pullable://") != container["image"]):
            raise ValueError("activation witness requires the exact running image")
        images.append(container["image"])
    return directory + "/activation.json", images[-1]


def job(profile, old, candidate):
    path, image = shared_file(profile, old, candidate)
    container = {
        "name": CONTAINER, "image": image, "imagePullPolicy": "Never",
        "command": ["/bin/sh", "-ec",
                    'test -f /activation.json; /bin/busybox head -c 2049 /activation.json > /dev/termination-log; '
                    'n=$(/bin/busybox wc -c < /dev/termination-log); test "$n" -gt 0 && test "$n" -le 2048'],
        "terminationMessagePolicy": "File",
        "securityContext": {"allowPrivilegeEscalation": False, "readOnlyRootFilesystem": True,
                            "capabilities": {"drop": ["ALL"]}, "seccompProfile": {"type": "RuntimeDefault"}},
        "resources": {"requests": {"cpu": "5m", "memory": "8Mi"}, "limits": {"cpu": "100m", "memory": "24Mi"}},
        "volumeMounts": [{"name": "activation", "mountPath": "/activation.json", "readOnly": True}],
    }
    pod = {"nodeName": profile["node"], "automountServiceAccountToken": False, "enableServiceLinks": False,
           "restartPolicy": "Never", "terminationGracePeriodSeconds": 1, "containers": [container],
           "volumes": [{"name": "activation", "hostPath": {"path": path, "type": "File"}}]}
    return {"apiVersion": "batch/v1", "kind": "Job",
            "metadata": {"generateName": JOB_PREFIX, "namespace": profile["namespace"],
                         "labels": {LABEL: "true"}},
            "spec": {"backoffLimit": 0, "activeDeadlineSeconds": JOB_DEADLINE_SECONDS, "ttlSecondsAfterFinished": 120,
                     "template": {"metadata": {"labels": {LABEL: "true"}}, "spec": pod}}}


def evidence(pod, declared, job_name, job_uid):
    spec = declared["spec"]["template"]["spec"]
    meta, actual = pod["metadata"], pod["spec"]
    owners = [o for o in meta.get("ownerReferences", []) if o.get("controller") is True]
    if meta.get("deletionTimestamp"):
        raise ValueError("activation witness Pod was deleted before its result could be verified")
    if (meta.get("namespace") != declared["metadata"]["namespace"] or meta.get("labels", {}).get(LABEL) != "true"
            or len(owners) != 1 or owners[0].get("kind") != "Job" or owners[0].get("uid") != job_uid
            or owners[0].get("name") != job_name or owners[0].get("apiVersion") != "batch/v1"):
        raise ValueError("activation witness Pod does not belong to the exact created Job")
    for key in ("hostNetwork", "hostPID", "hostIPC", "initContainers", "ephemeralContainers", "shareProcessNamespace"):
        if actual.get(key):
            raise ValueError("activation witness Pod has forbidden field: " + key)
    for key in ("nodeName", "automountServiceAccountToken", "restartPolicy", "volumes", "enableServiceLinks"):
        if actual.get(key) != spec[key]:
            raise ValueError("activation witness Pod differs in field: " + key)
    containers = actual["containers"]
    promised = spec["containers"][0]
    if (len(containers) != 1 or any(containers[0].get(k) != v for k, v in promised.items())
            or any(containers[0].get(k) for k in ("env", "envFrom", "ports", "args", "volumeDevices"))
            or containers[0].get("terminationMessagePath", "/dev/termination-log") != "/dev/termination-log"):
        raise ValueError("activation witness changed its declared container")
    status = pod.get("status", {})
    if status.get("phase") not in ("Succeeded", "Failed"):
        return None
    states = status.get("containerStatuses", [])
    if (status.get("phase") != "Succeeded" or len(states) != 1 or states[0].get("name") != CONTAINER
            or states[0].get("restartCount") != 0
            or states[0].get("imageID", "").removeprefix("docker-pullable://") != promised["image"]):
        raise ValueError("activation witness did not succeed with its pinned image")
    terminated = states[0].get("state", {}).get("terminated", {})
    message = terminated.get("message", "")
    if terminated.get("exitCode") != 0 or not isinstance(message, str) or not 1 <= len(message.encode("utf-8")) <= MAX_BYTES:
        raise ValueError("activation witness did not return a bounded file snapshot")
    required = {"schema", "edge_group_id", "generation", "active_slot", "bundle_generation", "worker_source_commit",
                "worker_image_digest", "authority", "operation", "reason", "updated_at"}

    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("duplicate activation fields")
        return result
    try:
        value = json.loads(message, object_pairs_hook=unique)
        rollback = value.get("rollback_of_generation", 0) if isinstance(value, dict) else None
        if (not isinstance(value, dict) or not required <= value.keys() <= required | {"previous_slot", "rollback_of_generation"}
                or value["schema"] != "edge-front-group-activation/v1" or value["authority"] != "edge-control"
                or not NAME.fullmatch(value["edge_group_id"])
                or type(value["generation"]) is not int or not 0 < value["generation"] < 2**64
                or value["active_slot"] not in ("a", "b") or value.get("previous_slot", "") not in ("", "a", "b")
                or not value["bundle_generation"] or value["bundle_generation"].strip() != value["bundle_generation"]
                or value["operation"] not in ("initialize", "promote", "rollback")
                or type(rollback) is not int or not 0 <= rollback < value["generation"]
                or (rollback > 0) != (value["operation"] == "rollback")
                or not REASON.fullmatch(value["reason"])
                or not re.fullmatch(r"[a-f0-9]{40}", value["worker_source_commit"])
                or not re.fullmatch(r"sha256:[a-f0-9]{64}", value["worker_image_digest"])):
            raise ValueError("activation fields invalid")
        front.timestamp(value["updated_at"])
    except (TypeError, ValueError, AttributeError):
        raise ValueError("activation witness returned an invalid file snapshot") from None
    return value


def capture(profile, old, candidate):
    """Create once. A failed or ambiguous capture never becomes reusable evidence."""
    declared = job(profile, old, candidate)
    try:
        result = subprocess.run(["kubectl", "create", "-n", profile["namespace"], "--request-timeout=7s", "-f", "-", "-o", "json"],
                                input=front.canonical(declared), capture_output=True, text=True, timeout=9, check=True)
        meta = json.loads(result.stdout)["metadata"]
    except (subprocess.SubprocessError, OSError, KeyError, ValueError):
        raise ValueError("could not create the bounded activation witness") from None
    job_uid, job_name = meta.get("uid", ""), meta.get("name", "")
    if (not UID.fullmatch(job_uid) or meta.get("namespace") != profile["namespace"]
            or not NAME.fullmatch(job_name) or not job_name.startswith(JOB_PREFIX) or meta.get("deletionTimestamp")
            or meta.get("labels", {}).get(LABEL) != "true"):
        raise ValueError("could not bind the created activation witness")
    # A remote kubelet can take tens of seconds to start an already cached
    # image. Give the Job time for both startup and publishing terminal status.
    deadline = time.monotonic() + OBSERVATION_DEADLINE_SECONDS
    selector = "batch.kubernetes.io/controller-uid=" + job_uid
    while time.monotonic() < deadline:
        response = front.read("get", "pods", "-n", profile["namespace"], "--request-timeout=5s",
                              "-l", selector, "-o", "json", attempts=1)
        items = response["items"]
        if response.get("metadata", {}).get("continue") or len(items) > 1:
            raise ValueError("activation witness Pod is ambiguous")
        if items:
            activation = evidence(items[0], declared, job_name, job_uid)
            if activation is not None:
                if activation["edge_group_id"] != profile["group"]:
                    raise ValueError("activation witness belongs to another group")
                for pod, selector, pinned in ((old, profile["legacySelector"], False),
                                              (candidate, profile["candidateSelector"], True)):
                    front.require_activation_ready(profile, pod, activation)
                    live = front.pod(profile, selector, pinned, singleton_selector=True, pinned_serving=pinned)
                    if (live["metadata"]["uid"] != pod["metadata"]["uid"] or live["spec"] != pod["spec"]
                            or front.process_identity(live) != front.process_identity(pod)):
                        raise ValueError("Front process changed during the activation witness")
                return activation
        time.sleep(1)
    raise ValueError("node-local activation witness did not finish")


def fixed_activation_capture():
    """Require one stable durable activation across all independent samples."""
    baseline = None

    def observe(profile, old, candidate):
        nonlocal baseline
        fresh = capture(profile, old, candidate)
        if baseline is not None and fresh != baseline:
            raise ValueError("durable activation changed across probe observation samples")
        baseline = fresh
        return fresh

    return observe
