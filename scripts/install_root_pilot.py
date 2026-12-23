"""Create the opt-in directory driver and its fences, never enroll media or enable admission."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import subprocess
import time

CONFIG = Path("deploy/environments/production/node-storage/root-pilot.json")
NAMESPACE = "fugue-system"
DRIVER = "fugue-root-localpv"
CLASS = "fugue-elastic-ext4-v2"
POLICIES = ("fugue-node-storage-claims", "fugue-node-storage-consumers", DRIVER)
# The driver gets no PV permission before the fences. Publish the class last.
ORDER = ([(kind, name) for kind in ("ValidatingAdmissionPolicy", "ValidatingAdmissionPolicyBinding")
          for name in POLICIES] +
         [(kind, DRIVER) for kind in ("ServiceAccount", "ClusterRole", "ClusterRoleBinding", "Deployment")] +
         [("StorageClass", CLASS)])


def require(ok, why):
    if not ok:
        raise ValueError(why)


def run(*args, data=None):
    return subprocess.run(args, input=data, text=True, stdout=subprocess.PIPE, check=True, timeout=200).stdout


def kube(*args, data=None):
    return run("kubectl", "--request-timeout=20s", *args, "-o=json", data=data)


def validate(config):
    require(set(config) == {"version", "node", "nodeUID", "systemUUIDSHA256", "manifestSHA256"}
            and config["version"] == 1 and type(config["version"]) is int
            and re.fullmatch(r"[a-z0-9]([a-z0-9.-]{0,61}[a-z0-9])?", config["node"])
            and re.fullmatch(r"[a-f0-9]{8}(-[a-f0-9]{4}){3}-[a-f0-9]{12}", config["nodeUID"])
            and all(re.fullmatch("[a-f0-9]{64}", config[key]) for key in ("systemUUIDSHA256", "manifestSHA256")),
            "one exact node, firmware, and manifest are required")


def render(name):
    return run("helm", "template", "fugue", "deploy/helm/fugue", "--namespace", NAMESPACE,
               "--set", "nodeStorage.enabled=true,nodeStorage.rootPilotProvisioner=true",
               "--set-string", "nodeStorage.rootPilotNodeName=" + name,
               "--show-only", "templates/node-storage.yaml", "--show-only", "templates/root-localpv.yaml")


def documents(config, manifest):
    validate(config)
    require(hashlib.sha256(manifest.encode()).hexdigest() == config["manifestSHA256"], "render differs from review")
    docs = {}
    for doc in re.split(r"(?m)^---\s*$", manifest):
        if not doc.strip():
            continue
        kind = re.search(r"(?m)^kind: (\w+)$", doc)[1]
        name = re.search(r"(?m)^  name: ([a-z0-9-]+)$", doc)[1]
        key = (kind, name)
        require(key in ORDER and key not in docs, "unexpected or duplicate pilot resource")
        docs[key] = doc
    require(set(docs) == set(ORDER), "incomplete pilot resources")
    return docs


def check_node(config, node):
    meta, status = node["metadata"], node["status"]
    info = status["nodeInfo"]
    health = {c["type"]: c["status"] for c in status["conditions"]}
    require(meta["name"] == config["node"] == meta["labels"]["kubernetes.io/hostname"]
            and meta["uid"] == config["nodeUID"] and not meta.get("deletionTimestamp")
            and hashlib.sha256(info["systemUUID"].lower().encode()).hexdigest() == config["systemUUIDSHA256"]
            and info["architecture"] == "amd64" and info["operatingSystem"] == "linux"
            and not node["spec"].get("unschedulable") and health.get("Ready") == "True"
            and health.get("DiskPressure") == "False", "pilot node not eligible or identity changed")


def get(kind, name, *options):
    raw = kube("get", kind, name, *options)
    return json.loads(raw) if raw.strip() else None


def verify(key, obj):
    kind, name = key
    meta = obj["metadata"]
    ns = NAMESPACE if kind in ("Deployment", "ServiceAccount") else ""
    require(obj["kind"] == kind and meta["name"] == name and meta.get("namespace", "") == ns
            and not meta.get("deletionTimestamp") and not meta.get("ownerReferences"), "unexpected resource identity")
    if kind == "ValidatingAdmissionPolicy":
        status = obj.get("status", {})
        require(not (status.get("typeChecking") or {}).get("expressionWarnings"), "invalid admission expressions")
    if kind == "StorageClass":
        require(obj["provisioner"] == "openebs.io/local" and obj["reclaimPolicy"] == "Retain"
                and obj["volumeBindingMode"] == "WaitForFirstConsumer" and not obj.get("allowVolumeExpansion")
                and not any(k.endswith("/is-default-class") for k in meta["annotations"]), "unsafe directory class")


def check_driver(config, desired, pods):
    require(len(pods) == 1 and not pods[0]["metadata"].get("deletionTimestamp"), "driver must be unique")
    spec = pods[0]["spec"]
    container, = spec["containers"]
    observed, = pods[0]["status"]["containerStatuses"]
    reviewed, = desired["spec"]["template"]["spec"]["containers"]
    image = reviewed["image"]
    require(spec["nodeName"] == config["node"] and spec["serviceAccountName"] == DRIVER
            and container["args"] == ["--node-deployment", "--logtostderr=true"]
            and container["image"] == image and "@sha256:" in image
            and observed["imageID"].split("@")[-1] == image.split("@")[-1]
            and observed["ready"] and "running" in observed["state"] and observed["restartCount"] == 0,
            "driver identity, placement or stability check failed")


def check_cluster(config):
    check_node(config, get("node", config["node"]))
    controller = get("deployment.apps", "fugue-fugue-controller", "-n", NAMESPACE)
    require(controller["spec"]["template"]["spec"]["serviceAccountName"] == "fugue-fugue-control-plane-sa"
            and controller["status"].get("readyReplicas", 0) == controller["spec"]["replicas"] > 0,
            "live controller does not match storage admission")
    classes = json.loads(kube("get", "storageclasses"))["items"]
    require(not any(c.get("provisioner") == "openebs.io/local" for c in classes),
            "existing Hostpath classes require independent review")
    require(not any(p.get("spec", {}).get("storageClassName") == CLASS for kind in ("pv", "pvc")
                    for p in json.loads(kube("get", kind, "-A"))["items"]), "existing pilot claim or volume")


def install(config, manifest, apply=False):
    docs = documents(config, manifest)
    check_cluster(config)
    # This is a first installation. Never adopt or replace any live object.
    for key in ORDER:
        ns = ["-n", NAMESPACE] if key[0] in ("ServiceAccount", "Deployment") else []
        require(get(*key, *ns, "--ignore-not-found") is None, "existing resource: " + "/".join(key))
        verify(key, json.loads(kube("create", "-f", "-", "--validate=strict", "--dry-run=server", data=docs[key])))
    print("All pilot resources passed server validation")
    if not apply:
        return
    check_cluster(config)
    for key in ORDER:
        kind, name = key
        if kind == "ValidatingAdmissionPolicyBinding":
            for _ in range(20):
                policy = get("ValidatingAdmissionPolicy", name)
                verify(("ValidatingAdmissionPolicy", name), policy)
                if policy.get("status", {}).get("observedGeneration") == policy["metadata"]["generation"]:
                    break
                time.sleep(1)
            else:
                raise ValueError("admission policy has not been observed")
        if kind in ("ClusterRoleBinding", "StorageClass"):
            check_node(config, get("node", config["node"]))
        created = json.loads(kube("create", "-f", "-", "--validate=strict", data=docs[key]))
        verify(key, created)
        ns = ["-n", NAMESPACE] if kind in ("ServiceAccount", "Deployment") else []
        if kind == "Deployment":
            run("kubectl", *ns, "rollout", "status", "deployment/" + DRIVER, "--timeout=150s")
            pods = json.loads(kube("get", "pods", *ns, "-l", "app.kubernetes.io/name=" + DRIVER))["items"]
            check_driver(config, created, pods)
        live = get(kind, name, *ns)
        verify(key, live)
        require(live["metadata"]["uid"] == created["metadata"]["uid"], "resource replaced during publication")
        print("Verified", kind, name, flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    require(CONFIG.is_file() and not CONFIG.is_symlink(), "missing declaration")
    config = json.loads(CONFIG.read_text())
    validate(config)
    install(config, render(config["node"]), args.apply)
