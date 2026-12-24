"""Bind a node intent to the existing production release planner and monitor."""
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess

from scripts import check_http3_ingress as ingress
from scripts import http3_worker_access
from scripts import reconcile_front_probe_transport as transport
from scripts.edge_fleet import ANNOUNCEMENT, COMPONENT, POLICY, one, require, front
from scripts.edge_fleet_ingress import owner, render_listener

API = "release.fugue.dev/v2"
ROOT = Path(".tmp/edge-fleet")


STATE = "fugue-edge-fleet"
LABELS = {"app.kubernetes.io/managed-by": STATE}
SCHEMA = "fugue.edge-fleet-status/v1"


class PublicProbeDeadline(TimeoutError):
    """A public read timed out without establishing a route witness."""


def probe_public(policy, v, probe):
    host = policy["probe"]
    args = [probe, v["address"], host["host"], host["path"], v["node"], v["group"]]
    try:
        h2, h3 = [json.loads(command([*args, protocol], timeout=20)) for protocol in ("h2", "h3")]
    except subprocess.CalledProcessError as exc:
        if exc.returncode != 75:  # EX_TEMPFAIL from fugue-edge-fleet-probe
            raise
        raise PublicProbeDeadline(f"{exc.cmd[-1]} public witness timed out") from exc
    require(h2["proof"] == h3["proof"] and h2["body"] == h3["body"] and h3["altSvc"] == ""
            and h2["altSvc"] in ("", ANNOUNCEMENT), "public route or application mismatch")
    return {"at": front.now().isoformat(timespec="seconds"), "host": host["host"], "proof": h2["proof"], "body": h2["body"], "altSvc": h2["altSvc"]}


def digest(raw):
    return "sha256:" + hashlib.sha256(raw).hexdigest()


def read_config(ns, name):
    return transport.kubectl("get", "configmap", "-n", ns, name, "--ignore-not-found", "-o", "json")


def predecessor(ns, pod, version, *, plan_digest=None):
    """This is the renderer input. The Go planner separately validates the entire immutable bundle."""
    component = pod["metadata"]["labels"][COMPONENT]
    pointer = read_config(ns, "fugue-release-monitor-" + component)
    require(pointer, "verified predecessor not found")
    status = json.loads(pointer["data"]["state.json"])
    require(status["component"] == component and not status.get("rollbackStatus")
            and status["consecutiveFailures"] == 0, "monitor has not verified the previous release")
    record = read_config(ns, pointer["data"]["recordName"])
    require(record and record.get("immutable") is True
            and record["metadata"]["labels"]["fugue.pro/component"] == component, "missing immutable release")
    data = record["data"]
    plan = json.loads(data["release-plan.json"])
    if plan_digest is not None:
        require(plan["planDigest"] == plan_digest == pod["metadata"]["annotations"]["fugue.pro/release-plan-digest"],
                "different release plan reached the controller")
    release = one((r for r in plan["releases"]
                   if r["component"] == component), "previous component release")
    result = json.loads(data["terminal-result.json"])
    final = result["final"]
    ref = owner(pod)
    ds = ingress.kubectl("get", "daemonset", "-n", ns, ref["name"], "-o", "json")
    require(result["status"] == "verified" and final["uid"] == ref["uid"] == ds["metadata"]["uid"]
            and final["generation"] == ds["metadata"]["generation"]
            and release["workload"]["name"] == ref["name"]
            and final["configSha"] == version["revision"] and final["imageId"] == version["digest"]
            and json.loads(data["record.json"])["recordDigest"] == status["recordDigest"],
            "live controller differs from verified predecessor")
    return release, json.loads(data["forward.json"])


def declaration(policy, v):
    previous = old = None
    if v["listener"]:
        previous, old = predecessor(v["namespace"], v["listener"], v["versions"]["http3"])
    manifest, guard = render_listener(policy, v, old)
    ds = one((item for item in manifest["items"] if item["kind"] == "DaemonSet"), "listener DaemonSet")
    name = v["workload"]
    workload = {"apiVersion": "apps/v1", "kind": "DaemonSet", "container": "http3",
                "namespace": v["namespace"], "name": name, "fieldManager": name,
                "replicas": 0, "healthTimeoutSeconds": 300, "rolloutMode": "rolling" if old else "on-delete"}
    health = [{"type": "daemonset", "name": name}, {"type": "pod-http", "name": name, "port": "health",
                                                "path": "/readyz", "expected": '"status":"ready"'}]
    return component_files(policy, v, ds["metadata"]["labels"][COMPONENT], workload, health, manifest, guard,
                           previous, v["versions"].get("http3"))


def resource_identity(item):
    # Match ResourceIdentity.key in the production writer. Keep duplicates
    # visible so the writer rejects conflicting declarations.
    meta = item["metadata"]
    return item["apiVersion"], item["kind"], meta.get("namespace", ""), meta["name"]


def component_files(policy, v, component, workload, health, manifest, guard, previous, prior, *, targets=None):
    require(bool(previous) == bool(prior), "ambiguous predecessor")
    revision = prior["revision"] if prior else ""
    intent = {"apiVersion": API, "kind": "ProductionComponentIntent", "component": component,
              "generation": previous["intentGeneration"] + 1 if previous else 1,
              "expectedPreviousPresent": bool(previous), "expectedPreviousConfigSha": revision,
              "expectedPreviousManifestSha": revision, "expectedPreviousOciRevision": revision,
              "expectedPreviousImageDigest": prior["digest"] if prior else "", "rollback": "previous-git-lkg"}
    if previous:
        repository = previous["artifact"]["repository"]
        if repository != policy["target"]["repository"]:
            intent["expectedPreviousRepository"] = repository
    kind = workload["container"]
    if kind == "edge-front" and guard.get("unready"):
        intent["unreadyFrontGuardDigest"] = digest((front.canonical(guard) + "\n").encode())
    authorization = {"commit": os.environ["FUGUE_FLEET_COMMIT"], "policyDigest": digest(POLICY.read_bytes()),
                     "component": component, "node": v["node"], "nodeUID": v["nodeUID"], "group": v["group"]}
    manifest = {**manifest, "items": sorted(manifest["items"], key=resource_identity)}
    inputs = {"authorization.json": authorization, "intent.json": intent,
              "resources.json": manifest, "guard.json": guard}
    raw = {name: (front.canonical(doc) + "\n").encode() for name, doc in inputs.items()}
    directory = ROOT / hashlib.sha256(b"".join(item + b"\0" for item in raw.values())).hexdigest()
    package = "./cmd/fugue-edge-front" if kind == "edge-front" else "./cmd/fugue-edge"
    artifact = {"buildPackage": package, "context": ".", "dockerfile": "Dockerfile.edge",
                "repository": policy["target"]["repository"]}
    entry = {"id": component, "family": "edge" if kind == "edge" else "edge-client",
             "artifact": artifact, "health": health,
             "concurrency": "fugue-production-" + component, "sourceRoots": ["Dockerfile.edge"],
             "workload": workload, "intentPath": str(directory / "intent.json"),
             "manifestPath": str(directory / "resources.json")}
    if kind == "edge":
        require(targets and not previous, "new fixed Worker requires explicit artifact targets")
        entry["artifactTargets"] = targets
    registry = {"apiVersion": API, "kind": "ProductionComponentRegistry", "components": [entry]}
    raw["components.json"] = (front.canonical(registry) + "\n").encode()
    guard_name = {"http3": "ingress", "edge": "idle-slot", "edge-front": "unselected-front"}[workload["container"]]
    raw[guard_name + ".json"] = raw["guard.json"]
    return component, directory, raw


def persist(directory, files):
    require(directory.parent == ROOT and directory.resolve() == Path.cwd() / directory, "unsafe fleet directory")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    for name, raw in files.items():
        path = directory / name
        if not path.exists():
            with path.open("xb") as dst:
                dst.write(raw)
        require(not path.is_symlink() and path.is_file() and path.stat().st_nlink == 1
                and path.read_bytes() == raw, "fleet declaration changed")


def command(args, output=None, timeout=120):
    if output:
        with output.open("xb") as dst:
            subprocess.run(args, stdout=dst, check=True, timeout=timeout)
        return
    return subprocess.check_output(args, text=True, timeout=timeout).strip()


def prepare(policy, component, directory, work, tool):
    """Dry-run and materialize a rollback-capable plan. All files are archived before execute."""
    target = policy["target"]
    revision = target["revision"]
    plan = work / "plan.json"
    receipt = work / "receipt.json"
    verification = work / "verification.json"
    shutil.copytree(directory, work / "declaration")
    command([tool, "fleet-plan", directory, revision], plan)
    command([tool, "preflight", plan, revision, work / "preflight"])
    command(["python3", "-B", "scripts/verify_registry_image.py", "--image",
             target["repository"] + "@" + target["digest"], "--platform", "linux/amd64", "--expected-revision",
             revision, "--timeout-seconds", "45", "--request-timeout-seconds", "8",
             "--max-attempts", "3", "--retry-delay-seconds", "0.2"], verification)
    command([tool, "receipt", plan, component, verification], receipt)
    command([tool, "prepare", plan, component, receipt, work / "execution", work / "preparation.json"], timeout=240)
    writer = command([tool, "emit-delivery", plan, component])
    return writer


def check_listener(directory, v):
    require((directory / "ingress.json").read_bytes() == (directory / "guard.json").read_bytes(),
            "listener guard changed")
    http3_worker_access.main(directory, v["namespace"])
    ingress.main(directory, v["namespace"], v["workload"])


def execute(work, tool):
    result = work / "terminal.json"
    try:
        command([tool, "execute", work / "execution"], result, 900)
    except subprocess.CalledProcessError:
        command([tool, "reconcile", work / "execution", result], work / "reconciliation.json")
        raise
    receipt = json.loads(result.read_text())
    require(receipt["status"] == "verified", "release did not reach a verified result")
    return receipt


def ahead_of_policy(policy, version):
    target = policy["target"]
    if version["revision"] == target["revision"]:
        require(version["digest"] == target["digest"], "ambiguous release digest")
        return False
    base = command(["git", "merge-base", version["revision"], target["revision"]])
    require(base in (version["revision"], target["revision"]), "divergent Edge release histories")
    return base == target["revision"]


def require_upgrade(policy, version):
    require(not ahead_of_policy(policy, version), "release would downgrade an Edge runtime")
