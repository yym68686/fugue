#!/usr/bin/env python3
"""One management-host poll. The privileged program is installed at a reviewed revision."""
import argparse
import contextlib
import fcntl
import hashlib
import json
import os
import re
import subprocess as sp
import time
from pathlib import Path

from image import Origin

HERE = Path(__file__).resolve().parent
ROOT = Path("/var/lib/fugue-release-manager")
CA = Path("/etc/rancher/k3s/fugue-release-origin-ca.crt")
RUNTIMES = json.loads((HERE / "runtimes.json").read_text())
ORDER = ("release-guardian", "schema", "controller", "api")
KUBE = ["kubectl", "-n", "fugue-release-build"]
TOOL = ROOT / "bin/fugue-declarative-release"


def run(*cmd, output=None, data=None, timeout=1200):
    with contextlib.ExitStack() as stack:
        dest = stack.enter_context(output.open("xb")) if output else sp.PIPE
        p = sp.run(cmd, check=True, stdout=dest, input=data, timeout=timeout)
        if not output:
            return p.stdout.decode().strip()


def atomic(path, text):
    tmp = path.with_suffix(".new")
    with tmp.open("w") as f:
        f.write(text + "\n")
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)
    fd = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def revision(value):
    if not re.fullmatch("[a-f0-9]{40}", value):
        raise ValueError("expected full Git revision")
    return value


def dispatch(rev, base):
    env = dict(SOURCE=run("git", "remote", "get-url", "origin"), REV=rev, BASE=base)
    spec = dict(restartPolicy="Never", automountServiceAccountToken=False,
                securityContext=dict(runAsUser=65532, runAsGroup=65532, fsGroup=65532,
                                     seccompProfile=dict(type="RuntimeDefault")),
                volumes=[dict(name="cache", persistentVolumeClaim=dict(claimName="release-cache"))],
                containers=[dict(name="builder", image=RUNTIMES["api"]["base"],
                                 securityContext=dict(allowPrivilegeEscalation=False, capabilities=dict(drop=["ALL"])),
                                 env=[dict(name=k, value=v) for k, v in env.items()],
                                 command=["/bin/sh", "-ec", (HERE / "build.sh").read_text()],
                                 volumeMounts=[dict(name="cache", mountPath="/cache")],
                                 resources=dict(requests=dict(cpu="800m", memory="1Gi"),
                                                limits=dict(cpu="3200m", memory="6Gi")))])
    job = dict(apiVersion="batch/v1", kind="Job", metadata=dict(generateName="native-" + rev[:12] + "-"),
               spec=dict(template=dict(spec=spec), backoffLimit=0, activeDeadlineSeconds=1800,
                         ttlSecondsAfterFinished=7200))
    return run(*KUBE, "create", "-f", "-", "-o", "jsonpath={.metadata.name}", data=json.dumps(job).encode())


def collect(job, work):
    deadline = time.monotonic() + 1650
    while time.monotonic() < deadline:
        pods = json.loads(run(*KUBE, "get", "pods", "-l", "job-name=" + job, "-o", "json"))["items"]
        if pods and pods[0]["status"]["phase"] != "Pending":
            pod = pods[0]["metadata"]["name"]
            logs = run(*KUBE, "logs", pod, "--limit-bytes=8192")
            if pods[0]["status"]["phase"] in ("Failed", "Succeeded"):
                raise RuntimeError("builder terminated: " + logs[-1600:])
            if logs.endswith("artifacts-ready"):
                break
        time.sleep(5)
    else:
        raise RuntimeError("timed out waiting for " + job)
    atomic(work / "build.log", logs)
    atomic(work / "job-id", job + " " + pods[0]["metadata"]["uid"])
    cmd = [*KUBE, "exec", pod, "--"]
    checksums = run(*cmd, "cat", "/tmp/checksums")
    for line in checksums.splitlines():
        key, filename = line.split()
        if not re.fullmatch(r"plan\.json|fugue-[a-z-]+", filename):
            raise ValueError("unexpected build artifact")
        target = work / filename
        run(*cmd, "cat", "/tmp/out/" + filename, output=target)
        with target.open("rb") as f:
            if hashlib.file_digest(f, "sha256").hexdigest() != key:
                raise ValueError("binary integrity failure")
    atomic(work / "checksums", checksums)
    run(*cmd, "touch", "/tmp/collected")
    run(*KUBE, "wait", "--for=condition=Complete", "--timeout=90s", "job/" + job)
    print(logs, flush=True)


@contextlib.contextmanager
def intake(work):
    with (work / "intake.log").open("ab") as log:
        cmd = ["kubectl", "-n", "fugue-release-origin", "port-forward", "--address=127.0.0.1",
               "deployment/release-origin", ":5001"]
        p = sp.Popen(cmd, stdout=sp.PIPE, stderr=log, text=True)
        try:
            line = p.stdout.readline()
            match = re.fullmatch(r"Forwarding from 127\.0\.0\.1:(\d+) -> 5001\s*", line)
            if not match:
                raise RuntimeError("intake unavailable")
            yield Origin(RUNTIMES["api"]["repository"].split("/")[0], int(match.group(1)), CA)
        finally:
            p.terminate()
            p.wait(timeout=10)


def confirm(name, work, rev):
    receipt = json.loads((work / name / "receipt.json").read_text())
    plan = json.loads((work / "plan.json").read_text())
    release = next(r for r in plan["releases"] if r["component"] == name)
    w = release["workload"]
    command = ["kubectl", "-n", w["namespace"]]
    targets = release.get("artifactTargets") or [w]
    for target in targets:
        resource = target["kind"] + "/" + target["name"]
        run(*command, "rollout", "status", resource, "--timeout=240s")
        live = json.loads(run(*command, "get", resource, "-o", "json"))
        containers = live["spec"]["template"]["spec"]["containers"]
        replicas = live["spec"]["replicas"]
        if (live["metadata"]["annotations"]["fugue.pro/production-config-sha"] != rev or
                not any(c["name"] == target["container"] and c["image"] == receipt["immutableRef"]
                        for c in containers) or live["status"].get("updatedReplicas") != replicas or
                live["status"].get("availableReplicas") != replicas or replicas < 1):
            raise RuntimeError("production identity or availability mismatch: " + resource)
        print("verified", resource, replicas, rev, receipt["topDigest"], flush=True)


def gates(components, rev, work):
    if "api" in components:
        run("python3", "-B", "-m", "scripts.compiler_input_storage", "--mode", "check-api-candidate",
            "--candidate-revision", rev, output=work / "archive-reader.log")
    for name in components:
        run("python3", "-B", "-m", "scripts.artifact_content_storage", "--component", name,
            "--candidate-revision", rev, output=work / (name + "-reader.log"))
    if "schema" in components:
        run("python3", "-B", "-m", "scripts.install_compiler_input_zero_temp",
            "deploy/environments/production/compiler-input-safety/zero-temp.json", output=work / "schema-check.json")
    if "controller" in components:
        run("python3", "-B", "scripts/test_validate_managed_app_crd_transition.py")
    # Handoffs and node pilots have independent receipts. Never implicitly run one.
    sensitive = ["deploy/releases/controller/app-mail-recovery-observation.json",
                 "deploy/releases/observation-worker/database.json", "deploy/releases/backup-execution-worker",
                 "deploy/environments/production/compiler-input-safety", "deploy/helm/fugue/crds"]
    run("git", "diff", "--quiet", rev+"^", rev, "--", *sensitive)


def publish(work, rev, base, *, preview=False):
    path = work / "plan.json"
    plan = json.loads(path.read_text())
    if plan["headSha"] != rev or plan["baseSha"] != base:
        raise ValueError("builder plan does not match Git")
    selected = {r["component"]: r for r in plan["releases"] or []}
    components = [c for c in ORDER if c in selected]
    registry = json.loads(Path("deploy/releases/components.json").read_text())
    owned = {r["id"]: r["intentPath"] for r in registry["components"] if r["id"] in ORDER}
    changed = set(run("git", "diff", "--name-only", "--no-renames", base, rev, "--").splitlines())
    if set(owned) != set(ORDER) or set(components) != {c for c, intent in owned.items() if intent in changed}:
        raise ValueError("plan selection does not match Git intent changes")
    if not components:
        print("no native components", rev)
        return
    if set(selected) != set(components) or plan.get("host"):
        raise ValueError("split native and external component updates before release")
    print(run(TOOL, "preflight", path, rev, work / "preflight"), flush=True)
    gates(components, rev, work)
    for name in components:
        folder = work / name
        folder.mkdir()
        art = selected[name]["artifact"]
        if not all(art[k] == RUNTIMES[name][k] for k in ("dockerfile", "repository")):
            raise ValueError("unapproved native artifact")
        with intake(folder) as origin:
            image = origin.publish(name, RUNTIMES[name], plan, work, CA)
        print("published", image, flush=True)
        run("python3", "-B", "scripts/verify_registry_image.py", "--image", image,
            "--expected-revision", rev, "--timeout-seconds", "240", output=folder / "verification.json")
        run(TOOL, "receipt", path, name, folder / "verification.json", output=folder / "receipt.json")
    for name in components:
        folder = work / name
        execution, report = folder / "execution", folder / "report.json"
        print("preparing", name, flush=True)
        writer = run(TOOL, "emit-delivery", path, name)
        if writer != ("guardian" if name == "api" else "direct"):
            raise ValueError("unexpected writer for " + name)
        run(TOOL, "prepare", path, name, folder / "receipt.json", execution, report, output=folder / "prepare.log")
        if preview:
            continue
        run("git", "fetch", "--quiet", "origin", "main")
        run("git", "merge-base", "--is-ancestor", rev, "origin/main")
        atomic(work / "state", "executing " + name)
        if name == "schema":
            run("python3", "-B", "-m", "scripts.install_compiler_input_zero_temp",
                "deploy/environments/production/compiler-input-safety/zero-temp.json",
                "--apply", output=folder / "schema-guard.json")
        if name == "controller":
            run("bash", "scripts/sync_managed_app_crd.sh", output=folder / "crd.log")
        if name == "api":
            run("python3", "-B", "-m", "scripts.provision_observation_heartbeat_retention",
                "deploy/releases/observation-worker/database.json", "--keys-only", output=folder / "heartbeat.log")
        result = folder / "result.json"
        if writer == "guardian":
            run(TOOL, "guardian-submit", execution, report, output=result)
        else:
            try:
                run(TOOL, "execute", execution, output=result)
            except sp.CalledProcessError:
                run(TOOL, "reconcile", execution, result, output=folder / "reconciled.json")
        confirm(name, work, rev)
        atomic(folder / "verified", rev)


def poll():
    os.umask(0o077)
    os.environ.update(FUGUE_COMPONENT_LEASE_OWNER="native", FUGUE_ORIGIN_CA=str(CA),
                      KUBECONFIG="/etc/rancher/k3s/k3s.yaml", PYTHONDONTWRITEBYTECODE="1",
                      GIT_TERMINAL_PROMPT="0")
    os.chdir(ROOT / "repo")
    parser = argparse.ArgumentParser()
    parser.add_argument("--preview")
    args = parser.parse_args()
    lock = (ROOT / "poll.lock").open("a")
    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    pointer = ROOT / "cursor"
    base = revision(pointer.read_text().strip())
    if args.preview:
        rev = revision(args.preview)
        run("git", "fetch", "--quiet", "origin", rev)
        work = ROOT / "previews" / rev
    else:
        run("git", "fetch", "--quiet", "origin", "main")
        run("git", "merge-base", "--is-ancestor", base, "origin/main")
        revisions = run("git", "rev-list", "--first-parent", "--reverse", base + "..origin/main").splitlines()
        if not revisions:
            return
        rev = revision(revisions[0])
        work = ROOT / "records" / rev
        if work.exists():
            if (work / "state").read_text().strip() == "verified":
                atomic(pointer, rev)
                return
            raise RuntimeError("inspect durable attempt before resuming " + rev)
    if run("git", "rev-parse", rev + "^") != base:
        raise ValueError("non-contiguous first-parent history")
    run("git", "checkout", "-q", "--detach", rev)
    work.mkdir(parents=True)
    atomic(work / "state", "building")
    job = dispatch(rev, base)
    print("building", rev, job, flush=True)
    collect(job, work)
    atomic(work / "state", "validating")
    publish(work, rev, base, preview=bool(args.preview))
    for binary in work.glob("fugue-*"):
        if binary.is_file():
            binary.unlink()
    if args.preview:
        atomic(work / "state", "preview")
    else:
        atomic(work / "state", "verified")
        atomic(pointer, rev)


if __name__ == "__main__":
    poll()
