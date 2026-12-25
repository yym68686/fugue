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

if __package__:
    from . import fleet, publication
    from .image import Origin
    from .selection import ORDER, fleet_change, scope as plan_scope, verification_names
else:
    import fleet
    import publication
    from image import Origin
    from selection import ORDER, fleet_change, scope as plan_scope, verification_names

HERE = Path(__file__).resolve().parent
ROOT = Path("/var/lib/fugue-release-manager")
CA = Path("/etc/rancher/k3s/fugue-release-origin-ca.crt")
RUNTIMES = json.loads((HERE / "runtimes.json").read_text())
KUBE = ["kubectl", "-n", "fugue-release-build"]
TOOL = ROOT / "bin/fugue-declarative-release"
FLEET_PACKAGES = ("cmd/fugue-declarative-release", "cmd/fugue-edge-fleet-probe", "internal/declarativerelease")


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


def dispatch(rev, base, *, bootstrap=False):
    env = dict(SOURCE=run("git", "remote", "get-url", "origin"), REV=rev, BASE=base)
    if bootstrap:
        env["FUGUE_BUILD_PUBLISHER"] = "1"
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
        if not re.fullmatch(r"plan\.json|fugue-[a-z-]+|qualification\.tar", filename):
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


def confirm_fixed(release, receipt, result, slot, controller, pods, rev):
    """Verify both serving containers and the completed identity init container.

    An idle worker must be prepared on exactly one node. It cannot be
    reported as having taken traffic merely because the DaemonSet is healthy.
    """
    target = release["workerTarget"]
    workload = release["workload"]
    meta, status = controller["metadata"], controller["status"]
    if (result["status"] != "verified" or slot["result"] != "verified"
            or controller["kind"] != "DaemonSet" or meta["name"] != workload["name"]
            or meta["namespace"] != workload["namespace"] or status["observedGeneration"] != meta["generation"]
            or status.get("numberMisscheduled", 0) != 0
            or not all(status.get(n) == 1 for n in ("desiredNumberScheduled", "updatedNumberScheduled",
                                                   "numberReady", "numberAvailable"))):
        raise RuntimeError("idle Worker controller not verified")
    members = [p for p in pods if any(ref.get("controller") and ref["uid"] == meta["uid"]
                                      for ref in p["metadata"].get("ownerReferences", []))]
    if len(members) != 1:
        raise RuntimeError("ambiguous Worker ownership")
    pod, = members
    if (pod["metadata"]["uid"] != slot["new_uid"] or pod["metadata"].get("deletionTimestamp")
            or pod["spec"]["nodeName"] != target["node"] or pod["status"]["phase"] != "Running"
            or not any(c["type"] == "Ready" and c["status"] == "True" for c in pod["status"]["conditions"])):
        raise RuntimeError("idle Worker identity or readiness changed")
    if pod["metadata"]["annotations"]["fugue.pro/production-config-sha"] != rev:
        raise RuntimeError("idle Worker source changed")
    for item in release["artifactTargets"]:
        init = item["containerType"] == "init-container"
        field = "initContainers" if init else "containers"
        states = "initContainerStatuses" if init else "containerStatuses"
        for spec in (controller["spec"]["template"]["spec"], pod["spec"]):
            images = [c["image"] for c in spec[field] if c["name"] == item["container"]]
            if images != [receipt["immutableRef"]]:
                raise RuntimeError("idle Worker image changed")
        proc, = [c for c in pod["status"][states] if c["name"] == item["container"]]
        running = "running" in proc["state"] and proc["ready"]
        if init:
            running = proc["state"].get("terminated", {}).get("exitCode") == 0
        if not running or proc["imageID"].split("@")[-1] != receipt["topDigest"]:
            raise RuntimeError("idle Worker runtime mismatch")
    return dict(node=target["node"], nodeUID=target["nodeUID"], controller=meta["uid"],
                pod=slot["new_uid"], slot=target["slot"], digest=receipt["topDigest"], stage="installed")


def confirm(name, work, rev):
    receipt = json.loads((work / name / "receipt.json").read_text())
    plan = json.loads((work / "plan.json").read_text())
    release = next(r for r in plan["releases"] if r["component"] == name)
    w = release["workload"]
    command = ["kubectl", "-n", w["namespace"]]
    if (release.get("workerTarget") or {}).get("idleSlotDigest"):
        folder = work / name
        ds = json.loads(run(*command, "get", "daemonset", w["name"], "-o", "json"))
        target = release["workerTarget"]
        if run("kubectl", "get", "node", target["node"], "-o", "jsonpath={.metadata.uid}") != target["nodeUID"]:
            raise RuntimeError("physical Worker node changed")
        pods = json.loads(run(*command, "get", "pods", "--field-selector", "spec.nodeName=" + target["node"],
                              "-o", "json"))["items"]
        result = json.loads((folder / "result.json").read_text())
        slot = json.loads((folder / "slot.json").read_text())
        observed = confirm_fixed(release, receipt, result, slot, ds, pods, rev)
        atomic(folder / "installed.json", json.dumps(observed, sort_keys=True))
        return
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


def require_parent(rev, base):
    if run("git", "rev-parse", rev + "^") != base:
        raise ValueError("non-contiguous first-parent history")


def publish_host(work, plan, *, preview):
    result = publication.publish(work, plan, RUNTIMES["api"]["base"], intake, preview=preview)
    if not preview:
        folder = work / "edge-host"
        atomic(folder / "receipt.json", json.dumps(result, sort_keys=True))
        atomic(folder / "verified", plan["headSha"])


def fleet_inputs(commit):
    """All installed files and direct tool sources, except ordinary Go tests.

    Compare tree entries (including type and mode). An exclusion by filename
    alone would also hide symlinks, subpackages and files shipped with Python.
    """
    tree = sp.check_output(["git", "ls-tree", "-rz", revision(commit), "--", "deploy/native", *FLEET_PACKAGES])
    inputs = {}
    for entry in tree.split(b"\0"):
        if not entry:
            continue
        metadata, raw = entry.split(b"\t", 1)
        path = os.fsdecode(raw)
        parent, _, name = path.rpartition("/")
        if parent in FLEET_PACKAGES and metadata.startswith(b"100644 blob ") and name.endswith("_test.go"):
            continue
        inputs[path] = metadata
    return inputs


def require_fleet_checkout(head):
    installed = revision((HERE / "installed-commit").read_text().strip())
    if run("git", "rev-parse", "HEAD") != head:
        raise RuntimeError("Fleet checkout no longer matches the requested revision")
    run("git", "diff", "--quiet", "HEAD", "--")
    old, new = fleet_inputs(installed), fleet_inputs(head)
    if old != new:
        changed = sorted(k for k in old.keys() | new.keys() if old.get(k) != new.get(k))
        evidence = dict(reason="fleet_publisher_changed", installed=installed, head=head,
                        observedAt=int(time.time()), changed=changed[:20], count=len(changed),
                        next="review and install the matching publisher before dispatch")
        raise RuntimeError(json.dumps(evidence, sort_keys=True))


def run_fleet(work, rev, base, selected, *, preview=False, schedule=None):
    if preview:
        return "preview"
    # Runs exclusively under the poll lock, with a durable attempt before
    # any writer. An interrupted step is never retried by cursor recovery.
    require_fleet_checkout(rev)
    if schedule is None:
        event = "push"
        atomic(work / "state", "executing fleet")
        folder = work / "fleet"
    else:
        event = "schedule"
        schedule.update(status="running", invocation=os.environ["INVOCATION_ID"])
        atomic(ROOT / "fleet-schedule.json", json.dumps(schedule))
        folder = work
    result = fleet.run(folder, rev, base, selected, RUNTIMES["api"]["base"], event=event)
    if (result["commit"] != rev or result["event"] != event or result["declaration"] != selected
            or result["invocation"] != "native-" + os.environ["INVOCATION_ID"]
            or json.loads((folder / "result.json").read_bytes()) != result):
        raise RuntimeError("different Fleet receipt")
    atomic(folder / "verified", rev)
    return "verified"


def scheduled_round(head):
    # Preserve the existing five-minute cadence without a second writer.
    # Only a successful policy push activates this engine. A failed round
    # must be reconciled from the recorded outcome before any automatic retry.
    schedule = ROOT / "fleet-schedule.json"
    if not schedule.is_file():
        return
    state = json.loads(schedule.read_bytes())
    if state["status"] != "ready" or state["after"] > time.time():
        return
    run("git", "checkout", "-q", "--detach", head)
    invocation = os.environ["INVOCATION_ID"]
    if not re.fullmatch("[a-f0-9]{32}", invocation):
        raise ValueError("missing scheduled execution identity")
    folder = ROOT / "rounds" / invocation
    run_fleet(folder, head, revision(run("git", "rev-parse", head + "^")),
              {"action": "schedule"}, schedule=state)
    state.update(status="ready", after=int(time.time()) + 300)
    atomic(schedule, json.dumps(state))


def commit_cursor(pointer, rev, selected):
    if selected.get("fleet", {}).get("path") == "deploy/environments/production/edge-fleet/policy.json":
        atomic(ROOT / "fleet-schedule.json", json.dumps(dict(status="ready", after=int(time.time()) + 300, policy=rev)))
    atomic(pointer, rev)


def publish(work, rev, base, *, preview=False):
    path = work / "plan.json"
    plan = json.loads(path.read_text())
    scope = plan_scope(plan, rev, base)
    print("release scope", rev, json.dumps(scope, sort_keys=True), flush=True)
    if scope["splitRequired"]:
        raise ValueError("split native and external component updates before release")
    components = scope["native"]
    if not verification_names(scope):
        return "skipped"
    if scope.get("fleet"):
        return run_fleet(work, rev, base, scope["fleet"], preview=preview)
    selected = {r["component"]: r for r in plan["releases"] or []}
    if components:
        print(run(TOOL, "preflight", path, rev, work / "preflight"), flush=True)
        gates(components, rev, work)
    fixed = scope.get("fixedWorker")
    if scope["hostPublication"]:
        publish_host(work, plan, preview=preview)
    for name in components:
        folder = work / name
        folder.mkdir()
        art = selected[name]["artifact"]
        recipe = "fixed-worker" if name == fixed else name
        if not all(art[k] == RUNTIMES[recipe][k] for k in ("dockerfile", "repository")):
            raise ValueError("unapproved native artifact")
        with intake(folder) as origin:
            image = origin.publish(recipe, RUNTIMES[recipe], plan, work, CA)
        print("published", image, flush=True)
        run("python3", "-B", "scripts/verify_registry_image.py", "--image", image,
            "--expected-revision", rev, "--timeout-seconds", "240", output=folder / "verification.json")
        run(TOOL, "receipt", path, name, folder / "verification.json", output=folder / "receipt.json")
    for name in components:
        folder = work / name
        execution, report = folder / "execution", folder / "report.json"
        print("preparing", name, flush=True)
        writer = run(TOOL, "emit-delivery", path, name)
        expected = {"api": "guardian"}
        if fixed:
            expected[fixed] = "fixed-worker"
        if writer != expected.get(name, "direct"):
            raise ValueError("unexpected writer for " + name)
        run(TOOL, "prepare", path, name, folder / "receipt.json", execution, report, output=folder / "prepare.log")
        if writer == "fixed-worker":
            guard = Path(selected[name]["intentPath"]).with_name("idle-slot.json")
            run("python3", "-B", "-m", "scripts.replace_idle_worker_slot", "--preflight",
                data=guard.read_bytes(), output=folder / "slot-preflight.log")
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
        elif writer == "fixed-worker":
            run(TOOL, "verify-worker-inputs", path, name, run("git", "rev-parse", "FETCH_HEAD"))
            run("python3", "-B", "-m", "scripts.replace_idle_worker_slot", guard, execution, TOOL,
                result, folder / "slot.json", output=folder / "slot.log")
        else:
            try:
                run(TOOL, "execute", execution, output=result)
            except sp.CalledProcessError:
                run(TOOL, "reconcile", execution, result, output=folder / "reconciled.json")
        confirm(name, work, rev)
        atomic(folder / "verified", rev)
    return "preview" if preview else "verified"


def resume_cursor(work, rev, base, pointer):
    # The terminal record and cursor are separate durable writes. An older
    # publisher used "verified" even for commits outside its scope.
    state = (work / "state").read_text().strip()
    if state not in ("verified", "skipped"):
        raise RuntimeError("inspect durable attempt before resuming " + rev)
    scope = plan_scope(json.loads((work / "plan.json").read_text()), rev, base)
    if scope["splitRequired"]:
        raise RuntimeError("inspect mixed release before resuming " + rev)
    for name in verification_names(scope):
        marker = work / name / "verified"
        if state != "verified" or not marker.is_file() or marker.read_text().strip() != rev:
            raise RuntimeError("missing native verification for " + name)
    commit_cursor(pointer, rev, scope)


def poll():
    parser = argparse.ArgumentParser()
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--preview")
    modes.add_argument("--scope", type=Path, help="read a release plan and Git history without building or writing")
    args = parser.parse_args()
    if args.scope:
        plan = json.loads(args.scope.read_text())
        head, base = revision(plan["headSha"]), revision(plan["baseSha"])
        require_parent(head, base)
        print(json.dumps(plan_scope(plan, head, base), sort_keys=True))
        return
    os.umask(0o077)
    os.environ.update(FUGUE_COMPONENT_LEASE_OWNER="native", FUGUE_ORIGIN_CA=str(CA),
                      KUBECONFIG="/etc/rancher/k3s/k3s.yaml", PYTHONDONTWRITEBYTECODE="1",
                      GIT_TERMINAL_PROMPT="0")
    os.chdir(ROOT / "repo")
    import sys
    sys.path.append(str(ROOT / "repo"))
    with (ROOT / "poll.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        process_next(args.preview)


def process_next(preview):
    pointer = ROOT / "cursor"
    base = revision(pointer.read_text().strip())
    if preview:
        rev = revision(preview)
        run("git", "fetch", "--quiet", "origin", rev)
        work = ROOT / "previews" / rev
    else:
        run("git", "fetch", "--quiet", "origin", "main")
        run("git", "merge-base", "--is-ancestor", base, "origin/main")
        revisions = run("git", "rev-list", "--first-parent", "--reverse", base + "..origin/main").splitlines()
        if not revisions:
            return scheduled_round(base)
        rev = revision(revisions[0])
        work = ROOT / "records" / rev
    require_parent(rev, base)
    if not preview and work.exists():
        return resume_cursor(work, rev, base, pointer)
    run("git", "checkout", "-q", "--detach", rev)
    # A known publisher mismatch must not consume an attempt or launch
    # a cluster build. Recheck just before dispatch after the build.
    if not preview:
        changed = run("git", "diff", "--name-only", "--no-renames", base, rev, "--").splitlines()
        if fleet_change(changed):
            require_fleet_checkout(rev)
    work.mkdir(parents=True)
    atomic(work / "state", "building")
    job = dispatch(rev, base)
    print("building", rev, job, flush=True)
    collect(job, work)
    atomic(work / "state", "validating")
    state = publish(work, rev, base, preview=bool(preview))
    for binary in work.glob("fugue-*"):
        if binary.is_file():
            binary.unlink()
    atomic(work / "state", state)
    if not preview:
        resume_cursor(work, rev, base, pointer)


if __name__ == "__main__":
    poll()
