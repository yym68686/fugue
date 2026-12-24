"""One serialized native Fleet pass. Every writer reads a sealed local plan.

The existing reconciler owns scheduling, per-node CAS, bounded drains and
compensation. This file owns execution identity, isolation and durable evidence.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess as sp
import tarfile
import time

if __package__:
    from .isolation import isolated
    from .attempt import ROOT
else:
    from isolation import isolated
    from attempt import ROOT


def save(path, data):
    with path.open("xb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    directory = os.open(path.parent, os.O_DIRECTORY)
    try:
        os.fsync(directory)
    finally:
        os.close(directory)


def seal(work):
    # A byte-for-byte prewrite archive independent of the mutable reconciler files.
    target = work.parent / (work.name + "-plan.tar")
    with target.open("xb") as f:
        with tarfile.open(fileobj=f, mode="w") as archive:
            for path in sorted(work.rglob("*")):
                if path.is_symlink():
                    raise ValueError("linked Fleet input")
                if not path.is_file():
                    continue
                with path.open("rb") as source:
                    entry = archive.gettarinfo(fileobj=source, arcname=str(path.relative_to(work)))
                    if not entry.isfile():
                        raise ValueError("nonregular Fleet input")
                    archive.addfile(entry, source)
        f.flush()
        os.fsync(f.fileno())
    with target.open("rb") as f:
        checksum = hashlib.file_digest(f, "sha256").hexdigest()
    save(target.with_suffix(".sha256"), (checksum + "\n").encode())
    verify_seal(work)


def verify_seal(work):
    target = work.parent / (work.name + "-plan.tar")
    with target.open("rb") as f:
        if hashlib.file_digest(f, "sha256").hexdigest() != target.with_suffix(".sha256").read_text().strip():
            raise ValueError("Fleet plan archive changed")
    with tarfile.open(target, "r:") as archive:
        for entry in archive:
            relative = Path(entry.name)
            if not entry.isfile() or relative.is_absolute() or ".." in relative.parts:
                raise ValueError("invalid Fleet archive")
            path = work / relative
            if path.is_symlink() or archive.extractfile(entry).read() != path.read_bytes():
                raise ValueError("Fleet declaration changed before dispatch")


def context(work, revision, base, event):
    run = os.environ["INVOCATION_ID"]
    if (not re.fullmatch("[a-f0-9]{32}", run) or os.environ.get("GITHUB_ACTIONS")
            or os.environ.get("FUGUE_COMPONENT_LEASE_OWNER") != "native"):
        raise ValueError("native publisher invocation required")
    remote = sp.check_output(["git", "remote", "get-url", "origin"], text=True).strip().removesuffix(".git")
    if not re.fullmatch(r"https://github\.com/[\w.-]+/[\w.-]+", remote):
        raise ValueError("unexpected Git repository")
    save(work / "attempt.json", json.dumps(dict(revision=revision, base=base,
                                              event=event, invocation=run), sort_keys=True).encode())
    return dict(os.environ, FUGUE_FLEET_WORK=str(work), FUGUE_FLEET_COMMIT=revision,
                FUGUE_FLEET_REF="refs/heads/main", FUGUE_FLEET_RUN="native-" + run,
                FUGUE_FLEET_ATTEMPT="1", FUGUE_FLEET_EVENT=event, FLEET_STARTED=str(int(time.time())),
                FUGUE_FLEET_SUMMARY=str(work / "summary.md"), FLEET_BASE_SHA=base,
                FUGUE_FLEET_REPOSITORY=remote.removeprefix("https://github.com/"),
                FUGUE_FLEET_TOOLS=str(ROOT / "bin"))


def external_probe(stage, image):
    # Only tracked probe code and the authorized public selector cross this
    # boundary. No cluster credentials, cache, host volumes or writer.
    selector = json.loads((stage / "selector.json").read_bytes())
    data = sp.check_output(["git", "archive", "--format=tar", "HEAD", "--", "scripts/*.py",
                            "internal/api/internal/nodeinstaller/edge_host_exit.py",
                            "internal/releasequery/edge_v1.json", "deploy/releases/edge-groups.json"])
    with isolated("public", image, stage, selector) as cmd:
        sp.run([*cmd, "tar", "xf", "-"], input=data, check=True, timeout=30)
        script = ("import json,sys;from scripts.replace_front_executor import external,validate;"
                  "print(json.dumps(external(validate(json.load(sys.stdin)))))")
        proof = sp.check_output([*cmd, "python3", "-B", "-c", script],
                                input=json.dumps(selector).encode(), timeout=285)
    save(stage / "external.json", json.dumps(json.loads(proof), sort_keys=True).encode())


def command(env, module, *args, log):
    with log.open("xb") as output:
        sp.run(["python3", "-B", "-m", "scripts." + module, *args], env=env, check=True,
               stdout=output, stderr=sp.STDOUT, timeout=1800)


def step(env, stage, phase):
    folder = Path(env["FUGUE_FLEET_WORK"])
    flags = folder / (phase + ".outputs")
    tools = Path(env["FUGUE_FLEET_TOOLS"])
    command(dict(env, FUGUE_FLEET_OUTPUT=str(flags)), "reconcile_edge_fleet", phase, stage,
            tools / "fugue-declarative-release", tools / "fugue-edge-fleet-probe", log=folder / (phase + ".log"))
    if (stage / "superseded.json").exists():
        raise ValueError("superseded Fleet inputs")
    values = set(flags.read_text().splitlines()) if flags.exists() else set()
    if not values <= {"selector=true", "dispatch=true", "advance=true", "extra=true"}:
        raise ValueError("unknown Fleet dispatch outcome")
    return {field.split("=")[0] for field in values}


def settle(env, stage, image, flags, execute):
    # Finish also runs if the local selector or independent proof fails. Only
    # the existing reconciler can interpret current state and compensate.
    if not flags.intersection({"selector", "dispatch"}):
        return set()
    if "selector" not in flags:
        return step(env, stage, execute)
    external = "failure"
    try:
        if "dispatch" in flags:
            step(env, stage, execute)
        external_probe(stage, image)
        external = "success"
    finally:
        step(dict(env, EXTERNAL_RESULT=external), stage, "finish")
    return set()


def guard_command(env, stage, plan, execute, image):
    flags = step(env, stage, plan)
    if (stage / "dispatch.json").exists() and not flags.intersection({"dispatch", "selector"}):
        raise ValueError("missing Fleet dispatch decision")
    seal(stage)
    if (stage / "host-inventory.json").exists() and env.get("FUGUE_HOST_DECLARATION"):
        if flags:
            raise ValueError("host actions must be serialized with Fleet")
        return set()
    return settle(env, stage, image, flags, execute)


def enroll(env, folder, stage):
    if not (stage / "host-inventory.json").is_file():
        raise ValueError("missing current host inventory")
    verify_seal(stage)
    registration = folder / "registration.json"
    command(env, "edge_host_enrollment", stage / "host-inventory.json", registration,
            log=folder / "enroll.log")
    receipt = json.loads(registration.read_bytes())
    if (folder / "checkpoint.json").is_file():
        command(env, "edge_host_checkpoint", folder, log=folder / "retain.log")
    if receipt.get("action") in ("isolate", "reattach"):
        command(env, "edge_host_bindings", registration, folder / "transfer.json",
                log=folder / "bindings.log")


def run(folder, rev, base, selected, image, *, event="push"):
    folder.mkdir(mode=0o700, parents=True)
    env = context(folder, rev, base, event)
    stage = folder / "parent"
    if selected["action"] == "handoff":
        path = Path(selected["path"])
        stage.mkdir()
        save(stage / "handoff.json", path.read_bytes())
        command(env, "http3_worker_access", "--before-handoff", path, log=folder / "listener.log")
        seal(stage)
        command(env, "run_node_worker_handoff", "run", path, "--evidence", folder / "handoff-result.json",
                "--participation-policy", "deploy/environments/production/node-participation/policy.json",
                log=folder / "handoff.log")
    else:
        if selected["action"] == "host":
            env["FUGUE_HOST_DECLARATION"] = selected["path"]
        flags = guard_command(env, stage, "plan", "execute", image)
        if selected["action"] == "host":
            from scripts.edge_host_enrollment import selected as host_selection
            if host_selection([selected["path"]]) is not None:
                enroll(env, folder, stage)
        elif "advance" in flags:
            flags = guard_command(env, stage / "continuation", "continue-plan", "continue-execute", image)
        if "extra" in flags:
            guard_command(env, folder / "extra", "extra-plan", "extra-execute", image)
    result = dict(commit=rev, invocation=env["FUGUE_FLEET_RUN"], event=event, declaration=selected)
    if (folder / "registration.json").exists():
        result["registration"] = "sha256:" + hashlib.sha256((folder / "registration.json").read_bytes()).hexdigest()
    save(folder / "result.json", json.dumps(result, sort_keys=True).encode())
    return result
