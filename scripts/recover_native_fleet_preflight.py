"""Recover a test-only Fleet preflight rejected before dispatch.

Run the reviewed immediate successor's copy on the management node under
the existing writer lock. This command has no task writer. It can supersede
only an identical inspection on an already withdrawn, verified sender.
"""
import argparse
import contextlib
import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time

from deploy.native import manager, upgrade
from scripts import edge_host_checkpoint as checkpoint, edge_host_enrollment as host
from scripts import edge_host_traffic as traffic
from scripts.edge_fleet_host import transition
from scripts.edge_gateway_pair import canonical

ROOT = manager.ROOT
require = upgrade.must
run = manager.run
OUTCOME = "superseded preflight"
HOSTS = str(host.HOSTS)
MANAGER = "deploy/native/manager.py"
REPAIR = "scripts/recover_native_fleet_preflight.py"


def checked_history(installed, blocked, successor):
    base = manager.revision(run("git", "rev-parse", blocked + "^"))
    run("git", "merge-base", "--is-ancestor", installed, base)
    require(run("git", "rev-list", "--parents", "-1", successor).split() == [successor, blocked] and
            run("git", "rev-list", "--parents", "-1", blocked).split() == [blocked, base],
            "repair must be the sole direct successor")
    require(run("git", "diff", "--name-only", "--no-renames", base, blocked) == HOSTS,
            "not a standalone observation")
    changed = set(run("git", "diff", "--name-only", "--no-renames", blocked, successor).splitlines())
    require({HOSTS, MANAGER, REPAIR} <= changed and changed <= {
        HOSTS, MANAGER, REPAIR, "scripts/test_native_release.py", "scripts/test_recover_native_fleet_preflight.py",
        "docs/runbooks/native-edge-maintenance.md"}, "repair changes unrelated inputs")
    original = manager.fleet_inputs(installed)
    require(original == manager.fleet_inputs(blocked) and
            run("git", "diff", "--name-only", installed, blocked, "--", *manager.FLEET_PACKAGES),
            "need test-only publisher drift")
    patched = manager.fleet_inputs(successor)
    previous = original.pop(MANAGER)
    updated = patched.pop(MANAGER)
    require(updated != previous and updated.startswith(b"100644 blob ") and patched == original,
            "publisher inputs changed beyond the reviewed manager")
    first, pending, fresh = [json.loads(run("git", "show", ref + ":" + HOSTS))
                             for ref in (base, blocked, successor)]
    intent = transition(first)
    require(intent and intent["action"] == "verify-host" and intent["role"] == "edge"
            and transition(pending) == transition(fresh) == intent and
            pending == dict(first, generation=first["generation"] + 1) and
            fresh == dict(pending, generation=pending["generation"] + 1),
            "only a repeated inspection of the same sender is recoverable")
    return base, intent


def preflight_record(work, base, blocked, *, archived=False):
    expected = {"state", "checksums", "build.log", "job-id", "plan.json", *upgrade.TOOLS}
    if archived:
        expected.add("superseded.json")
    require(work.resolve() == work and {f.name for f in work.iterdir()} == expected
            and all(f.is_file() and not f.is_symlink() and f.stat().st_nlink == 1 for f in work.iterdir())
            and (work / "state").read_text().strip() == (OUTCOME if archived else "validating"),
            "an execution may have started, inspect the original evidence")
    lines = (work / "checksums").read_text().splitlines()
    require(sorted(lines) == sorted(upgrade.sha(work / name) + "  " + name for name in (*upgrade.TOOLS, "plan.json")),
            "candidate or plan no longer matches the build")
    plan = host.read(work / "plan.json")
    require(manager.plan_scope(plan, blocked, base) == dict(native=[], external=[], splitRequired=False,
            hostPublication=False, fleet=dict(action="host", path=HOSTS)), "mixed or unbound plan")
    return dict(job=(work / "job-id").read_text().strip(), checksums=upgrade.sha(work / "checksums"),
                planSHA256=upgrade.sha(work / "plan.json"))


def schedule_before(base):
    schedule = host.read(ROOT / "fleet-schedule.json")
    require(schedule["policy"] == host.last_edit(base, checkpoint.POLICY), "policy moved")
    if schedule["status"] == "running":
        invocation = schedule["invocation"]
        require(re.fullmatch("[a-f0-9]{32}", invocation) and
                not os.path.lexists(ROOT / "rounds" / invocation), "a scheduled attempt may have started")
    else:
        require(schedule["status"] == "ready", "unresolved schedule")
    return schedule


def withdrawn_predecessor(base, intent):
    repo = run("git", "remote", "get-url", "origin").removeprefix("https://github.com/").removesuffix(".git")
    namespace = host.read(checkpoint.POLICY)["namespace"]
    prior = host.last_edit(base, host.HOSTS)
    envelope = checkpoint.retained(namespace, intent, repo)
    require(envelope is not None, "missing prior checkpoint")
    record = checkpoint.verify(envelope, repo, intent["machine"], checkpoint.issuer())
    last = record["receipts"][prior]
    receipt = last["receipt"]
    require(record["head"] == prior and receipt["head"] == prior and last["run"] == host.publication(repo, prior)
            and receipt == host.download_receipt(repo, prior, last["run"]) and receipt["fence"] == intent["fence"]
            and receipt["selected"]["live"]["current"]["manifest"] == intent["manifest"],
            "different signed observation")
    checkpoint.verified_withdrawal(receipt)
    pair = host.read(host.PAIRING)["pair"]
    row = dict(node=pair["sender"], group=pair["group"], machine=intent["machine"])
    origin = host.read(host.CONFIG.parent.parent / "node-resource-policy/targets.json")["origin"]
    api = host.ArtifactAPI(origin, host.credential("host-api").decode().strip())
    updater = host.registered_updater(api, row, "observe")
    tasks = api("GET", f"/v1/node-update-tasks?node_updater_id={updater['id']}&limit=1&details=false")["tasks"]
    require(len(tasks) == 1 and tasks[0]["status"] == "completed" and
            tasks[0]["id"] == receipt["receipts"][-1]["task"], "intervening updater task")
    status = traffic.maintenance_status(api, row, intent["listen"])
    require(status["hold"] == "maintenance" and status["invocation"] == receipt["selected"]["live"]["invocation"],
            "withdrawn listener changed")
    traffic.endpoint(api, row, intent["listen"], drained=True)
    return dict(head=prior, checkpoint=host.digest(canonical(envelope)), task=tasks[0]["id"])


def check_owner(installed, successor):
    # A Python coordinator-only repair never re-labels or replaces the two
    # cluster-built tools. Keep their original provenance and the existing keys.
    home = upgrade.HOME
    upgrade.release_tree(home, installed, installed=True)
    upgrade.release_tree(manager.HERE, successor, installed=False)
    require(Path(__file__).read_bytes() == subprocess.check_output(["git", "show", successor + ":" + REPAIR]),
            "repair does not match the requested release")
    old = host.read(ROOT / "publisher-upgrades" / installed / "installed.json")
    directory = ROOT / "bin"
    require(directory.resolve() == directory and {p.name for p in directory.iterdir()} == set(upgrade.TOOLS)
            and all(p.is_file() and not p.is_symlink() and p.stat().st_uid == 0 for p in directory.iterdir()),
            "unexpected installed tool directory")
    tools = {name: upgrade.sha(directory / name) for name in upgrade.TOOLS}
    require(old["revision"] == installed and old["tools"] == tools, "installed tool differs")
    for unit in upgrade.UNITS:
        require((Path("/etc/systemd/system") / unit).read_bytes() == (home / unit).read_bytes()
                and not run("systemctl", "show", unit, "--value", "-p", "DropInPaths"),
                "unexpected systemd override")
    return dict(toolRevision=old.get("toolRevision", installed), tools=tools)


def check_position(base, blocked, successor):
    require((ROOT / "cursor").read_text().strip() == base and run("git", "rev-parse", "HEAD") == blocked
            and run("git", "ls-remote", "origin", "refs/heads/main").split() == [successor, "refs/heads/main"]
            and not os.path.lexists(ROOT / "records" / successor), "cursor, checkout or main changed")
    run("git", "diff", "--quiet", "HEAD", "--")
    require(not run("git", "ls-files", "--others", "--", "scripts", "deploy/native"),
            "untracked publisher inputs")


def install(work, evidence):
    home = upgrade.HOME
    rev = evidence["revision"]
    staged = home.with_name(home.name + "-" + rev)
    backup = home.with_name(home.name + "-previous-" + rev)
    archive = ROOT / "publisher-upgrades" / rev
    schedule = ROOT / "fleet-schedule.json"
    before = evidence["schedule"]
    with contextlib.ExitStack() as rollback:
        archive.mkdir(mode=0o700)
        rollback.callback(archive.rmdir)
        new = shutil.copytree(manager.HERE, staged)
        rollback.callback(shutil.rmtree, staged)
        manager.atomic(new / "installed-commit", rev)
        upgrade.release_tree(new, rev, installed=True)
        upgrade.exchange(home, staged, backup, rollback)
        upgrade.release_tree(home, rev, installed=True)
        scope = json.loads(run(sys.executable, "-B", home / "manager.py", "--scope", work / "plan.json"))
        require(manager.verification_names(scope) == ["fleet"] and scope["fleet"]["action"] == "host"
                and not scope["splitRequired"], "installed planner disagrees")
        check_position(evidence["base"], evidence["blocked"], rev)
        require(schedule_before(evidence["base"]) == before, "schedule changed")
        require(preflight_record(work, evidence["base"], evidence["blocked"]) == evidence["build"],
                "interrupted build changed during repair")
        receipt = dict(evidence, backup=str(backup), outcome=OUTCOME)
        rollback.callback((archive / "installed.json").unlink, missing_ok=True)
        manager.atomic(archive / "installed.json", json.dumps(receipt, sort_keys=True))
        if before["status"] == "running":
            rollback.callback(manager.atomic, schedule, json.dumps(before))
            manager.atomic(schedule, json.dumps(dict(status="ready", after=int(time.time()) + 300,
                                                       policy=before["policy"])))
        rollback.callback((work / "superseded.json").unlink, missing_ok=True)
        manager.atomic(work / "superseded.json", json.dumps(receipt, sort_keys=True))
        rollback.callback(manager.atomic, work / "state", "validating")
        manager.atomic(work / "state", OUTCOME)
        require(host.read(work / "superseded.json") == host.read(archive / "installed.json") == receipt,
                "repair evidence differs")
        # Only the normal poll may build, sign and execute the successor.
        # Never unwind an installation after a durable cursor advance.
        try:
            manager.commit_cursor(ROOT / "cursor", evidence["blocked"], scope)
        finally:
            if (ROOT / "cursor").read_text().strip() == evidence["blocked"]:
                rollback.pop_all()


def recover(installed, blocked, successor, apply):
    require(os.getuid() == 0 and Path.cwd() == ROOT / "repo" and ROOT.resolve() == ROOT,
            "management checkout required")
    if apply:
        for unit in upgrade.UNITS:
            require(run("systemctl", "show", unit, "--value", "-p", "ActiveState") in ("inactive", "failed"),
                    "stop the timer and wait for the service to exit")
    base, intent = checked_history(installed, blocked, successor)
    check_position(base, blocked, successor)
    work = ROOT / "records" / blocked
    evidence = dict(revision=successor, installed=installed, base=base, blocked=blocked,
                    build=preflight_record(work, base, blocked), schedule=schedule_before(base),
                    **check_owner(installed, successor), predecessor=withdrawn_predecessor(base, intent))
    print(json.dumps(evidence, sort_keys=True), flush=True)
    if apply:
        install(work, evidence)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("installed", "blocked", "successor"):
        parser.add_argument(name, type=manager.revision)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    os.umask(0o077)
    os.environ["KUBECONFIG"] = "/etc/rancher/k3s/k3s.yaml"
    with (ROOT / "poll.lock").open("r") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        recover(args.installed, args.blocked, args.successor, args.apply)
