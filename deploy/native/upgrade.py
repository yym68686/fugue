"""One reviewed, management-only upgrade of the installed native publisher.

Run from the clean management checkout at the requested first-parent head.
No user workload, host, release cursor or running connection is changed here.
"""
import argparse
import base64
import contextlib
import fcntl
import hashlib
import json
import os
from pathlib import Path
import shutil
import subprocess as sp
import sys

from deploy.native import manager, isolation
from deploy.native.fleet import save
from scripts import edge_host_checkpoint as checkpoint
from scripts.edge_gateway_pair import canonical

ROOT = manager.ROOT
HOME = Path("/opt/fugue-native-release")
UNITS = ("fugue-native-release.service", "fugue-native-release.timer")
TOOLS = ("fugue-declarative-release", "fugue-edge-fleet-probe")


def must(ok, why):
    if not ok:
        raise ValueError(why)


def sha(path):
    with path.open("rb") as data:
        return hashlib.file_digest(data, "sha256").hexdigest()


def release_tree(path, commit, *, installed):
    files = manager.run("git", "ls-tree", "--name-only", commit + ":deploy/native").splitlines()
    names = set(files)
    if installed:
        names.add("installed-commit")
        must((path / "installed-commit").read_text().strip() == commit, "unexpected installed publisher")
    must(path.resolve() == path and {p.name for p in path.iterdir()} == names, "unexpected publisher files")
    for name in files:
        current = path / name
        must(not current.is_symlink() and current.is_file() and current.stat().st_uid == os.getuid()
             and current.read_bytes() == sp.check_output(["git", "show", commit + ":deploy/native/" + name]),
             "publisher differs from Git at " + name)


def baseline(before, after, binary):
    must(os.getuid() == 0 and Path.cwd() == ROOT / "repo" and ROOT.resolve() == ROOT, "management checkout required")
    manager.revision(before)
    manager.revision(after)
    must(before != after and manager.run("git", "rev-parse", "HEAD") == after
         and manager.run("git", "ls-remote", "origin", "refs/heads/main").split() == [after, "refs/heads/main"]
         and manager.run("git", "rev-parse", "origin/main") == after
         and not manager.run("git", "status", "--porcelain"), "clean current main required")
    manager.run("git", "merge-base", "--is-ancestor", before, after)
    record = ROOT / "records" / after
    must((ROOT / "cursor").read_text().strip() == after
         and (record / "state").read_text().strip() in ("skipped", "verified"), "old publisher must be settled")
    plan = json.loads((record / "plan.json").read_bytes())
    base = manager.run("git", "rev-parse", "HEAD^")
    selected = manager.plan_scope(plan, after, base)
    must(manager.verification_names(selected) == ["controller"] and not selected["splitRequired"]
         and (record / "controller" / "verified").read_text().strip() == after,
         "verified writer dependency required")
    manager.confirm("controller", record, after)
    release_tree(HOME, before, installed=True)
    release_tree(manager.HERE, after, installed=False)
    must(sha(manager.TOOL) == binary and not (ROOT / "bin").is_symlink()
         and {p.name for p in (ROOT / "bin").iterdir()} == {TOOLS[0]}, "unexpected installed tools")
    for unit in UNITS:
        path = Path("/etc/systemd/system") / unit
        must(path.read_bytes() == (HOME / unit).read_bytes() == (manager.HERE / unit).read_bytes()
             and not manager.run("systemctl", "show", unit, "--value", "-p", "DropInPaths"),
             "systemd unit differs from reviewed policy")
    must(not (ROOT / "keys").exists() and not (ROOT / "fleet-schedule.json").exists(),
         "never replace an existing key or schedule")
    return base


def anchored_history(directory, expected):
    # Retain the original verified bytes, not a signature by the new key.
    directory.mkdir(mode=0o700)
    repo = manager.run("git", "remote", "get-url", "origin").removeprefix("https://github.com/").removesuffix(".git")
    ns = json.loads(checkpoint.POLICY.read_bytes())["namespace"]
    labels = ",".join(k + "=" + v for k, v in checkpoint.LABELS.items())
    page = json.loads(manager.run("kubectl", "-n", ns, "get", "configmap", "-l", labels, "-o", "json"))
    must(not page.get("metadata", {}).get("continue"), "incomplete host history")
    public = checkpoint.issuer()
    save(directory.parent / "retired.der", public)
    found = []
    for item in page["items"]:
        machine = json.loads(item["data"]["checkpoint.json"])["record"]["machine"]
        _, envelope = checkpoint.unpack(checkpoint.metadata(ns, machine), item)
        prior = checkpoint.verify(envelope, repo, machine, public)
        manager.run("git", "merge-base", "--is-ancestor", prior["detachment"], prior["head"])
        manager.run("git", "merge-base", "--is-ancestor", prior["head"], "HEAD")
        raw = canonical(envelope)
        digest = hashlib.sha256(raw).hexdigest()
        save(directory / digest, raw)
        found.append(digest)
    must(sorted(found) == sorted(expected), "signed checkpoint set changed")


def prepare_keys(directory, expected):
    directory.mkdir(mode=0o700)
    anchored_history(directory / "checkpoints", expected)
    public = {}
    for role in ("publication", "host"):
        private = directory / (role + ".pem")
        der = directory / (role + ".der")
        sp.run(["openssl", "genpkey", "-algorithm", "ed25519", "-out", private], check=True, timeout=10)
        raw = sp.check_output(["openssl", "pkey", "-in", private, "-pubout", "-outform", "DER"], timeout=10)
        must(len(raw) == 44 and private.stat().st_mode & 0o077 == 0, "invalid release key")
        save(der, raw)
        public[role] = base64.b64encode(raw).decode()
    must(len(set(public.values())) == 2, "reused key")
    return public


def install_policies(stack):
    def remove(name, uid):
        current = manager.run(*manager.KUBE, "get", "networkpolicy", name, "-o", "jsonpath={.metadata.uid}")
        if current == uid:
            manager.run(*manager.KUBE, "delete", "networkpolicy", name)
    existing = json.loads(manager.run(*manager.KUBE, "get", "networkpolicy", "-o", "json"))["items"]
    must(not existing, "existing policies require review")
    for kind in ("qualification", "public"):
        policy = isolation.policy(kind)
        result = json.loads(manager.run(*manager.KUBE, "create", "-f", "-", "-o", "json",
                                        data=json.dumps(policy).encode()))
        stack.callback(remove, result["metadata"]["name"], result["metadata"]["uid"])
        existing.append(result)
    for kind in ("qualification", "public"):
        isolation.require_isolation(kind, existing)


def exchange(current, candidate, archive, rollback):
    # All paths in an exchange are on one filesystem. Revert in reverse
    # order, including the gap between the two directory renames.
    must(not archive.exists() and not current.is_symlink() and not candidate.is_symlink(), "ambiguous backup")
    os.rename(current, archive)
    rollback.callback(os.rename, archive, current)
    os.rename(candidate, current)
    rollback.callback(os.rename, current, candidate)


def install(after, base, work, pins):
    # Git object bytes only. No fetched executable or local image is transferred.
    staged = HOME.with_name(HOME.name + "-" + after)
    backup = HOME.with_name(HOME.name + "-previous-" + after)
    old_bin = work / "previous-bin"
    new_bin = work / "new-bin"
    new_bin.mkdir()
    work_keys = work / "keys"
    public = prepare_keys(work_keys, pins)
    new = shutil.copytree(manager.HERE, staged)
    manager.atomic(new / "installed-commit", after)
    release_tree(new, after, installed=True)
    job = manager.dispatch(after, base, bootstrap=True)
    manager.atomic(work / "job", job)
    manager.collect(job, work)
    must((work / "plan.json").read_bytes() == (ROOT / "records" / after / "plan.json").read_bytes(),
         "independent planner disagrees")
    for tool in TOOLS:
        path = work / tool
        must(path.is_file() and not path.is_symlink(), "missing cluster-built tool")
        path.chmod(0o700)
        os.rename(path, new_bin / tool)
    must(manager.run(new_bin / TOOLS[0], "fleet-lane").startswith("sha256:"), "unverified Fleet program")
    probe = json.loads(manager.run(new_bin / TOOLS[1], "protocol", timeout=10))
    must(probe == {"http2": 1, "http3": 1, "dns": 1}, "unexpected witness tool")
    with contextlib.ExitStack() as rollback:
        install_policies(rollback)
        must(manager.run("git", "ls-remote", "origin", "refs/heads/main").split() == [after, "refs/heads/main"]
             and (ROOT / "cursor").read_text().strip() == after, "superseded publisher installation")
        exchange(HOME, staged, backup, rollback)
        exchange(ROOT / "bin", new_bin, old_bin, rollback)
        os.rename(work_keys, ROOT / "keys")
        rollback.callback(os.rename, ROOT / "keys", work_keys)
        release_tree(HOME, after, installed=True)
        scope = json.loads(manager.run(sys.executable, "-B", HOME / "manager.py", "--scope", work / "plan.json"))
        must(manager.verification_names(scope) == ["controller"] and not scope["external"],
             "unsettled installed publisher")
        receipt = dict(revision=after, backup=str(backup), binBackup=str(old_bin), public=public,
                       tools={tool: sha(ROOT / "bin" / tool) for tool in TOOLS},
                       job=(work / "job-id").read_text().strip(), checkpoints=pins)
        manager.atomic(work / "installed.json", json.dumps(receipt, sort_keys=True))
        rollback.pop_all()
    print("publisher installed", json.dumps(receipt, sort_keys=True))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--from-revision", required=True)
    parser.add_argument("--from-writer-sha256", required=True)
    parser.add_argument("--to-revision", required=True)
    parser.add_argument("--checkpoint", default=[], action="append")
    args = parser.parse_args()
    os.umask(0o077)
    os.environ.update(KUBECONFIG="/etc/rancher/k3s/k3s.yaml", PYTHONDONTWRITEBYTECODE="1", GIT_TERMINAL_PROMPT="0")
    with (ROOT / "poll.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        base = baseline(args.from_revision, args.to_revision, args.from_writer_sha256)
        work = ROOT / "publisher-upgrades" / args.to_revision
        work.mkdir(parents=True, mode=0o700)
        manager.atomic(work / "predecessor", args.from_revision)
        install(args.to_revision, base, work, args.checkpoint)


if __name__ == "__main__":
    main()
