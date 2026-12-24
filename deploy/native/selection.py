"""The manager and its unprivileged builder share component selection.

The manager also authenticates the plan against the commit and independently
pinned recipes. A build result never grants the right to dispatch a writer.
"""
import hashlib
import json
from pathlib import Path
import re
import subprocess

ORDER = ("release-guardian", "schema", "controller", "api", "telemetry")
PACKAGE = "deploy/edge-host/package.json"
FLEET = "deploy/environments/production/edge-fleet/"
HANDOFF = "deploy/environments/production/node-worker-handoff/"
HOST_INPUTS = ("hosts.json", "enrollment.json", "pairing.json")


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


def fleet_change(changed):
    actions = []
    for path in sorted(changed):
        if path.startswith(HANDOFF) and path.endswith(".json"):
            actions.append(("handoff", path))
        if path.startswith(FLEET):
            name = path[len(FLEET):]
            if name in HOST_INPUTS:
                actions.append(("host", path))
            elif name in ("policy.json", "gateway-access.json", "cluster-ssh.json"):
                actions.append(("fleet", path))
    if len(actions) > 1:
        raise ValueError("separate Fleet declarations before dispatch")
    return actions[0] if actions else None


def scope(plan, rev, base):
    if plan["headSha"] != rev or plan["baseSha"] != base:
        raise ValueError("builder plan does not match Git")
    releases = plan["releases"] or []
    names = [r["component"] for r in releases]
    if len(set(names)) != len(names):
        raise ValueError("duplicate release component")
    registry = json.loads(git("show", rev + ":deploy/releases/components.json"))
    known = {r["id"]: r for r in registry["components"]}
    changed = set(git("diff", "--name-only", "--no-renames", base, rev, "--").splitlines())
    expected = {name for name in ORDER if known[name]["intentPath"] in changed}
    native = [name for name in ORDER if name in names]
    if expected != set(native):
        raise ValueError("plan selection does not match Git intent changes")
    fixed = []
    for release in releases:
        target = release.get("workerTarget") or {}
        if not target.get("idleSlotDigest"):
            continue
        name = release["component"]
        entry = known[name]
        path = Path(entry["intentPath"])
        if (not re.fullmatch(r"edge-worker-[a-z0-9-]+", name) or target.get("scope") != "node"
                or entry["workload"]["kind"] != "DaemonSet" or entry["workload"]["rolloutMode"] != "on-delete"
                or release["workload"] != entry["workload"] or entry["artifact"] != release["artifact"]
                or release["intentPath"] != str(path) or str(path) not in changed
                or release.get("artifactTargets") != entry.get("artifactTargets") or not entry.get("artifactTargets")):
            raise ValueError("fixed Worker plan differs from registry or Git intent")
        guard = subprocess.check_output(["git", "show", rev + ":" + str(path.with_name("idle-slot.json"))])
        if (target["idleSlotDigest"] != "sha256:" + hashlib.sha256(guard).hexdigest()
                or json.loads(guard)["next"]["component"] != name):
            raise ValueError("different fixed Worker target")
        fixed.append(name)
    for name, entry in known.items():
        if name.startswith("edge-worker-") and entry["intentPath"] in changed:
            guard = str(Path(entry["intentPath"]).with_name("idle-slot.json"))
            if git("ls-tree", rev, "--", guard) and name not in fixed:
                raise ValueError("missing fixed Worker target")
    native.extend(fixed)
    external = sorted(set(names).difference(native))
    host = plan.get("hostPublication") is not None
    if host != (PACKAGE in changed):
        raise ValueError("host publication does not match Git intent changes")
    if host:
        declaration = json.loads(git("show", rev + ":" + PACKAGE))
        if not all(declaration.get(k) == plan["hostPublication"][k] for k in ("generation", "arch")):
            raise ValueError("host publication differs from Git")
    fleet = fleet_change(changed)
    if fleet:
        lane, path = fleet
        if not git("ls-tree", rev, "--", path):
            raise ValueError("removing a Fleet declaration is not a transition")
    mixed = bool((external and (native or host or fleet)) or (fleet and (native or host))
                 or (host and set(native) != set(fixed)) or (fixed and len(native) != 1))
    result = dict(native=native, external=external, hostPublication=host, splitRequired=mixed)
    if fixed:
        result["fixedWorker"] = fixed[0]
    if fleet:
        result["fleet"] = dict(action=lane, path=path)
    return result


def verification_names(result):
    names = list(result["native"])
    if result["hostPublication"]:
        names.append("edge-host")
    if result.get("fleet"):
        names.append("fleet")
    return names


if __name__ == "__main__":
    import sys
    plan = json.loads(Path(sys.argv[1]).read_text())
    selected = scope(plan, git("rev-parse", "HEAD"), git("rev-parse", "HEAD^"))
    if selected["splitRequired"]:
        raise SystemExit("split native and external releases or independent Fleet declarations")
    for name in verification_names(selected):
        print("fixed-worker" if name == selected.get("fixedWorker") else name)
