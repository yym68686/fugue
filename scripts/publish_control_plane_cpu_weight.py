#!/usr/bin/env python3
"""Publish a bounded control-plane scheduling change, without restarting K3s."""
import argparse
import inspect
import json
import os
from pathlib import Path
import socket
import subprocess
import sys

from scripts.install_local_node_resource_policy import verified_executor


def validate(policy):
    if not isinstance(policy, dict) or set(policy) != {"schema", "previousWeight", "weight"} or policy["schema"] != "fugue.control-plane-cpu-weight/v1":
        raise ValueError("invalid control-plane CPU weight declaration")
    previous, desired = policy["previousWeight"], policy["weight"]
    if any(type(value) is not int or not 100 <= value <= 200 for value in (previous, desired)) or not 0 < abs(previous - desired) <= 50:
        raise ValueError("require a bounded CPU weight change in the range 100–200, at most 50 per release")
    return previous, desired


def run(*args):
    return subprocess.check_output(args, text=True, timeout=15).strip()


def observe():
    groups = Path("/sys/fs/cgroup")
    if "cpu" not in (groups / "cgroup.controllers").read_text().split():
        raise RuntimeError("unified cgroup CPU controller is unavailable")
    if run("systemctl", "show", "system.slice", "-p", "ControlGroup", "--value") != "/system.slice":
        raise RuntimeError("system.slice does not own the expected host cgroup")
    if run("systemctl", "show", "k3s.service", "-p", "ControlGroup", "--value") != "/system.slice/k3s.service":
        raise RuntimeError("k3s is outside the declared scheduling boundary")
    pid = int(run("systemctl", "show", "k3s.service", "-p", "MainPID", "--value"))
    if pid <= 1 or "0::/system.slice/k3s.service" not in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
        raise RuntimeError("k3s MainPID is not live inside the expected cgroup")
    weights = [(groups / group / "cpu.weight").read_text() for group in ("system.slice", "kubepods.slice")]
    return {"systemWeight": int(weights[0]), "podWeight": int(weights[1]), "k3sPID": pid,
            "k3sRestarts": int(run("systemctl", "show", "k3s.service", "-p", "NRestarts", "--value"))}


def check_ready():
    if run("/usr/local/bin/k3s", "kubectl", "--request-timeout=5s", "get", "--raw=/readyz") != "ok":
        raise RuntimeError("k3s /readyz is not ok")


def reconcile(policy, apply):
    previous, desired = validate(policy)
    before = observe()
    check_ready()
    live = before["systemWeight"]
    setting = run("systemctl", "show", "system.slice", "-p", "CPUWeight", "--value")
    if live == desired and setting == str(desired):
        return {"status": "already_applied", "observed": before}
    if live != previous or setting not in ({str(previous), "[not set]", ""} if previous == 100 else {str(previous)}):
        raise RuntimeError(f"system.slice CPU weight changed: expected {previous}, observed {live}")
    if not apply:
        return {"status": "ready", "observed": before, "desiredWeight": desired}
    if observe() != before:
        raise RuntimeError("host scheduling or k3s process changed during preflight")
    try:
        run("systemctl", "set-property", "system.slice", f"CPUWeight={desired}")
        after = observe()
        if after != {**before, "systemWeight": desired}:
            raise RuntimeError(f"CPU weight or k3s process verification failed: {after}")
        check_ready()
    except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
        live = int(Path("/sys/fs/cgroup/system.slice/cpu.weight").read_text())
        if live == desired:
            run("systemctl", "set-property", "system.slice", f"CPUWeight={previous}")
            if int(Path("/sys/fs/cgroup/system.slice/cpu.weight").read_text()) != previous:
                raise RuntimeError("failed to restore the previous system.slice CPU weight")
        raise
    return {"status": "applied", "before": before, "observed": after}


def host_main():
    policy, node, apply = json.load(sys.stdin)
    if os.geteuid() != 0 or socket.gethostname() != node:
        raise RuntimeError("unexpected host executor identity")
    os.environ["PATH"] = "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
    print(json.dumps(reconcile(policy, apply)))


def host_program():
    imports = "import json, os, socket, subprocess, sys\nfrom pathlib import Path\n"
    functions = (validate, run, observe, check_ready, reconcile, host_main)
    return imports + "\n".join(inspect.getsource(func) for func in functions) + "\nhost_main()\n"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("targets", type=Path)
    parser.add_argument("declaration", type=Path)
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()
    config = json.loads(args.targets.read_text())
    policy = json.loads(args.declaration.read_text())
    validate(policy)
    executor = config["local_executor"]
    node = config["local_node"]
    selector = ",".join(f"{k}={v}" for k, v in sorted(executor["selector"].items()))
    raw = run("kubectl", "-n", executor["namespace"], "get", "pods", "-l", selector,
              "--field-selector", "spec.nodeName=" + node, "-o", "json")
    pod = verified_executor(config, json.loads(raw))
    subprocess.run(["kubectl", "-n", executor["namespace"], "exec", "-i", pod, "-c", executor["container"], "--",
                    "chroot", "/host", "/usr/bin/nsenter", "-t", "1", "-m", "-n", "-u", "-C", "-r", "-w", "--",
                    "/usr/bin/python3", "-I", "-B", "-c", host_program()],
                   input=json.dumps([policy, node, args.apply]), text=True, check=True, timeout=150)


if __name__ == "__main__":
    main()
