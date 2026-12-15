"""One maintenance operation. Never runs from a periodic policy reconciliation."""
import hashlib
import http.client
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time

UNIT = "k3s-agent.service"
DROPIN = Path("/etc/systemd/system/k3s-agent.service.d/30-fugue-go-budget.conf")
BOOT = Path("/proc/sys/kernel/random/boot_id")
PROC = Path("/proc")
MEMINFO = Path("/proc/meminfo")


def settings(policy):
    if policy.get("restore") is True:
        if "memory_mib" in policy or "gogc" in policy or policy["previous"] == "absent":
            raise ValueError("invalid restoration")
        return {}
    limit, gc = policy["memory_mib"], policy["gogc"]
    if type(limit) is not int or not 128 <= limit <= 16384 or type(gc) is not int or not 25 <= gc <= 100:
        raise ValueError("invalid Go budget")
    return {"GOMEMLIMIT": f"{limit}MiB", "GOGC": str(gc)}


def render(values):
    if values:
        return "[Service]\n" + "".join(f"Environment={key}={value}\n" for key, value in values.items())
    return None


def digest(content):
    if content is None:
        return "absent"
    return "sha256:" + hashlib.sha256(content.encode()).hexdigest()


def current():
    if DROPIN.is_symlink() or DROPIN.parent.is_symlink():
        raise ValueError("managed path is a symlink")
    if not DROPIN.exists():
        return None, {}
    content = DROPIN.read_bytes().decode("ascii")
    match = re.fullmatch(r"\[Service\]\nEnvironment=GOMEMLIMIT=(\d+)MiB\nEnvironment=GOGC=(\d+)\n", content)
    if not match:
        raise ValueError("unmanaged systemd configuration")
    values = settings(dict(memory_mib=int(match[1]), gogc=int(match[2])))
    if render(values) != content:
        raise ValueError("noncanonical managed budget")
    return content, values


def replace(content):
    directory = DROPIN.parent
    if content is None:
        DROPIN.unlink()
    else:
        directory.mkdir(exist_ok=True, mode=0o755)
        with tempfile.NamedTemporaryFile(dir=directory, delete=False, mode="w") as tmp:
            tmp.write(content)
            tmp.flush()
            os.fchmod(tmp.fileno(), 0o644)
            os.fsync(tmp.fileno())
        try:
            os.replace(tmp.name, DROPIN)
        finally:
            Path(tmp.name).unlink(missing_ok=True)
    fd = os.open(directory, os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def systemctl(*args):
    return subprocess.run(["systemctl", *args], check=True, text=True, stdout=subprocess.PIPE, timeout=30).stdout.strip()


def agent():
    server = subprocess.run(["systemctl", "is-active", "k3s.service"], text=True,
                            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10)
    if server.returncode not in (3, 4):
        raise ValueError("maintenance is limited to a K3s agent, not a server")
    keys = "Type,KillMode,ActiveState,SubState,MainPID,InvocationID,NeedDaemonReload"
    info = dict(row.split("=", 1) for row in systemctl("show", UNIT, "--property="+keys).splitlines())
    if (info["Type"] != "notify" or info["KillMode"] != "process" or info["NeedDaemonReload"] != "no"
            or info["ActiveState"] != "active" or info["SubState"] != "running"
            or not re.fullmatch("[0-9a-f]{32}", info["InvocationID"]) or int(info["MainPID"]) <= 1):
        raise ValueError("agent not running under a stable process-only unit")
    proc = PROC / info["MainPID"]
    if (proc/"comm").read_text().strip() != "k3s-agent":
        raise ValueError("unexpected agent process")
    values = {}
    for entry in (proc/"environ").read_bytes().split(b"\0"):
        key, _, value = entry.partition(b"=")
        if key in (b"GOMEMLIMIT", b"GOGC"):
            values[key.decode()] = value.decode("ascii")
    return info["InvocationID"], values, proc


def healthy():
    connection = http.client.HTTPConnection("127.0.0.1", 10248, timeout=6)
    try:
        connection.request("GET", "/healthz")
        reply = connection.getresponse()
        return reply.status == 200 and reply.read(64).strip() == b"ok"
    except (OSError, http.client.HTTPException):
        return False
    finally:
        connection.close()


def available_mib():
    match = re.search(r"^MemAvailable:\s+(\d+) kB$", MEMINFO.read_text(), re.MULTILINE)
    if not match:
        raise ValueError("available memory is not observable")
    return int(match[1]) // 1024


def process_rss_mib(proc):
    match = re.search(r"^VmRSS:\s+(\d+) kB$", (proc / "status").read_text(), re.MULTILINE)
    if not match:
        raise ValueError("agent resident memory is not observable")
    return int(match[1]) // 1024


def activate(values, old_id):
    systemctl("daemon-reload")
    systemctl("--no-block", "restart", UNIT)
    deadline = time.monotonic()+180
    while time.monotonic() < deadline:
        time.sleep(5)
        try:
            identity, live, proc = agent()
        except (ValueError, OSError, subprocess.SubprocessError):
            continue
        if identity == old_id:
            continue
        if live != values:
            raise ValueError("agent environment does not match managed budget")
        if healthy() and agent() == (identity, values, proc):
            return identity, proc
    raise RuntimeError("agent did not converge")


def reconcile(policy, node, dry, allow_restart):
    if (dry, allow_restart) not in (("true", "false"), ("false", "true")):
        raise ValueError("missing explicit maintenance mode")
    if policy["schema"] != "fugue.k3s-agent-memory/v1" or not node or policy["node"] != node:
        raise ValueError("node or boot identity differs")
    wanted = settings(policy)
    content = render(wanted)
    prior, previous = current()
    before, live, proc = agent()
    boot = BOOT.read_text().strip()
    observe = policy.get("observe") is True
    if observe:
        if dry != "true" or any(key in policy for key in ("boot_id", "previous", "invocation_id", "restore")):
            raise ValueError("observation must be read-only")
    pending_apply = prior is not None and prior == content and live != wanted
    if not observe:
        if boot != policy["boot_id"] or before != policy["invocation_id"]:
            raise ValueError("node or process identity changed")
        if digest(prior) != policy["previous"]:
            raise ValueError("managed predecessor changed")
    if not pending_apply and live != previous:
        raise ValueError("process environment differs from its managed configuration")
    result = dict(node=node, boot_id=boot, previous=digest(prior), target=digest(content), before=before,
                  runtime_matches=live == previous)
    if not healthy() or agent() != (before, live, proc) or current()[0] != prior:
        raise ValueError("predecessor is unhealthy or changed")
    if dry == "true":
        return dict(result, state="preview", invocation_id=before,
                    available_mib=available_mib(), process_rss_mib=process_rss_mib(proc), restarted=False)
    if prior == content and live == wanted:
        return dict(result, state="unchanged", invocation_id=before, available_mib=available_mib(),
                    process_rss_mib=process_rss_mib(proc), restarted=False)
    try:
        if not pending_apply:
            replace(content)
        identity, proc = activate(wanted, before)
        if current()[0] != content:
            raise ValueError("budget changed during activation")
    except Exception as error:
        if current()[0] != content:
            raise RuntimeError("write failed or settings changed, no foreign configuration overwritten") from error
        if pending_apply:
            raise RuntimeError("managed target remains in place, activation is unverified") from error
        replace(prior)
        try:
            # Reject observations of the failed process during rollback.
            observed = systemctl("show", UNIT, "-p", "InvocationID", "--value")
            activate(previous, observed)
        except Exception as recovery:
            raise RuntimeError("prior configuration restored, agent recovery unverified") from recovery
        raise RuntimeError("activation failed, prior configuration and agent health restored") from error
    return dict(result, state="applied", invocation_id=identity, runtime_matches=True, available_mib=available_mib(),
                process_rss_mib=process_rss_mib(proc), restarted=True)


if __name__ == "__main__":
    try:
        report = reconcile(json.loads(sys.argv[1]), *sys.argv[2:])
        print(json.dumps(report, separators=(",", ":")))
    except Exception as error:
        print(str(error)[:380])
        sys.exit(1)
