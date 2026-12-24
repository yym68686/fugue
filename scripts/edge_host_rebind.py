"""Single-use independent trust enrollment for a fenced, already serving Edge.

This program runs over the owner's independent administration channel. The
trusted checkout supplies the commit and both public keys separately. Neither
an updater task nor the incoming envelope can select a command or destination.
"""
import base64
import contextlib
import fcntl
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import platform
import re
import stat
import subprocess
import sys
import tarfile
import tempfile
import time

STATE = Path("/var/lib/fugue-host")
TRUST = Path("/etc/fugue-host")
MANAGER = Path("/usr/libexec/fugue-edge-host")
UPDATER = Path("/usr/local/bin/fugue-node-updater")
TIMER = "fugue-node-updater.timer"
DOMAIN = b"fugue.edge-host-rebind/v1\n"


def require(ok, message):
    if not ok:
        raise ValueError(message)


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def canonical(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def run(*args, data=None):
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE, check=True,
                          timeout=145, env={"PATH": "/usr/sbin:/usr/bin:/sbin:/bin"}).stdout


def verify(public, message, signature):
    require(len(public) == 44 and public.startswith(bytes.fromhex("302a300506032b6570032100"))
            and re.fullmatch("[0-9a-f]{128}", signature), "invalid Ed25519 proof")
    with tempfile.TemporaryDirectory() as tmp:
        p = Path(tmp)
        (p/"key").write_bytes(public)
        (p/"message").write_bytes(message)
        (p/"signature").write_bytes(bytes.fromhex(signature))
        run("openssl", "pkeyutl", "-verify", "-pubin", "-keyform", "DER", "-inkey", p/"key",
            "-rawin", "-in", p/"message", "-sigfile", p/"signature")


def check(envelope, head, issuer, publisher):
    require(issuer != publisher and re.fullmatch("[0-9a-f]{40}", head), "expected independent trust anchors")
    record = envelope["record"]
    verify(issuer, DOMAIN + canonical(record), envelope["signature"])
    require(record["schema"] == "fugue.edge-host-rebind/v1" and record["head"] == head and
            record["issuer"] == sha(issuer), "different enrollment")
    doc = record["declaration"]
    proof = envelope["publication"]
    require(doc["action"] == "rebind-host" and doc["publication"] == "sha256:"+sha(canonical(proof)),
            "different host package")
    raw = base64.b64decode(proof["statement"], validate=True)
    verify(publisher, b"fugue.edge-host-publication/v1\n"+raw, proof["signature"])
    signed = json.loads(raw)
    require(signed["schema"] == "fugue.edge-host-publication/v1" and raw == canonical(signed)
            and signed["revision"] == doc["revision"] and re.fullmatch("[a-f0-9]{40}", doc["revision"]),
            "different package revision")
    arch = {"x86_64": "amd64", "aarch64": "arm64"}[platform.machine()]
    filename = "edge-host-linux-"+arch+".tar.gz"
    for name, field in ((filename, "archive"), ("manifest.json", "manifest")):
        require(signed["assets"][name]["digest"] == "sha256:"+doc[field], "different package identity")
    return record, filename


def trusted(path, directory=False):
    s = path.lstat()
    kind = stat.S_ISDIR(s.st_mode) if directory else stat.S_ISREG(s.st_mode) and s.st_nlink == 1
    require(kind and s.st_uid == 0 and not s.st_mode & 0o022, "unsafe installation path")
    return s


def read(path, limit=1 << 20):
    require(0 < trusted(path).st_size <= limit, "unexpected file size")
    return path.read_bytes()


def core(record):
    host = record["authority"]
    address = record["core_ip"]
    require(re.fullmatch(r"[a-z0-9][a-z0-9.-]+", host) and str(ipaddress.ip_address(address)) == address
            and address != record["address"], "invalid management endpoint")
    pin = host+":443:"+address
    require(read(TRUST/"core.resolve", 1024).decode().strip() == pin, "independent TLS pin changed")
    return pin


def obtain(record, filename, issuer):
    doc = record["declaration"]
    base = "https://"+record["authority"]+"/install/"
    curl = ("curl", "-q", "--fail", "--silent", "--proto", "=https", "--noproxy", "*",
            "--resolve", core(record), "--connect-timeout", "10", "--max-time", "120")
    installer = run(*curl, "--max-filesize", str(2 << 20), base+"node-updater.sh")
    require(sha(installer) == doc["installer"], "different updater release")
    run("bash", "-n", data=installer)
    with tempfile.TemporaryDirectory(dir="/var/tmp") as tmp:
        archive = Path(tmp)/filename
        run(*curl, "--max-filesize", str(128 << 20), "-o", archive,
            base+"edge-host/"+doc["revision"]+"/"+filename)
        with archive.open("rb") as f:
            digest = hashlib.sha256()
            for chunk in iter(lambda: f.read(256 << 10), b""):
                digest.update(chunk)
        require(digest.hexdigest() == doc["archive"], "wrong archive")
        files = {}
        with tarfile.open(archive, "r|gz") as stream:
            for entry in stream:
                if entry.name not in ("manifest.json", "bin/fugue-edge-host"):
                    continue
                require(entry.isfile() and entry.name not in files and 0 < entry.size <= 32 << 20,
                        "invalid package member")
                files[entry.name] = stream.extractfile(entry).read()
    raw = files["manifest.json"]
    manager = files["bin/fugue-edge-host"]
    m = json.loads(raw)
    require(sha(raw) == doc["manifest"] and m["schema"] == "fugue.edge-host-package/v1"
            and m["revision"] == doc["revision"] and filename == "edge-host-linux-"+m["arch"]+".tar.gz"
            and sha(manager) == m["files"]["bin/fugue-edge-host"] == record["manager"], "manager changed")
    key = b"-----BEGIN PUBLIC KEY-----\n"+base64.b64encode(issuer)+b"\n-----END PUBLIC KEY-----\n"
    return {MANAGER: manager, TRUST/"fleet.pem": key, UPDATER: installer}


def property_of(name, field):
    return run("systemctl", "show", name, "--property="+field, "--value").decode().strip()


def active(record):
    doc = record["declaration"]
    require(record["issued"] <= int(time.time()) < record["expires"] <= record["issued"]+900,
            "enrollment expired")
    require(read(TRUST/"machine-id").decode().strip() == doc["machine"] and
            Path("/proc/sys/kernel/random/boot_id").read_text().strip() == record["boot"],
            "different machine or boot")
    fence = read(STATE/"cluster.fenced")
    old = json.loads(fence)
    require(sha(fence) == doc["fence"] and old["machine"] == doc["machine"] and old["boot"] != record["boot"]
            and old["updater"] == record["updater"] and old["node"] == record["node"]
            and old["task"] == record["fenceTask"], "changed cluster fence")
    require(property_of("k3s-agent", "ActiveState") == "inactive"
            and property_of("k3s-agent", "NeedDaemonReload") == "no"
            and read(Path("/etc/systemd/system/k3s-agent.service.d/95-fugue-host-fence.conf")) ==
            b"[Unit]\nConditionPathExists=!/var/lib/fugue-host/cluster.fenced\n", "cluster guard unavailable")
    require(property_of("fugue-host-edge", "ActiveState") == "active"
            and property_of("fugue-host-edge", "InvocationID") == record["invocation"]
            and property_of("fugue-host-edge", "NeedDaemonReload") == "no", "different receiver")
    require(sha(read(STATE/"edge/handoff.json")) == doc["journal"] and
            read(STATE/"edge"/("confirmed-"+doc["observation"])).decode() == record["confirmTask"],
            "different committed handoff")
    core(record)
    check_selected(doc)


def check_selected(doc):
    for role in ("edge", "dns"):
        selected = STATE/role/"selected"
        if role not in doc["launch"]:
            require(not os.path.lexists(selected), "undeclared active role")
            continue
        require(sha(read(selected/"authorization.json")) == doc["launch"][role], "changed launch authorization")
        run("runuser", "-u", "fugue-"+role, "--", MANAGER, "check-selected", role)


def observe(record):
    active(record)
    doc = record["declaration"]
    request = dict(action="observe", machine=doc["machine"], role="edge")
    status = json.loads(run(MANAGER, "fleet", data=canonical(request)))
    require(status["state"] in ("committed", "restored") and status["digest"] == doc["observation"] and
            status["live"]["invocation"] == record["invocation"], "unconfirmed ownership")
    script = read(UPDATER, 2 << 20)
    # Run only the authenticated updater's read-only selection entrypoint.
    start, end = b"<<'PY_EDGE_HOST'\n", b"\nPY_EDGE_HOST\n"
    require(script.count(start) == script.count(end) == 1, "missing updater selection entrypoint")
    control = script.split(start)[1].split(end)[0]
    labels = run("python3", "-I", "-B", "-", "report-selection", data=control)
    expected = (",fugue.io/host-fence-task="+record["fenceTask"]+",fugue.io/host-confirm-task="+
                record["confirmTask"]+",fugue.io/host-observation="+doc["observation"])
    require(labels.decode().strip() == expected, "updater would report another listener")
    return status


def fsync_parent(path):
    fd = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def replace(path, raw, mode):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as tmp:
        try:
            tmp.write(raw)
            tmp.flush()
            os.fchmod(tmp.fileno(), mode)
            os.fsync(tmp.fileno())
            os.replace(tmp.name, path)
            fsync_parent(path)
        finally:
            Path(tmp.name).unlink(missing_ok=True)


@contextlib.contextmanager
def ownership():
    path = STATE/"ownership.lock"
    trusted(path)
    with path.open("r+b") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        require(os.path.samestat(os.fstat(lock.fileno()), path.lstat()), "ownership lock changed")
        yield


def predecessor(doc):
    files = {MANAGER: doc["before"]["manager"], TRUST/"fleet.pem": doc["before"]["issuer"],
             UPDATER: doc["before"]["updater"]}
    for path, expected in files.items():
        require(sha(read(path, 32 << 20)) == expected, "different enrollment predecessor")
    return files


def rotate(record, files, validate, readback):
    # Stop only the timer, not a running updater or a public listener.
    require(property_of(TIMER, "ActiveState") == "active" and property_of(TIMER, "UnitFileState") == "enabled",
            "missing persistent updater timer")
    doc = record["declaration"]
    backup = STATE/("rebind-"+record["head"])
    before = predecessor(doc)
    require(set(before) == set(files), "incomplete replacement")
    changed = []
    try:
        run("systemctl", "stop", TIMER)
        require(property_of(TIMER, "ActiveState") == "inactive"
                and property_of("fugue-node-updater.service", "ActiveState") == "inactive", "updater busy")
        with ownership():
            validate(record)
            predecessor(doc)
            backup.mkdir(mode=0o700)
            fsync_parent(backup)
            for path in before:
                old = read(path, 32 << 20)
                replace(backup/path.name, old, stat.S_IMODE(path.stat().st_mode))
                require(sha(read(backup/path.name, 32 << 20)) == before[path], "backup mismatch")
            replace(backup/"record.json", canonical(record), 0o600)
            for role, digest in doc["launch"].items():
                require(role in ("edge", "dns") and re.fullmatch("[a-f0-9]{64}", digest), "invalid launch pin")
                pin = TRUST/(role+"-launch-"+digest+".pem")
                require(not os.path.lexists(pin), "launch pin already installed")
                changed.append(pin)
                replace(pin, read(TRUST/"fleet.pem"), 0o644)
            # The new manager accepts the original signed selection before
            # and after issuer replacement. Neither journal nor unit changes.
            for path in (MANAGER, TRUST/"fleet.pem", UPDATER):
                changed.append(path)
                replace(path, files[path], stat.S_IMODE((backup/path.name).stat().st_mode))
            for path in files:
                require(sha(read(path, 32 << 20)) == sha(files[path]), "different installed release")
            validate(record)
        return readback(record)
    except BaseException:
        if changed:
            with ownership():
                for path in reversed(changed):
                    if path in before:
                        old = backup/path.name
                        require(sha(read(old, 32 << 20)) == before[path], "rollback source changed")
                        replace(path, read(old, 32 << 20), stat.S_IMODE(old.stat().st_mode))
                    else:
                        path.unlink(missing_ok=True)
                        fsync_parent(path)
                validate(record)
            readback(record)
        raise
    finally:
        run("systemctl", "start", TIMER)
        require(property_of(TIMER, "ActiveState") == "active", "updater timer did not resume")


def main(envelope, head, issuer, publisher):
    require(os.geteuid() == 0, "independent administration channel required")
    os.umask(0o077)
    for path in (STATE, TRUST, MANAGER.parent, UPDATER.parent):
        for folder in [path, *path.parents]:
            trusted(folder, True)
    record, filename = check(envelope, head, issuer, publisher)
    doc = record["declaration"]
    predecessor(doc)
    first = observe(record)
    files = obtain(record, filename, issuer)

    def prove(command):
        after = observe(command)
        require(after == first, "ownership changed")
        return after

    status = rotate(record, files, active, prove)
    print(json.dumps({"verified": head, "observation": status["digest"], "invocation": status["live"]["invocation"],
                      "installed": {p.name: sha(read(p, 32 << 20)) for p in files}, "timer": "active"}))


if __name__ == "__main__":
    main(json.load(sys.stdin), sys.argv[1], base64.b64decode(sys.argv[2], validate=True),
         base64.b64decode(sys.argv[3], validate=True))
