"""First enrollment by an authenticated updater. No service or traffic changes."""
import base64
import hashlib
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

ISSUER = "__ISSUER_SPKI__"
TRUST = Path("/etc/fugue-host")
STATE = Path("/var/lib/fugue-host")
MANAGER = Path("/usr/libexec/fugue-edge-host")
BOOT = Path("/proc/sys/kernel/random/boot_id")
MAX_BYTES = 256 << 20


def require(value, reason):
    if not value:
        raise ValueError(reason)


def sha(data):
    return hashlib.sha256(data).hexdigest()


def file_sha(path):
    h = hashlib.sha256()
    with path.open("rb") as f:
        while b := f.read(256 << 10):
            h.update(b)
    return h.hexdigest()


def verify(node, desired, text, signature, work):
    require(len(text) <= 4096 and re.fullmatch("[a-f0-9]{128}", signature), "invalid command")
    data = base64.b64decode(text, validate=True)
    raw_key = base64.b64decode(ISSUER, validate=True)
    require(raw_key.startswith(bytes.fromhex("302a300506032b6570032100")) and len(raw_key) == 44,
            "no enrolled command authority")
    (work/"key").write_bytes(raw_key)
    (work/"message").write_bytes(data)
    (work/"signature").write_bytes(bytes.fromhex(signature))
    subprocess.run(["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", "key", "-keyform", "DER",
                    "-rawin", "-in", "message", "-sigfile", "signature"],
                   cwd=work, timeout=10, stdout=subprocess.DEVNULL, check=True)
    p = json.loads(data)
    fields = "action arch archive boot expires head issued machine manager manifest node predecessor repository revision schema updater"
    require(sorted(p) == fields.split() and p["schema"] == "fugue.edge-host-command/v1" and
            data == json.dumps(p, sort_keys=True, separators=(",", ":")).encode() and
            p["action"] in ("inspect", "enroll") and p["predecessor"] == "absent", "wrong host operation")
    reg = json.loads(desired.read_bytes())["desired_state"]["node_updater"]
    require(reg["status"] == "active" and node and p["node"] == node == reg["cluster_node_name"] and
            p["machine"] and p["machine"] == reg["machine_id"] and p["updater"] == reg["id"] and
            p["boot"] == BOOT.read_text().strip(), "registration or boot changed")
    require(p["arch"] == {"x86_64": "amd64", "aarch64": "arm64", "arm64":"arm64"}[platform.machine()] and
            re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}", p["repository"]) and
            all(re.fullmatch("[0-9a-f]{40}", p[k]) for k in ("head", "revision")) and
            all(re.fullmatch("[0-9a-f]{64}", p[k]) for k in ("archive", "manifest", "manager")), "invalid release identity")
    fresh(p)
    return p


def fresh(p):
    require(type(p["issued"]) is int and type(p["expires"]) is int and
            p["issued"] <= time.time() < p["expires"] <= p["issued"] + 900, "expired host enrollment")


def download(p, archive):
    # No API, registry or node credentials are sent to the distribution service.
    filename = "edge-host-linux-" + p["arch"] + ".tar.gz"
    url = "https://github.com/{repository}/releases/download/edge-host-{revision}/".format(**p) + filename
    subprocess.run(["curl", "-q", "--fail", "--silent", "--show-error", "--proto", "=https",
                    "--proto-redir", "=https", "--location", "--max-redirs", "3", "--connect-timeout",
                    "10", "--max-time", "120", "--max-filesize", str(MAX_BYTES), "-o", str(archive), url],
                   env={"PATH": "/usr/bin:/bin"}, check=True, timeout=125)


def manager_bytes(p, archive):
    require(0 < archive.stat().st_size <= MAX_BYTES and file_sha(archive) == p["archive"], "wrong archive")
    # Never extract paths, ownership, links or permissions chosen by a tar header.
    found = {}
    with tarfile.open(archive, "r|gz") as stream:
        for member in stream:
            if member.name not in ("manifest.json", "bin/fugue-edge-host"):
                continue
            limit = (1 << 20) if member.name == "manifest.json" else (32 << 20)
            require(member.isfile() and 0 < member.size <= limit and member.name not in found, "invalid package")
            found[member.name] = stream.extractfile(member).read()
    binary, raw = found["bin/fugue-edge-host"], found["manifest.json"]
    require(sha(binary) == p["manager"] and sha(raw) == p["manifest"], "wrong package inputs")
    m = json.loads(raw)
    require(m["schema"] == "fugue.edge-host-package/v1" and m["revision"] == p["revision"] and
            m["arch"] == p["arch"] and m["files"]["bin/fugue-edge-host"] == p["manager"], "wrong manifest")
    return binary


def trusted(path, directory):
    s = path.lstat()
    ok = stat.S_ISDIR(s.st_mode) if directory else stat.S_ISREG(s.st_mode)
    require(ok and s.st_uid == 0 and not s.st_mode & 0o022, "untrusted host enrollment path")
    return s


def absent(path):
    return not os.path.lexists(path)


def publish(path, data, mode):
    # No replacement, including on an interrupted install. A partial set
    # of immutable inputs is usable only by the same authenticated issuer.
    if not absent(path):
        s = trusted(path, False)
        require(stat.S_IMODE(s.st_mode) == mode and s.st_size == len(data) and path.read_bytes() == data,
                "host enrollment already belongs to another generation")
        return
    with tempfile.NamedTemporaryFile(dir=path.parent) as f:
        f.write(data)
        f.flush()
        os.fchmod(f.fileno(), mode)
        os.fsync(f.fileno())
        os.link(f.name, path)
    fd = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def apply(p, binary):
    dirs = (STATE, TRUST, MANAGER.parent)
    for d in dirs:
        for parent in reversed((d, *d.parents)):
            if not absent(parent):
                trusted(parent, True)
    require(absent(STATE/"cluster.fenced") and absent(STATE/"edge"/"selected") and
            absent(STATE/"dns"/"selected") and absent(MANAGER), "host predecessor changed")
    issuer = ("-----BEGIN PUBLIC KEY-----\n" + ISSUER + "\n-----END PUBLIC KEY-----\n").encode()
    inputs = {TRUST/"machine-id": (p["machine"]+"\n").encode(), TRUST/"fleet.pem": issuer}
    for path, data in inputs.items():
        if not absent(path):
            s = trusted(path,False)
            require(s.st_size == len(data) and stat.S_IMODE(s.st_mode)==0o644 and path.read_bytes()==data,
                    "enrollment conflict")
    fresh(p)
    if p["action"] == "inspect":
        return "verified"
    for d in dirs:
        if absent(d):
            d.mkdir(mode=0o755)
            d.chmod(0o755)
        trusted(d, True)
    for path, data in inputs.items():
        publish(path, data, 0o644)
    require(absent(STATE/"cluster.fenced") and absent(MANAGER), "ownership changed")
    publish(MANAGER, binary, 0o755)
    require(file_sha(MANAGER) == p["manager"] and all(path.read_bytes() == value for path,value in inputs.items()),
            "host enrollment readback failed")
    return "enrolled"


def main():
    node, desired, text, signature = sys.argv[1:]
    require(os.geteuid() == 0, "requires root updater")
    with tempfile.TemporaryDirectory(dir="/var/tmp") as tmp:
        work = Path(tmp)
        p = verify(node, Path(desired), text, signature, work)
        archive = work/"package.tar.gz"
        download(p, archive)
        state = apply(p, manager_bytes(p, archive))
        print(json.dumps({"state": state, "boot": p["boot"], "machine": p["machine"],
                          "head": p["head"], "manager": p["manager"], "manifest": p["manifest"],
                          "statement": sha(base64.b64decode(text))}, separators=(",", ":")))


if __name__ == "__main__":
    main()
