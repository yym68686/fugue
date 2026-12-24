"""Authenticated host updater. Only the installed manager can switch a role."""
import base64
import grp
import pwd
import shutil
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
from urllib.parse import urlsplit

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


def verify(node, desired, kind, text, signature, work):
    limit = 16384 if kind == "operate-edge-host" else 4096
    require(len(text) <= limit and re.fullmatch("[a-f0-9]{128}", signature), "invalid command")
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
    reg = json.loads(desired.read_bytes())["desired_state"]["node_updater"]
    require(reg["status"] == "active" and node and p["node"] == node == reg["cluster_node_name"] and
            p["machine"] and p["machine"] == reg["machine_id"] and p["updater"] == reg["id"] and
            p["boot"] == BOOT.read_text().strip(), "registration or boot changed")
    require(data == json.dumps(p, sort_keys=True, separators=(",", ":")).encode(), "non-canonical statement")
    fresh(p)
    if kind == "operate-edge-host":
        window = os.environ.get("FUGUE_HOST_WINDOW_HEAD")
        if window:
            require(p["head"] == window and p["action"] != "maintain", "different maintenance release")
        check_operation(p)
        return p
    if kind == "pair-edge-gateway":
        check_pair(p)
        return p
    fields = "action arch archive boot expires head issued machine manager manifest node predecessor repository revision schema updater"
    keys = set(fields.split())
    if kind == "prepare-edge-host":
        keys.update(("role", "budget"))
        require(p["action"] in ("check-role", "prepare-role") and p["role"] in ("edge", "dns") and
                type(p["budget"]) is int and 0 < p["budget"] < 2**63 and
                re.fullmatch("[0-9a-f]{64}", p["predecessor"]), "invalid role preparation")
    else:
        require(kind == "reconcile-edge-host" and p["action"] in ("inspect", "enroll"), "wrong host operation")
        if p["predecessor"] != "absent":
            require(re.fullmatch("[0-9a-f]{64}", p["predecessor"]) and p["predecessor"] != p["manager"],
                    "invalid manager replacement")
    require(set(p) == keys and p["schema"] == "fugue.edge-host-command/v1", "wrong host schema")
    check_source(p)
    require(re.fullmatch("[0-9a-f]{40}",p["head"]) and re.fullmatch("[0-9a-f]{64}",p["manager"]),
            "invalid release identity")
    return p


def check_source(p):
    require(p["arch"] == {"x86_64": "amd64", "aarch64": "arm64", "arm64":"arm64"}[platform.machine()] and
            re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,38}/[A-Za-z0-9][A-Za-z0-9_.-]{0,99}", p["repository"]) and
            re.fullmatch("[0-9a-f]{40}", p["revision"]) and
            all(re.fullmatch("[0-9a-f]{64}", p[k]) for k in ("archive", "manifest")), "invalid release identity")


def fresh(p):
    require(type(p["issued"]) is int and type(p["expires"]) is int and
            p["issued"] <= time.time() < p["expires"] <= p["issued"] + 900, "expired host enrollment")


def download(p, archive):
    # No API, registry or node credentials are sent to the distribution service.
    filename = "edge-host-linux-" + p["arch"] + ".tar.gz"
    endpoint = os.environ.get("FUGUE_API_BASE", "").rstrip("/")
    if endpoint:
        origin = urlsplit(endpoint)
        require(origin.scheme == "https" and origin.hostname and re.fullmatch("[a-z0-9][a-z0-9.-]*", origin.hostname)
                and origin.username is None and origin.password is None
                and not origin.path and not origin.fragment and not origin.query, "invalid package authority")
        args = ["curl", "-q", "--silent", "--show-error", "--noproxy", "*", "--proto", "=https",
                "--connect-timeout", "10", "--max-time", "120", "--max-filesize", str(MAX_BYTES),
                "--write-out", "%{http_code}", "-o", str(archive)]
        pin = TRUST / "core.resolve"
        if pin.exists() or pin.is_symlink():
            trusted(TRUST, True)
            info = trusted(pin, False)
            require(stat.S_IMODE(info.st_mode) == 0o600 and info.st_size <= 1024, "unsafe management pin")
            address = pin.read_text().strip()
            prefix = origin.hostname + ":" + str(origin.port or 443) + ":"
            require(address.startswith(prefix) and
                    str(ipaddress.ip_address(address[len(prefix):])) == address[len(prefix):],
                    "different pinned package origin")
            args.extend(["--resolve", address])
        url = endpoint + "/install/edge-host/" + p["revision"] + "/" + filename
        code = subprocess.check_output([*args, url], env={"PATH": "/usr/bin:/bin"}, timeout=125)
        if code == b"200":
            require(0 < archive.stat().st_size <= MAX_BYTES and file_sha(archive) == p["archive"],
                    "unverified native package")
            return
        # Only a missing release may predate the native origin. Never mask
        # an origin failure, redirect or invalid publication with a fallback.
        require(code == b"404", "native package origin unavailable")
        archive.unlink(missing_ok=True)
    url = "https://github.com/{repository}/releases/download/edge-host-{revision}/".format(**p) + filename
    subprocess.run(["curl", "-q", "--fail", "--silent", "--show-error", "--proto", "=https",
                    "--proto-redir", "=https", "--location", "--max-redirs", "3", "--connect-timeout",
                    "10", "--max-time", "120", "--max-filesize", str(MAX_BYTES), "-o", str(archive), url],
                   env={"PATH": "/usr/bin:/bin"}, check=True, timeout=125)


def package_input(p, archive):
    require(0 < archive.stat().st_size <= MAX_BYTES and file_sha(archive) == p["archive"], "wrong archive")
    # Never extract paths, ownership, links or permissions chosen by a tar header.
    requested = "units/fugue-host-" + p["role"] + ".service" if "role" in p else "bin/fugue-edge-host"
    found = {}
    with tarfile.open(archive, "r|gz") as stream:
        for member in stream:
            if member.name not in ("manifest.json", requested):
                continue
            limit = (1 << 20) if member.name == "manifest.json" else (32 << 20)
            require(member.isfile() and 0 < member.size <= limit and member.name not in found, "invalid package")
            found[member.name] = stream.extractfile(member).read()
    binary, raw = found[requested], found["manifest.json"]
    require(sha(raw) == p["manifest"], "wrong package manifest")
    m = json.loads(raw)
    require(m["schema"] == "fugue.edge-host-package/v1" and m["revision"] == p["revision"] and
            m["arch"] == p["arch"] and m["files"]["bin/fugue-edge-host"] == p["manager"] and
            sha(binary) == m["files"][requested], "wrong manifest")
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


def check_manager(p, inputs):
    require(absent(STATE/"cluster.fenced") and absent(STATE/"edge"/"selected") and
            absent(STATE/"dns"/"selected"), "host ownership changed")
    initial = p["predecessor"] == "absent"
    for path, data in inputs.items():
        if initial and absent(path):
            continue
        s = trusted(path, False)
        require(s.st_size == len(data) and stat.S_IMODE(s.st_mode)==0o644 and path.read_bytes()==data,
                "enrollment conflict")
    if initial:
        require(absent(MANAGER), "host predecessor changed")
    else:
        require(stat.S_IMODE(trusted(MANAGER, False).st_mode) == 0o755 and
                file_sha(MANAGER) == p["predecessor"], "manager predecessor changed")
    fresh(p)


def replace_manager(p, binary, inputs):
    # The updater holds its single-writer lock. Preserve the exact predecessor
    # before the atomic rename. Neither a role nor the issuer changes here.
    backup = MANAGER.with_name(MANAGER.name + "." + p["predecessor"])
    publish(backup, MANAGER.read_bytes(), 0o755)
    require(file_sha(backup) == p["predecessor"], "manager backup mismatch")
    with tempfile.TemporaryDirectory(dir=MANAGER.parent) as directory:
        candidate = Path(directory)/MANAGER.name
        publish(candidate, binary, 0o755)
        require(file_sha(candidate) == p["manager"], "manager candidate mismatch")
        check_manager(p, inputs)
        os.replace(candidate, MANAGER)
        fd = os.open(MANAGER.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)


def apply(p, binary):
    if p["action"] in ("check-role", "prepare-role"):
        return prepare_role(p, binary)
    require(p["action"] in ("inspect","enroll"), "invalid bootstrap action")
    dirs = (STATE, TRUST, MANAGER.parent)
    for d in dirs:
        for parent in reversed((d, *d.parents)):
            if not absent(parent):
                trusted(parent, True)
    issuer = ("-----BEGIN PUBLIC KEY-----\n" + ISSUER + "\n-----END PUBLIC KEY-----\n").encode()
    inputs = {TRUST/"machine-id": (p["machine"]+"\n").encode(), TRUST/"fleet.pem": issuer}
    check_manager(p, inputs)
    if p["action"] == "inspect":
        return "verified"
    for d in dirs:
        if absent(d):
            d.mkdir(mode=0o755)
            d.chmod(0o755)
        trusted(d, True)
    for path, data in inputs.items():
        publish(path, data, 0o644)
    if p["predecessor"] == "absent":
        check_manager(p, inputs)
        publish(MANAGER, binary, 0o755)
    else:
        replace_manager(p,binary,inputs)
    require(file_sha(MANAGER) == p["manager"] and all(path.read_bytes() == value for path,value in inputs.items()),
            "host enrollment readback failed")
    return "enrolled"



def show_unit(unit):
    text = subprocess.check_output(["systemctl", "show", "--no-pager", "--property=ActiveState,MainPID,"
                                    "LoadState,UnitFileState,FragmentPath,DropInPaths,MemoryMax,Job", unit.name],
                                   timeout=15, text=True)
    return dict(s.split("=",1) for s in text.splitlines() if "=" in s)


def no_receiver(unit):
    state = show_unit(unit)
    require(state["ActiveState"] == "inactive" and state["MainPID"] == "0" and not state.get("Job") and
            state["LoadState"] in ("not-found", "loaded") and state.get("UnitFileState", "") in ("", "disabled") and
            state.get("FragmentPath", "") in ("", str(unit)) and
            state.get("DropInPaths","") in ("", str(unit)+".d/budget.conf"), "unexpected unit or receiver")
    return state


def account(name):
    try:
        entry = pwd.getpwnam(name)
    except KeyError:
        return None
    group = grp.getgrnam(name)
    require(0 < entry.pw_uid and entry.pw_gid == group.gr_gid > 0 and
            entry.pw_shell == "/usr/sbin/nologin" and entry.pw_dir == "/" and
            not group.gr_mem and os.getgrouplist(name, group.gr_gid) == [group.gr_gid],
            "unexpected role account")
    return group.gr_gid


def prepare_role(p, service):
    # This task has no launch operation. All paths derive from one of the
    # two schema-defined roles. A pre-existing unmanaged account is foreign.
    role = p["role"]
    name = "fugue-"+role
    directory = STATE/role
    managed = TRUST/(role+".stage")
    unit = Path("/etc/systemd/system")/("fugue-host-"+role+".service")
    overrides = Path(str(unit)+".d")
    ceiling = ("[Service]\nMemoryMax="+str(p["budget"])+"\n").encode()
    marker = (sha(service)+" "+sha(ceiling)+" "+p["machine"]+"\n").encode()
    for d in (TRUST, STATE, MANAGER.parent, unit.parent):
        for parent in (d,*d.parents):
            trusted(parent, True)
    for f in (TRUST/"machine-id", TRUST/"fleet.pem", MANAGER):
        trusted(f, False)
    require((TRUST/"machine-id").read_text() == p["machine"]+"\n" and
            (TRUST/"fleet.pem").read_text() == "-----BEGIN PUBLIC KEY-----\n"+ISSUER+"\n-----END PUBLIC KEY-----\n"
            and file_sha(MANAGER) == p["predecessor"], "installed manager or trust differs")
    require(absent(STATE/"cluster.fenced") and absent(directory/"selected") and absent(directory/"handoff.json")
            and absent(directory/"generations"), "role already assigned or in handoff")
    require("memory" in Path("/sys/fs/cgroup/cgroup.controllers").read_text().split() and
            shutil.which("systemd-sysusers") and Path("/usr/sbin/nologin").is_file(), "unsupported host")
    expected = {unit:service, overrides/"budget.conf":ceiling, directory/"incoming"/"budget.conf":ceiling}
    if absent(managed):
        require(absent(unit) and absent(overrides) and absent(directory) and account(name) is None,
                "foreign service, user or directory")
        try:
            grp.getgrnam(name)
        except KeyError:
            pass
        else:
            raise ValueError("foreign group")
    else:
        trusted(managed, False)
        require(managed.read_bytes() == marker, "different preparation in progress")
    for d in (directory, directory/"incoming", overrides):
        if not absent(d):
            trusted(d, True)
    if not absent(overrides):
        require(set(overrides.iterdir()) <= {overrides/"budget.conf"}, "unknown unit overrides")
    for f, data in expected.items():
        if not absent(f):
            trusted(f, False)
            require(f.read_bytes() == data, "existing host input differs")
    no_receiver(unit)
    fresh(p)
    if p["action"] == "check-role":
        return "role-verified"
    publish(managed, marker, 0o644)
    if account(name) is None:
        subprocess.run(["systemd-sysusers", "--inline", "u "+name+" - - / /usr/sbin/nologin"],
                       check=True, timeout=30, stdout=subprocess.DEVNULL)
    gid = account(name)
    require(gid, "missing locked service account")
    for d,group,mode in ((directory,gid,0o750), (directory/"incoming",0,0o700), (overrides,0,0o755)):
        d.mkdir(mode=mode, exist_ok=True)
        trusted(d, True)
        os.chown(d,0,group)
        d.chmod(mode)
    for f, data in expected.items():
        publish(f,data,0o600 if f.parent == directory/"incoming" else 0o644)
    subprocess.run(["systemctl","daemon-reload"],check=True,timeout=45)
    st = no_receiver(unit)
    require(st["FragmentPath"]==str(unit) and st["UnitFileState"]=="disabled" and
            st["MemoryMax"]==str(p["budget"]) and st["DropInPaths"]==str(overrides/"budget.conf") and
            all(f.read_bytes()==data for f,data in expected.items()), "unit readback differs")
    return "role-prepared"


def private_endpoint(addr):
    ip = ipaddress.ip_address(addr)
    require(str(ip) == addr and "%" not in addr and
            any(ip in ipaddress.ip_network(n) for n in
                ("10.0.0.0/8","172.16.0.0/12","192.168.0.0/16","100.64.0.0/10","fc00::/7")),
            "expected explicit private endpoint")
    return ip


def check_pair(p):
    pair = p["pair"]
    expected = {"group", "generation", "sender", "receiver", "sender_ip", "receiver_ip", "port"}
    require(set(pair) == expected and type(pair["generation"]) is int and 0 < pair["generation"] < 2**63 and
            type(pair["port"]) is int and 1024 <= pair["port"] <= 65535, "invalid gateway endpoints")
    require(all(re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}", pair[k]) for k in ("sender","receiver","group"))
            and p["node"] in (pair["sender"], pair["receiver"]) and pair["sender"] != pair["receiver"],
            "different gateway scope")
    require(pair["sender_ip"] != pair["receiver_ip"], "endpoints must be distinct")
    for addr in (pair["sender_ip"], pair["receiver_ip"]):
        private_endpoint(addr)
    keys = set("action boot expires head issued machine node pair schema updater".split())
    if p["action"] == "bind-peer":
        keys.update(("local","peer","projection"))
        require(all(re.fullmatch("[a-f0-9]{64}", p[k]) for k in ("local","projection")) and
                len(p["peer"]) < 1400, "missing local or peer identity")
    else:
        require(p["action"] == "create-identity","invalid gateway operation")
    require(set(p) == keys and re.fullmatch("[a-f0-9]{40}",p["head"]) and
            p["schema"] == "fugue.edge-gateway-command/v1", "invalid gateway statement")


def tls(*args, data=None):
    return subprocess.run(["openssl", *args], input=data, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                          timeout=10, check=True).stdout


def pair_scope(p):
    pair = p["pair"]
    role = "sender" if p["node"] == pair["sender"] else "receiver"
    addresses = subprocess.run(["ip","-j","address","show","up"], capture_output=True, check=True, timeout=10)
    require(any(info["local"] == pair[role+"_ip"] for item in json.loads(addresses.stdout)
                for info in item.get("addr_info",[]) if info.get("scope") == "global"), "local interface changed")
    auth = Path("/etc/fugue/edge-node.env")
    trusted(auth.parent, True)
    trusted(auth, False)
    facts = {}
    for line in auth.read_text().splitlines():
        key, _, value = line.partition("=")
        if key in ("FUGUE_EDGE_ID", "FUGUE_EDGE_GROUP_ID"):
            require(key not in facts,"ambiguous edge credentials")
            facts[key] = value
    require(facts == {"FUGUE_EDGE_ID": p["node"], "FUGUE_EDGE_GROUP_ID": pair["group"]},
            "gateway requires this node's managed Edge group")
    require(absent(STATE/"cluster.fenced"), "cluster ownership changed")
    if role == "sender":
        trusted(TRUST, True)
        for f in (TRUST/"machine-id", TRUST/"fleet.pem", MANAGER):
            trusted(f, False)
        require((TRUST/"machine-id").read_text() == p["machine"]+"\n" and
                (TRUST/"fleet.pem").read_text() == "-----BEGIN PUBLIC KEY-----\n"+ISSUER+"\n-----END PUBLIC KEY-----\n",
                "dedicated host is not enrolled by this issuer")
    return role


def identity_files(home, name, role, create):
    keypair = home/"identity.pem"
    if create and absent(keypair):
        key = tls("genpkey","-algorithm","ed25519")
        usage = "clientAuth" if role == "sender" else "serverAuth"
        cert = tls("req","-new","-x509","-days","90","-key","/dev/stdin","-subj","/CN="+name,
                   "-addext","subjectAltName=DNS:"+name,"-addext","basicConstraints=critical,CA:FALSE",
                   "-addext","keyUsage=critical,digitalSignature","-addext","extendedKeyUsage="+usage,data=key)
        publish(keypair,cert+key,0o400)
    info = trusted(keypair, False)
    require(stat.S_IMODE(info.st_mode) == 0o400 and info.st_size < 8192, "invalid gateway identity")
    pem = keypair.read_bytes()
    require(tls("x509","-pubkey","-noout",data=pem) == tls("pkey","-pubout",data=pem),
            "private key did not match gateway identity")
    tls("x509","-checkend","0","-noout",data=pem)
    cert = tls("x509","-outform","DER",data=pem)
    names = tls("x509","-noout","-ext","subjectAltName",data=pem)
    require(names.splitlines()[-1].strip()==("DNS:"+name).encode(),"different gateway identity")
    result = {"certificate":base64.b64encode(cert).decode(), "local":sha(cert)}
    if role == "receiver":
        seed = home/"route-signing.seed"
        if create and absent(seed):
            publish(seed,os.urandom(32),0o400)
        info = trusted(seed,False)
        require(stat.S_IMODE(info.st_mode) == 0o400 and info.st_size == 32, "invalid route signer")
        # RFC 8410 PKCS#8 wrapper for the Ed25519 seed consumed by the Worker.
        key = bytes.fromhex("302e020100300506032b657004220420") + seed.read_bytes()
        public = tls("pkey","-inform","DER","-pubout","-outform","DER",data=key)
        require(public.startswith(bytes.fromhex("302a300506032b6570032100")) and len(public)==44, "invalid signer")
        result["projection"] = public[-32:].hex()
    return result


def gateway(p, work):
    role = pair_scope(p)
    pair = p["pair"]
    other = "receiver" if role == "sender" else "sender"
    raw = json.dumps(pair,sort_keys=True,separators=(",",":")).encode()
    stamp = sha(raw)
    names = {side:side+"."+stamp[:32]+".edge.invalid" for side in ("sender","receiver")}
    root = Path("/etc/fugue-gateway")
    home = root/stamp
    create = p["action"] == "create-identity"
    fresh(p)
    for path in (root,home):
        trusted(path.parent,True)
        if create and absent(path):
            path.mkdir(mode=0o700)
        require(stat.S_IMODE(trusted(path,True).st_mode)==0o700, "unsafe gateway directory")
    result = identity_files(home,names[role],role,create)
    result.update(pair=stamp,role=role,state="identity-ready")
    if create:
        return result
    require(p["local"] == result["local"] and p["projection"]==result.get("projection",p["projection"]),
            "local gateway predecessor changed")
    der = base64.b64decode(p["peer"],validate=True)
    cert = tls("x509","-inform","DER","-outform","PEM",data=der)
    require(tls("x509","-outform","DER",data=cert)==der and
            tls("x509","-noout","-ext","subjectAltName",data=cert).splitlines()[-1].strip() ==
            ("DNS:"+names[other]).encode(), "wrong peer identity")
    peer = work/"peer.pem"
    peer.write_bytes(cert)
    purpose = "sslserver" if role=="sender" else "sslclient"
    tls("verify","-trusted",str(peer),"-check_ss_sig","-purpose",purpose,str(peer))
    address = pair["receiver_ip"]
    if ":" in address:
        address = "["+address+"]"
    cfg = dict(role=role, group=pair["group"], node=p["node"], peer=pair[other], peer_san=names[other],
               route_host=names["receiver"], address=address+":"+str(pair["port"]))
    fresh(p)
    publish(home/"ca.pem",cert,0o400)
    if role == "sender":
        publish(home/"projection.pub",bytes.fromhex(p["projection"]),0o400)
    # The complete config is the commit point. It cannot be replaced, even
    # after an ambiguous response. No process watches or starts from here.
    publish(home/"gateway.json",json.dumps(cfg,sort_keys=True,separators=(",",":")).encode(),0o400)
    result.update(state="peer-bound",peer=sha(der),configuration=file_sha(home/"gateway.json"))
    return result



def main():
    require(os.geteuid() == 0, "requires root updater")
    if sys.argv[1:] == ["report-selection"]:
        print(selection_labels())
        return
    node, desired, kind, text, signature = sys.argv[1:]
    with tempfile.TemporaryDirectory(dir="/var/tmp") as tmp:
        work = Path(tmp)
        p = verify(node, Path(desired), kind, text, signature, work)
        if kind in ("pair-edge-gateway","operate-edge-host"):
            result = gateway(p,work) if kind=="pair-edge-gateway" else {"result":run_operation(p),"action":p["action"]}
            result.update(machine=p["machine"],boot=p["boot"],head=p["head"],statement=sha(base64.b64decode(text)))
            print(json.dumps(result, separators=(",",":")))
            return
        archive = work/"package.tar.gz"
        download(p, archive)
        state = apply(p, package_input(p, archive))
        print(json.dumps({"state": state, "boot": p["boot"], "machine": p["machine"],
                          "head": p["head"], "manager": p["manager"], "manifest": p["manifest"],
                          "statement": sha(base64.b64decode(text))}, separators=(",", ":")))


if __name__ == "__main__":
    main()
