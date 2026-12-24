"""Cold host handoff. A fence receipt precedes the reboot, never proves it."""
import fcntl
import contextlib
import hashlib
import re
import socket
import struct


def check_exit_proof(proof, now):
    digests = "agent configuration coverage management mounts predecessor report ssh workloads".split()
    timestamps = "observed selection_gone dns_expires advertisement_expires".split()
    if (set(proof) != set(digests+timestamps) or
            any(not re.fullmatch("[0-9a-f]{64}",proof[k]) for k in digests) or
            any(type(proof[k]) is not int for k in timestamps) or
            not now-120 < proof["observed"] <= now or
            not 0 < proof["selection_gone"] <= proof["dns_expires"] <= proof["observed"] or
            not 0 < proof["advertisement_expires"] <= proof["observed"]):
        raise ValueError("invalid or stale withdrawal evidence")


def match_exit(proof, facts):
    check_exit_proof(proof, facts["at"])
    status = facts["observed"]
    live = status["live"]
    if (facts["blocked"] or status["state"] != "unassigned" or live["current"]["engine"] != "off" or
            live["current"]["generation"] or live.get("vacant") or live.get("started") or live.get("invocation")):
        raise ValueError("host no longer unassigned")
    ssh = facts["ssh"]
    if not ssh["routes"] and (ssh["digest"] or ssh["copies"]):
        raise ValueError("ambiguous SSH coverage")
    expected = dict(agent=facts["agent"]["identity"], configuration=facts["staged"]["configuration"],
                    management=facts["management"], mounts=facts["runtime"]["mounts"],
                    workloads=facts["runtime"]["workloads"], predecessor=status["digest"],
                    ssh=ssh["digest"] if ssh["routes"] else hashlib.sha256(b"[]").hexdigest())
    if any(proof[k]!=v for k,v in expected.items()):
        raise ValueError("changed host or SSH projection")
    if (set(facts["activity"])!={"requests","ssh","quic","tcp"} or
            set(facts["flows"])!={"ssh","tcp","quic_mappings"} or
            any(type(n) is not int or n!=0 for n in facts["activity"].values()) or
            facts["flows"]["ssh"]!=0 or facts["flows"]["tcp"]!=0):
        raise ValueError("host has active flows")


@contextlib.contextmanager
def exclusive_owner():
    lock = STATE/"ownership.lock"
    trusted(lock, False)
    fd = os.open(lock, os.O_RDWR|os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX|fcntl.LOCK_NB)
        require(os.path.samestat(os.fstat(fd),lock.lstat()), "changed execution lock")
        yield
    finally:
        os.close(fd)


def agent_inputs(dropin):
    fields=service_properties("k3s-agent.service", ("FragmentPath","DropInPaths","UnitFileState","NeedDaemonReload"))
    require(fields["UnitFileState"]=="enabled" and fields["NeedDaemonReload"]=="no", "unstable agent definition")
    paths = [Path("/usr/local/bin/k3s"), Path(fields["FragmentPath"]),
             *[Path(s) for s in fields["DropInPaths"].split() if s!=str(dropin)]]
    for p in paths:
        trusted(p,False)
    return sha(json.dumps([(str(p),file_sha(p)) for p in paths]).encode())


def require_boot_unit(name, pid=None):
    fields = ("ActiveState", "UnitFileState", "NeedDaemonReload")
    if pid is not None:
        fields += ("MainPID",)
    unit = service_properties(name, fields)
    require(unit["ActiveState"] == "active" and unit["UnitFileState"] == "enabled" and
            unit["NeedDaemonReload"] == "no", "missing persistent management path")
    if pid is not None:
        require(unit["MainPID"] == pid, "tunnel owner changed")


def verify_boot_route(address):
    route, = json.loads(inspect_command("ip", "-json", "route", "get", str(ipaddress.ip_address(address))))
    dev = route["dev"]
    require(re.fullmatch(r"[A-Za-z0-9_.-]{1,15}", dev) and dev not in (".", ".."), "ambiguous route")
    interface = Path("/sys/class/net")/dev
    if (interface/"device").exists():
        return route
    # A tunnel is acceptable only if a persistent host service owns it.
    # A pod, anonymous helper or interface left by CNI cannot establish this.
    require((interface/"tun_flags").is_file(), "unknown bootstrap link")
    owners = set()
    for fd in Path("/proc").glob("[0-9]*/fdinfo/*"):
        try:
            if "iff:\t"+dev not in fd.read_text().splitlines():
                continue
            proc = fd.parents[1]
            membership = (proc/"cgroup").read_text().splitlines()
        except (FileNotFoundError, ProcessLookupError):
            continue
        paths = [v.split(":",2)[2] for v in membership if v.startswith(("0::","1:name=systemd:"))]
        path, = paths
        match = re.fullmatch(r"/system\.slice/([A-Za-z0-9][A-Za-z0-9._@-]*\.service)", path)
        require(match, "non-system tunnel owner")
        owners.add((match.group(1), proc.name))
    owner, = owners
    require_boot_unit(*owner)
    return route


def ensure_independent_boot(inputs):
    require_boot_unit("fugue-node-updater.timer")
    gateway = STATE/"edge"/"generations"/str(inputs["generation"])/"authority/gateway/gateway.json"
    peer = json.loads(local_value(gateway, 4096))["address"].rsplit(":",1)[0].strip("[]")
    for address in (inputs["core_ip"], peer):
        verify_boot_route(address)
    for name in ("netfilter-persistent.service", "nftables.service"):
        fields = service_properties(name, ("LoadState", "UnitFileState"))
        require(fields["LoadState"] == "not-found" or
                fields["UnitFileState"] in ("disabled", "masked"), "unchecked boot rules")
    require(absent(STATE/"dns"/"selected"), "DNS needs separate handoff")


def cold_absence():
    for name in ("k3s-agent","k3s","containerd","docker"):
        attrs=service_properties(name+".service",("MainPID","ActiveState"))
        require(attrs["MainPID"]=="0" and attrs["ActiveState"]=="inactive", "runtime still active")
    for path in Path("/proc").glob("[0-9]*/comm"):
        try:
            proc=path.read_text().strip()
        except (FileNotFoundError,ProcessLookupError):
            continue
        require(not proc.startswith(("k3s","containerd","kubelet","kube-proxy","flanneld")), "runtime process present")
    require(not any(p.name=="cni0" or p.name.startswith("flannel") for p in Path("/sys/class/net").iterdir()),
            "cluster link present")
    require(not any(x in Path("/proc/self/mountinfo").read_text() for x in ("/var/lib/kubelet/","/run/k3s/")),
            "runtime mounts present")
    for tool in ("iptables-save","ip6tables-save"):
        rules=inspect_command(tool)
        require(not re.search(r"(?:KUBE-|CNI-|FLANNEL-|KUBE-ROUTER)", rules), "cluster packet rule present")


def read_listener_activity(sock, pid, uid, invocation):
    peer = sock.getsockopt(socket.SOL_SOCKET, socket.SO_PEERCRED, struct.calcsize("3i"))
    process, owner, _ = struct.unpack("3i", peer)
    require((process, owner) == (pid, uid), "different listener reporter")
    with sock.makefile("rb") as stream:
        raw = stream.readline(1025)
    require(raw.endswith(b"\n") and len(raw) <= 1024, "incomplete activity")
    data = json.loads(raw)
    counters = {"tcp", "quic", "requests"}
    require(set(data) == counters | {"invocation", "draining"} and data["invocation"] == invocation
            and type(data["draining"]) is bool and all(type(data[k]) is int and data[k] >= 0 for k in counters),
            "invalid listener activity")
    return data


def listener_activity(live):
    unit = service_properties("fugue-host-edge.service", ("MainPID", "InvocationID", "ActiveState"))
    require(unit["InvocationID"] == live["invocation"] and unit["ActiveState"] == "active" and
            int(unit["MainPID"]) > 0, "changed listener invocation")
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
        sock.settimeout(3)
        sock.connect("/run/fugue-host-edge/traffic.sock")
        return read_listener_activity(sock, int(unit["MainPID"]), pwd.getpwnam("fugue-edge").pw_uid, live["invocation"])


def cluster_transition(p, observe):
    # The manager takes the same exclusive lease for each observation.
    # Enclose activity collection between two independent ownership reads.
    request = json.dumps(observe).encode()
    status = json.loads(controller("fleet", data=request))
    proof = guarded_transition(p, status)
    if "activity" in proof:
        current = json.loads(controller("fleet", data=request))
        require(current == status, "listener changed during activity read")
    return proof


def enrolled_manager(record, fence):
    # Only the API-rendered, root-installed updater can describe a successor.
    # Never edit the original guard or read enrollment from a task.
    return FENCE_MANAGERS.get(fence, record["manager"])


def guarded_transition(p, status):
    fence=STATE/"cluster.fenced"
    dropin=Path("/etc/systemd/system/k3s-agent.service.d/95-fugue-host-fence.conf")
    guard=b"[Unit]\nConditionPathExists=!/var/lib/fugue-host/cluster.fenced\n"
    action=p["action"]
    if action=="fence-cluster":
        with exclusive_owner():
            require(absent(fence) and absent(STATE/"edge/selected") and absent(STATE/"edge/handoff.json"),
                    "ambiguous predecessor")
            ensure_independent_boot(p["inputs"])
            facts=exit_inventory(p,status)
            match_exit(p["exit"],facts)
            if absent(dropin.parent):
                dropin.parent.mkdir(mode=0o755)
            trusted(dropin.parent,True)
            definition=agent_inputs(dropin)
            record=dict(schema="fugue.cluster-fence/v1",task=operation_id(),machine=p["machine"],boot=p["boot"],updater=p["updater"],
                        node=p["node"],head=p["head"],manager=p["manager"],definition=definition,
                        staged=facts["staged"],inputs=p["inputs"],exit=p["exit"])
            fresh(p)
            check_exit_proof(p["exit"], int(time.time()))
            publish(dropin,guard,0o644)
            inspect_command("systemctl","daemon-reload")
            require(str(dropin) in service_properties("k3s-agent.service",("DropInPaths",))["DropInPaths"].split()
                    and definition==agent_inputs(dropin), "execution guard not loaded")
            check_exit_proof(p["exit"], int(time.time()))
            publish(fence,json.dumps(record,sort_keys=True,separators=(",",":")).encode(),0o600)
            return dict(state="fenced",fence=file_sha(fence),previous_boot=p["boot"],observed=status,
                        report=p["exit"]["report"])
    with exclusive_owner():
        raw=local_value(fence,16384)
        record=json.loads(raw)
        require(sha(raw)==p["fence"] and record["schema"]=="fugue.cluster-fence/v1" and
                all(record[k]==p[k] for k in ("machine","updater","node")) and
                enrolled_manager(record, p["fence"]) == p["manager"] and
                local_value(dropin)==guard and record["definition"]==agent_inputs(dropin),
                "different execution guard or retained cluster")
        live=status["live"]
        require(live["boot"]==p["boot"] and live["machine"]==p["machine"],"unexpected management identity")
        fresh(p)
        cold=p["boot"]!=record["boot"]
        if cold:
            cold_absence()
        proof=dict(state="isolated" if cold else "restart_unconfirmed", observed=status, fence=p["fence"],
                   previous_boot=record["boot"], head=record["head"], report=record["exit"]["report"])
        if action=="inspect-fence":
            if cold and live["current"]["engine"] == "off":
                require(bootstrap_ready(record["inputs"]) == record["exit"]["management"], "lost management path")
                require(staged_selection(record["inputs"]) == record["staged"], "generation changed after reboot")
                ensure_independent_boot(record["inputs"])
                # No kube-proxy, cached routes or pre-reboot path can
                # attest the independent peer on this boot.
                with tempfile.TemporaryDirectory(dir=STATE/"edge") as tmp:
                    proof["cold"] = cold_check(record["inputs"]["generation"], Path(tmp))
            elif cold:
                proof["activity"] = listener_activity(live)
            return proof
        require(action=="return-cluster" and live["current"]["engine"]=="off" and
                not live["invocation"] and not live["started"] and not live.get("vacant") and
                status["state"] in ("unassigned","restored") and absent(STATE/"dns"/"selected"),
                "host listeners not released")
        if not cold:
            require(service_properties("k3s-agent.service",("ActiveState",))["ActiveState"]=="active",
                    "unknown same-boot runtime")
        require(bootstrap_ready(record["inputs"])==record["exit"]["management"],"lost management path")
        fresh(p)
        retained=STATE/("retired-"+p["fence"])
        require(absent(retained), "already restored")
        os.rename(fence,retained)
        fd=os.open(STATE,os.O_DIRECTORY|os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
        if cold:
            inspect_command("systemctl","start","--no-block","k3s-agent.service")
        return dict(proof,state="restore_requested")
