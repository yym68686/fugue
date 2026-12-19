"""Edge operation adapter, embedded alongside the updater's enrollment verifier."""
import contextlib
from urllib.parse import urlsplit


def check_operation(p):
    action = p["action"]
    keys = set("action boot expires head issued machine manager node role schema updater".split())
    require(p["role"] in ("edge", "dns") and p["schema"] == "fugue.edge-host-operation/v1" and
            re.fullmatch("[a-f0-9]{40}", p["head"]) and re.fullmatch("[a-f0-9]{64}", p["manager"]),
            "invalid host selection")
    if action == "fence-cluster":
        keys.add("exit")
        require(p["role"] == "edge","only an Edge can fence the cluster")
        check_exit_proof(p["exit"], int(time.time()))
    elif action in ("inspect-fence", "return-cluster"):
        keys.add("fence")
        require(p["role"] == "edge" and re.fullmatch("[0-9a-f]{64}", p["fence"]), "invalid fence")
    elif action in ("stage", "plan", "apply", "resolve"):
        keys.add("command")
        cmd = json.loads(base64.b64decode(p["command"], validate=True))
        require(all(cmd[k] == p[k] for k in ("machine","role","action")), "different signed operation")
    else:
        require(action in ("observe", "maintain") or (action in ("inspect-inputs", "inspect-exit") and p["role"] == "edge"), "unknown host action")
    if p["role"] == "edge" and action in ("inspect-inputs", "inspect-exit", "fence-cluster", "stage"):
        keys.add("inputs")
        cfg = p["inputs"]
        optional = set()
        if "platform" in cfg:
            optional.add("platform")
            tls = cfg["platform"]
            require(set(tls) == {"source", "certificate"} and re.fullmatch("[0-9a-f]{64}",tls["certificate"]) and
                    (tls["source"] == "selected" or re.fullmatch("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}",tls["source"])),
                    "invalid local TLS reference")
        require(set(cfg) - optional == set("core_ip listen gateway group generation engine repository revision manifest archive arch".split())
                and re.fullmatch("[0-9a-f]{64}", cfg["gateway"]) and cfg["engine"] in ("worker","haproxy")
                and type(cfg["generation"]) is int and cfg["generation"] > 0, "malformed projection")
        check_source(cfg)
        for name in ("listen","core_ip"):
            address = ipaddress.ip_address(cfg[name])
            require(str(address) == cfg[name] and "%" not in cfg[name] and not address.is_loopback and
                    not address.is_multicast and not address.is_unspecified and not address.is_link_local,
                    "unusable bootstrap address")
        require(cfg["core_ip"] != cfg["listen"], "self bootstrap")
        if action == "stage":
            r = cmd["release"]
            require(r["withdrawal"] == "" and r["boot"] == p["boot"] and
                    all(r[k] == cfg[k] for k in ("engine","revision","generation","manifest")),
                    "different stage")
    require(set(p) == keys, "unexpected operation input")


def controller(*args, data=None):
    # The manager receives no updater token, environment overrides, or shell.
    return subprocess.run([str(MANAGER),*args], input=data, timeout=180, check=True, capture_output=True,
                          env={"PATH":"/usr/sbin:/usr/bin:/sbin:/bin"}).stdout


def local_value(path, limit=1<<20):
    entry = trusted(path,False)
    require(0 < entry.st_size <= limit, "invalid local projection")
    return path.read_bytes()


def active_worker(group, uid):
    # A standby may mount the same Secret. Match the current activation
    # and the process binding, not merely a volume name or a certificate.
    require(re.fullmatch("[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}",group), "invalid Edge group")
    base = Path("/var/lib/fugue/edge-owned")/group/"front"
    for d in (*reversed(base.parents),base):
        trusted(d,True)
    state = json.loads(local_value(base/"activation.json"))
    journal = json.loads(local_value(base/"activation.json.worker-bindings"))
    selected = dict(Slot=state["active_slot"], BundleGeneration=state["bundle_generation"],
                    WorkerSourceCommit=state["worker_source_commit"], WorkerImageDigest=state["worker_image_digest"])
    matches = [j for j in journal["journals"] if j["candidate"] == selected and
               j["expected"]["generation"]+1 == state["generation"]]
    require(state["edge_group_id"] == group and len(matches) == 1 and
            matches[0]["candidate_worker_uid"] == uid, "TLS source is not the selected Worker")
    return state


def worker_tls(group, uid):
    before = active_worker(group,uid)
    volume = Path("/var/lib/kubelet/pods")/uid/"volumes/kubernetes.io~secret/caddy-static-tls"
    for d in reversed(volume.parents):
        trusted(d,True)
    # Kubelet uses a root-owned sticky tmpfs with symlinks. Pin one
    # timestamp directory; never follow either per-file symlink.
    st = volume.lstat()
    require(stat.S_ISDIR(st.st_mode) and st.st_uid == 0 and
            (not st.st_mode & 0o022 or st.st_mode & stat.S_ISVTX) and
            st.st_dev != volume.parent.stat().st_dev and
            subprocess.check_output(["findmnt","-n","-o","FSTYPE","--mountpoint",str(volume)],
                                    timeout=10).strip() == b"tmpfs", "untrusted TLS projection")
    link = volume/"..data"
    target = os.readlink(link)
    require(link.lstat().st_uid == 0 and re.fullmatch(r"\.\.[0-9][-0-9_.]*",target),"untrusted TLS revision")
    revision = volume/target
    require(trusted(revision,True).st_dev == st.st_dev, "different TLS volume")
    parts = []
    for f in (revision/"tls.crt",revision/"tls.key"):
        entry = trusted(f,False)
        require(entry.st_dev == st.st_dev and entry.st_nlink == 1, "linked TLS file")
        parts.append(local_value(f).strip()+b"\n")
    require(os.readlink(link) == target and before == active_worker(group,uid), "TLS source changed")
    return b"".join(parts)


def platform_identity(cfg):
    ref = cfg["platform"]
    if ref["source"] == "selected":
        home = STATE/"edge"
        name = os.readlink(home/"selected")
        require(re.fullmatch("generations/[1-9][0-9]*",name),"invalid TLS predecessor")
        for d in (home/"generations", home/name, home/name/"authority"):
            trusted(d,True)
        data = local_value(home/name/"authority/platform.pem")
        require(os.readlink(home/"selected") == name,"changed TLS predecessor")
    else:
        data = worker_tls(cfg["group"],ref["source"])
    require(len(data) <= 1 << 20 and sha(tls("x509","-outform","DER",data=data)) == ref["certificate"],
            "platform TLS fingerprint mismatch")
    require(tls("x509","-noout","-pubkey",data=data) == tls("pkey","-pubout","-passin","pass:",data=data),
            "platform TLS key mismatch")
    tls("x509","-noout","-checkend","0",data=data)
    return data


def owned_inputs(p, tmp):
    cfg = p["inputs"]
    endpoint = os.environ["FUGUE_API_BASE"].rstrip("/")
    url = urlsplit(endpoint)
    require(url.scheme=="https" and url.hostname and re.fullmatch("[a-z0-9][a-z0-9.-]*", url.hostname)
            and not url.username and not url.password
            and not url.query and not url.path and not url.fragment, "expected registered TLS origin")
    pair = Path("/etc/fugue-gateway")/cfg["gateway"]
    for d in (pair.parent, pair, Path("/etc/fugue")):
        trusted(d,True)
    auth = local_value(Path("/etc/fugue/edge-node.env")).decode()
    fields = {}
    for line in auth.splitlines():
        k, _, value = line.partition("=")
        if k in ("FUGUE_EDGE_TOKEN","FUGUE_EDGE_ID","FUGUE_EDGE_GROUP_ID","FUGUE_EDGE_WORKLOAD_MODE"):
            require(k not in fields and value, "ambiguous Edge credential")
            fields[k] = value
    require(fields.get("FUGUE_EDGE_WORKLOAD_MODE") in ("static","dynamic"), "unknown workload mode")
    require(fields["FUGUE_EDGE_ID"]==p["node"] and fields["FUGUE_EDGE_GROUP_ID"]==cfg["group"],
            "changed Edge identity")
    local = json.loads(subprocess.check_output(["ip","-j","address","show","up"],timeout=10))
    addresses = {i["local"] for row in local for i in row.get("addr_info",[]) if i.get("scope")=="global"}
    require(cfg["listen"] in addresses and cfg["core_ip"] not in addresses,"nonlocal listener or recursive control origin")
    settings = local_value(pair/"gateway.json",4096)
    g = json.loads(settings)
    require(g["role"]=="sender" and g["node"]==p["node"] and g["group"]==cfg["group"] and
            g["route_host"]==g["peer_san"]=="receiver."+cfg["gateway"][:32]+".edge.invalid",
            "unexpected gateway authority")
    host,sep,port = g["address"].rpartition(":")
    ip = ipaddress.ip_address(host.strip("[]"))
    require(sep and 1024<=int(port)<=65535 and str(ip) not in addresses, "missing distinct route bootstrap")
    dest = STATE/"edge"
    authority = str(dest/"selected/authority")
    state = "/var/lib/fugue-host-edge"
    listener = cfg["listen"]
    if ":" in listener:
        listener = "["+listener+"]"
    env = dict(FUGUE_API_URL=endpoint, FUGUE_EDGE_TOKEN=fields["FUGUE_EDGE_TOKEN"],
               FUGUE_EDGE_WORKLOAD_MODE=fields["FUGUE_EDGE_WORKLOAD_MODE"],
               FUGUE_EDGE_CORE_BOOTSTRAP_IP=cfg["core_ip"],FUGUE_EDGE_CORE_BOOTSTRAP_CA_FILE=authority+"/core.pem",
               FUGUE_EDGE_ROUTE_BUNDLE_URL="https://"+g["route_host"]+":"+port+"/v1/edge/routes",
               FUGUE_EDGE_ROUTE_BUNDLE_BOOTSTRAP_IP=str(ip),
               FUGUE_EDGE_ROUTE_BUNDLE_BOOTSTRAP_CA_FILE=authority+"/gateway/ca.pem",
               FUGUE_EDGE_ROUTE_BUNDLE_VERIFIER_KEYRING_FILE=authority+"/gateway/projection.pub",
               FUGUE_EDGE_SERVICE_GATEWAY_DIR=authority+"/gateway",
               FUGUE_EDGE_GATEWAY_SHA256=sha(settings),
               FUGUE_EDGE_ROUTES_CACHE_PATH=state+"/routes.json", FUGUE_EDGE_AUTONOMY_WAL_PATH=state+"/autonomy.wal",
               FUGUE_EDGE_REQUEST_BODY_BUFFER_PATH=state+"/uploads", FUGUE_EDGE_ASSET_CACHE_PATH=state+"/http",
               FUGUE_HOST_ENGINE="serve-"+cfg["engine"],FUGUE_HOST_LISTEN=listener+":443",
               FUGUE_EDGE_CADDY_HTTP_LISTEN_ADDR=listener+":80")
    require(all(re.fullmatch("[!-~]+",v) and not any(ch in v for ch in "'\"\\") for v in env.values()),
            "invalid launch environment")
    identity = dict(edge_id=p["node"],edge_group_id=cfg["group"],slot="a",release_epoch=cfg["revision"],
                    instance_uid="host-"+sha((p["machine"]+":"+str(cfg["generation"])).encode())[:32])
    for d in ("identity","authority","authority/gateway"):
        (tmp/d).mkdir(mode=0o700)
    for name,value in identity.items():
        publish(tmp/"identity"/name,value.encode(),0o600)
    for name in ("ca.pem","identity.pem","gateway.json","projection.pub"):
        publish(tmp/"authority/gateway"/name,local_value(pair/name),0o600)
    if "platform" in cfg:
        publish(tmp/"authority/platform.pem", platform_identity(cfg), 0o600)
    ca = Path("/etc/ssl/certs/ca-certificates.crt")
    publish(tmp/"authority/core.pem",local_value(ca),0o600)
    publish(tmp/"edge.env","".join(k+"="+v+"\n" for k,v in sorted(env.items())).encode(),0o600)
    ceiling = Path("/etc/systemd/system/fugue-host-edge.service.d/budget.conf")
    publish(tmp/"budget.conf",local_value(ceiling),0o600)
    digest = controller("configuration",str(tmp),"edge",cfg["engine"]).decode().strip()
    require(re.fullmatch("[0-9a-f]{64}",digest),"unverified configuration")
    return digest


@contextlib.contextmanager
def private_check_path(generation):
    # A local request for a Service externalIP is DNATed and masqueraded by
    # kube-proxy even with externalTrafficPolicy=Local. Exercise the actual
    # paired route, without admitting a CNI source or changing filter rules.
    if not absent(STATE/"cluster.fenced"):
        yield
        return
    require(absent(STATE/"edge/selected") and absent(STATE/"edge/handoff.json"),
            "cold path requires an unassigned host")
    directory = STATE/"edge/generations"/str(generation)
    for d in (directory, directory/"authority", directory/"authority/gateway"):
        trusted(d, True)
    gateway = json.loads(local_value(directory/"authority/gateway/gateway.json",4096))
    host, port = gateway["address"].rsplit(":", 1)
    peer = private_endpoint(host.strip("[]"))
    require(gateway["role"] == "sender" and str(int(port)) == port and 1024 <= int(port) <= 65535,
            "invalid private check endpoint")
    route = verify_boot_route(str(peer))
    source = private_endpoint(route["prefsrc"])
    uid = pwd.getpwnam("fugue-edge").pw_uid
    require(uid > 0 and peer != source and source.version == peer.version,
            "invalid cold path identity")
    tool = "iptables" if peer.version == 4 else "ip6tables"
    command = (tool, "--wait", "4", "-t", "nat")
    # Do not skip unrelated host NAT policy. Only kube-proxy and local
    # CNI port mappings may own this OUTPUT chain during the handoff.
    current = inspect_command(*command, "-S", "OUTPUT").splitlines()
    for line in current:
        require(line == "-P OUTPUT ACCEPT" or line.endswith(" -j KUBE-SERVICES") or
                line == "-A OUTPUT -m addrtype --dst-type LOCAL -j CNI-HOSTPORT-DNAT",
                "unverified NAT owner on cold path")
    if not any(line.endswith(" -j KUBE-SERVICES") for line in current):
        yield
        return
    # The named service is off. Only its unprivileged UID can match, on
    # this source, interface and peer. Expire in-kernel even on updater loss.
    mark = "fugue-edge-check-" + os.urandom(12).hex()
    end = time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime(time.time()+150))
    rule = ("-o", route["dev"], "-s", str(source), "-d", str(peer), "-p", "tcp", "--dport", port,
            "-m", "owner", "--uid-owner", str(uid), "-m", "time", "--datestop", end,
            "-m", "comment", "--comment", mark, "-j", "RETURN")
    inspect_command(*command, "-I", "OUTPUT", "1", *rule)
    try:
        inspect_command(*command, "-C", "OUTPUT", *rule)
        yield
        saved = inspect_command(tool+"-save", "-c", "-t", "nat")
        hit, = [line for line in saved.splitlines() if mark in line]
        require(re.match(r"^\[[1-9][0-9]*:[1-9][0-9]*\] -A OUTPUT ", hit),
                "unconfirmed private network path")
    finally:
        inspect_command(*command, "-D", "OUTPUT", *rule)
        require(mark not in inspect_command(*command, "-S", "OUTPUT"), "cold path cleanup unconfirmed")


def cold_check(generation, temp):
    # The manager just verified the immutable generation and its package.
    # Address it directly without creating or changing the selected link.
    directory = STATE/"edge"/"generations"/str(generation)
    for d in (directory.parent, directory, directory/"bin", directory/"identity", directory/"authority"):
        trusted(d,True)
    executable = directory/"bin/fugue-edge"
    trusted(executable,False)
    settings = local_value(directory/"edge.env").decode()
    prefix = str(STATE/"edge/selected/authority")
    env = temp/"check.env"
    rewritten = []
    fields = {}
    for line in settings.splitlines():
        key, sep, value = line.partition("=")
        require(sep and key not in fields, "invalid check environment")
        if value.startswith(prefix+"/"):
            value = str(directory/"authority")+value[len(prefix):]
        fields[key] = value
        rewritten.append(key+"="+value+"\n")
    publish(env,"".join(rewritten).encode(),0o600)
    props = ("User=fugue-edge", "Group=fugue-edge", "WorkingDirectory="+str(directory),
             "EnvironmentFile="+str(env), "Environment=GOMEMLIMIT=40MiB",
             "BindReadOnlyPaths="+str(directory/"identity")+":/run/fugue/edge-identity",
             "MemoryMax=96M", "MemorySwapMax=0", "RuntimeMaxSec=110", "TasksMax=48",
             "CapabilityBoundingSet=", "NoNewPrivileges=yes", "ProtectHome=yes",
             "ProtectSystem=strict", "PrivateTmp=yes", "PrivateDevices=yes", "UMask=0077", "SocketBindDeny=any")
    cmd = ["systemd-run","--pipe","--quiet","--collect","--wait","--service-type=exec",
           "--unit=fugue-edge-check", *("--property="+p for p in props),
           str(executable), "check-host", fields["FUGUE_HOST_ENGINE"], str(directory/"authority"),
           fields["FUGUE_HOST_LISTEN"]]
    result = subprocess.run(cmd,timeout=125,stdin=subprocess.DEVNULL,capture_output=True)
    require(result.returncode == 0 and len(result.stdout) <= 4096, "isolated cold check failed")
    return json.loads(result.stdout)


def operation_id():
    task = os.environ["FUGUE_HOST_TASK_ID"]
    require(re.fullmatch("[a-zA-Z0-9_-]{1,160}",task), "missing updater operation identifier")
    return task


def selection_labels():
    """Pointers to receipts only. The API checks the original signed statements and results."""
    record = json.loads(local_value(STATE/"cluster.fenced", 16384))
    if record["boot"] == BOOT.read_text().strip() or absent(STATE/"edge/selected"):
        return ""
    require(record["manager"] == file_sha(MANAGER), "unverified manager")
    req = dict(action="observe", machine=record["machine"], role="edge")
    status = json.loads(controller("fleet", data=json.dumps(req).encode()))
    if status["state"] not in ("committed", "restored") or status["live"]["current"]["engine"] == "off":
        return ""
    observation = status["digest"]
    require(re.fullmatch("[a-f0-9]{64}", observation), "ambiguous receiver")
    ref = STATE/"edge"/("confirmed-"+observation)
    if absent(ref):
        return ""
    task = local_value(ref,160).decode()
    require(all(re.fullmatch("[a-zA-Z0-9_-]{1,160}",v) for v in (record["task"],task)), "invalid receipt reference")
    return (",fugue.io/host-fence-task="+record["task"]+",fugue.io/host-confirm-task="+task+
            ",fugue.io/host-observation="+observation)


def run_operation(p):
    role=p["role"]
    home=STATE/role
    for d in (STATE,home,TRUST,MANAGER.parent):
        trusted(d,True)
    key = ("-----BEGIN PUBLIC KEY-----\n"+ISSUER+"\n-----END PUBLIC KEY-----\n").encode()
    require(local_value(TRUST/"fleet.pem")==key and local_value(TRUST/"machine-id")== (p["machine"]+"\n").encode()
            and trusted(MANAGER,False) and file_sha(MANAGER)==p["manager"], "manager or issuer changed")
    observe={k:p[k] for k in ("role","machine")}
    observe["action"]="observe"
    if p["action"] in ("observe", "maintain"):
        status = json.loads(controller("fleet", data=json.dumps(observe).encode()))
        if p["action"] == "maintain":
            fresh(p)
            return dict(observed=status, until=min(p["expires"], int(time.time())+300))
        return status
    if p["action"] in ("inspect-fence", "return-cluster", "fence-cluster"):
        return cluster_transition(p, observe)
    if p["action"]=="inspect-exit":
        status = json.loads(controller("fleet", data=json.dumps(observe).encode()))
        return exit_inventory(p, status)
    if "inputs" not in p:
        fresh(p)
        raw = base64.b64decode(p["command"],validate=True)
        result = json.loads(controller("fleet",data=raw))
        if p["action"] == "resolve" and p["role"] == "edge" and json.loads(raw)["evidence"]["action"] == "confirm":
            status = json.loads(controller("fleet",data=json.dumps(observe).encode()))
            require(status["state"] in ("committed","restored") and
                    status["transaction"] == result["transaction"] and
                    status["digest"] == json.loads(raw)["evidence"]["observation"] and
                    re.fullmatch("[a-f0-9]{64}",status["digest"]), "changed after confirmation")
            publish(STATE/"edge"/("confirmed-"+status["digest"]),operation_id().encode(),0o600)
            result["observed"] = status
        return result
    with tempfile.TemporaryDirectory(dir=home) as name:
        tmp=Path(name)
        cfg=owned_inputs(p,tmp)
        status = json.loads(controller("fleet", data=json.dumps(observe).encode()))
        if p["action"] == "inspect-inputs":
            return {"configuration": cfg, "gateway": file_sha(tmp/"authority/gateway/gateway.json"),
                    "observed": status}
        raw = base64.b64decode(p["command"], validate=True)
        release = json.loads(raw)["release"]
        require(cfg == release["configuration"] and status["digest"] == release["predecessor"],
                "generation inputs drifted")
        archive=tmp/"package.tar.gz"
        download(p["inputs"],archive)
        require(file_sha(archive)==p["inputs"]["archive"], "archive mismatch")
        fresh(p)
        # Only this task writes incoming. Do not overwrite any foreign input.
        # A failed or interrupted stage is never retried against ambiguous files.
        incoming=home/"incoming"
        trusted(incoming,True)
        require(set(incoming.iterdir())=={incoming/"budget.conf"} and
                local_value(incoming/"budget.conf")==local_value(tmp/"budget.conf"),
                "incoming directory needs inspection")
        # Previously provisioned units used the public systemd file mode
        # for both copies. The input tree is private, including its budget.
        budget = incoming/"budget.conf"
        require(trusted(budget, False).st_nlink == 1, "linked budget")
        budget.chmod(0o600)
        # The temporary directory and incoming share a filesystem. The live
        # generation never reads these paths. Keep the budget across stages.
        moved=[]
        try:
            for f in ("package.tar.gz","edge.env","authority","identity"):
                os.rename(tmp/f,incoming/f)
                moved.append(f)
            endpoint = urlsplit(os.environ["FUGUE_API_BASE"])
            ip = p["inputs"]["core_ip"]
            if ":" in ip:
                ip = "["+ip+"]"
            # Bootstrapping management must not go through local HTTP
            # or DNS service. Preserve the original TLS hostname.
            resolve = f"{endpoint.hostname}:{endpoint.port or 443}:{ip}"
            publish(TRUST/"core.resolve", (resolve+"\n").encode(), 0o600)
            staged = json.loads(controller("fleet",data=raw))
            require(staged == {"staged": release["manifest"]}, "wrong staged manifest")
            fresh(p)
            with exclusive_owner(), private_check_path(release["generation"]):
                check = cold_check(release["generation"],tmp)
            after = json.loads(controller("fleet", data=json.dumps(observe).encode()))
            require(after["digest"] == status["digest"], "receiver changed during cold check")
            return {**staged, "configuration":cfg, "predecessor":after["digest"], "cold":check}
        finally:
            for f in reversed(moved):
                os.rename(incoming/f,tmp/f)
