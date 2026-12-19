"""Read-only observations for handoff. No remote paths or commands are accepted."""
import hashlib
import json
import re


def workload_digest(entries):
    # Same identity on both sides of the API server / CRI boundary. Pod
    # resourceVersion is deliberately excluded, container restarts are not.
    if not entries or len(entries) != len(set(entries)):
        raise ValueError("ambiguous running workload inventory")
    return hashlib.sha256(json.dumps(sorted(entries), separators=(",", ":")).encode()).hexdigest()


def workload_identity(pods, running):
    sandboxes = {}
    for pod in pods:
        meta = pod["metadata"]
        require(pod["state"] == "SANDBOX_READY" and pod["id"] not in sandboxes, "changed sandbox")
        sandboxes[pod["id"]] = (meta["namespace"], meta["uid"])
    entries = []
    for c in running:
        ns, uid = sandboxes[c["podSandboxId"]]
        name = c["metadata"]["name"]
        labels = c["labels"]
        require(c["state"] == "CONTAINER_RUNNING" and re.fullmatch("[0-9a-f]{64}", c["id"]) and
                labels["io.kubernetes.pod.uid"] == uid and labels["io.kubernetes.pod.namespace"] == ns and
                labels["io.kubernetes.container.name"] == name, "unconfirmed container identity")
        entries.append((ns, uid, name, c["id"]))
    require(len(sandboxes) == len(set(sandboxes.values())) and
            set(sandboxes) == {c["podSandboxId"] for c in running}, "ambiguous or empty sandbox")
    return workload_digest(entries), {uid for ns, uid in sandboxes.values()}


def inspect_command(*argv):
    return subprocess.run(argv, check=True, capture_output=True, text=True, stdin=subprocess.DEVNULL,
                          env={"PATH": "/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"},
                          timeout=25).stdout


def service_properties(unit, names):
    raw = inspect_command("systemctl", "show", "--all", "--property="+",".join(names), unit)
    fields = dict(line.split("=", 1) for line in raw.splitlines())
    require(fields.keys() == set(names), "missing systemd evidence")
    return fields


def cluster_agent():
    info = service_properties("k3s-agent.service", ("InvocationID", "MainPID", "ActiveState", "UnitFileState",
                                                  "FragmentPath", "KillMode", "NeedDaemonReload", "DropInPaths"))
    require(info["ActiveState"] == "active" and info["UnitFileState"] == "enabled" and
            info["NeedDaemonReload"] == "no" and int(info["MainPID"]) > 1 and
            re.fullmatch("[a-f0-9]{32}", info["InvocationID"]), "agent is not a stable boot owner")
    for unit in ("k3s", "containerd", "docker"):
        require(service_properties(unit+".service", ("ActiveState",))["ActiveState"] == "inactive",
                "additional runtime owner")
    pid = Path("/proc", info["MainPID"])
    require((pid/"exe").resolve(strict=True).name == "k3s", "unrecognized runtime")
    binaries = [Path("/usr/local/bin/k3s"), Path("/usr/local/bin/k3s-killall.sh")]
    files = [*binaries, Path(info["FragmentPath"]), *map(Path, info["DropInPaths"].split())]
    for path in files:
        trusted(path, False)
    # Neither command lines nor unit contents may leave the machine.
    fingerprint = sha(json.dumps([info, [file_sha(path) for path in files],
                                  file_sha(pid/"exe")], sort_keys=True).encode())
    return dict(invocation=info["InvocationID"], identity=fingerprint, killall=file_sha(binaries[1]))


def runtime_inventory():
    cmd = ("/usr/local/bin/k3s", "crictl")
    pods = json.loads(inspect_command(*cmd, "pods", "--state", "Ready", "-o", "json"))["items"]
    running = json.loads(inspect_command(*cmd, "ps", "--state", "Running", "-o", "json"))["containers"]
    digest, uids = workload_identity(pods, running)
    return dict(workloads=digest, pods=len(pods), containers=len(running)), uids, running


def platform_mount(group, role, path, target, readonly):
    """Common allowlist for the Pod spec and its actual CRI bind mounts."""
    root = "/var/lib/fugue/edge-owned/"+group+"/"
    if path == "/etc/fugue/edge-node.env":
        return readonly and (role, target) in {
            ("edge", "/etc/fugue/edge-node.env"), ("ssh-front", "/run/fugue/node.env")}
    if role == "ssh-front":
        return not readonly and ((path == target == "/var/lib/fugue/edge") or
               (target == "/state" and bool(re.fullmatch("/var/lib/fugue/ssh-front/managed/ssh-front-[a-f0-9]{24}", path))))
    if role == "edge-image-gc":
        return (path,target,readonly) in {("/", "/host", True), ("/var/lib/fugue/edge-image-gc", "/state", False)}
    if role == "image-cache":
        return path == target == "/var/lib/fugue/image-cache" and not readonly
    if not path.startswith(root):
        return False
    allowed = {
        "edge": {("slot-a","/var/lib/fugue/edge",False), ("slot-b","/var/lib/fugue/edge",False),
                 ("front","/var/lib/fugue-edge-front",False), ("caddy-data","/data",False),
                 ("network-observations","/var/run/fugue-network",True)},
        "edge-front": {("front","/var/lib/fugue-edge-front",False)},
        "http3": {("front","/activation",True), ("caddy-data/caddy/fugue-loaded-certificates","/tls",True)},
        "caddy": {("caddy-data","/data",False)},
    }
    return (path[len(root):],target,readonly) in allowed.get(role, set())


def bind_inventory(pods, group):
    """Only mounts of the running containers are compared. Init must have terminated."""
    result = []
    for pod in pods:
        if pod.get("status",{}).get("phase") in ("Succeeded", "Failed"):
            continue
        spec = pod["spec"]
        host = {}
        for vol in spec.get("volumes", []):
            kind = set(vol) - {"name"}
            if kind == {"hostPath"}:
                host[vol["name"]] = vol["hostPath"]["path"]
            elif len(kind) != 1 or not kind <= {"emptyDir","projected","configMap","secret","downwardAPI"}:
                raise ValueError("unrecognized storage")
        used = set()
        for c in spec["containers"]:
            if c.get("volumeDevices"):
                raise ValueError("block attachment")
            for mount in c.get("volumeMounts", []):
                name = mount["name"]
                if name not in host:
                    continue
                item = (pod["metadata"]["uid"],c["name"],host[name],mount["mountPath"],mount.get("readOnly",False))
                if (mount.get("subPath") or mount.get("subPathExpr") or
                        mount.get("mountPropagation","None") != "None" or not platform_mount(group,*item[1:])):
                    raise ValueError("unrecognized platform mount")
                result.append(item)
                used.add(name)
        if used != host.keys():
            raise ValueError("unaccounted host directory")
    return workload_digest(result) if result else ""


def live_mounts(containers, group):
    result = []
    for c in containers:
        role, uid = c["metadata"]["name"], c["labels"]["io.kubernetes.pod.uid"]
        raw = inspect_command("/usr/local/bin/k3s", "crictl", "inspect", c["id"])
        info = json.loads(raw)
        pid = str(info["info"]["pid"])
        status = info["status"]
        require(pid.isdecimal() and int(pid) > 1 and status["id"] == c["id"] and
                status["state"] == "CONTAINER_RUNNING" and
                c["id"] in Path("/proc",pid,"cgroup").read_text(), "missing live container")
        c["verified_pid"] = pid
        for mount in status["mounts"]:
            path = mount["hostPath"]
            prefix = "/var/lib/kubelet/pods/"+uid+"/"
            if path.startswith(prefix):
                local = path[len(prefix):]
                require(local == "etc-hosts" or re.fullmatch("containers/"+re.escape(role)+"/[a-f0-9]+",local)
                        or re.fullmatch("volumes/kubernetes.io~(configmap|secret|projected|empty-dir|downward-api)/[a-zA-Z0-9_.-]+",local),
                        "unknown pod volume")
                continue
            item = (uid,role,path,mount["containerPath"],mount.get("readonly", False))
            require(platform_mount(group,*item[1:]) and str(Path(path).resolve(strict=True)) == path,
                    "unexpected host mount")
            result.append(item)
    return workload_digest(result) if result else ""



def inspect_volumes(uids):
    pods = Path("/var/lib/kubelet/pods")
    trusted(pods, True)
    require({p.name for p in pods.iterdir()} == uids, "unowned pod storage")
    permitted = {"configmap", "projected", "secret", "empty-dir", "downward-api"}
    for uid in uids:
        trusted(pods/uid, True)
        volumes = pods/uid/"volumes"
        if not absent(volumes):
            trusted(volumes, True)
            for path in volumes.iterdir():
                trusted(path, True)
                require(path.name in {"kubernetes.io~"+kind for kind in permitted}, "persistent pod data")
        require(absent(pods/uid/"volumeDevices"), "block device attachment")
    for path in (Path("/var/lib/rancher/k3s/storage"), Path("/var/lib/kubelet/plugins/kubernetes.io/csi"),
                 Path("/var/lib/rancher/k3s/server")):
        if not absent(path):
            trusted(path, True)
            require(not any(path.iterdir()), "local storage or control state")
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        path = line.split()[4]
        if path.startswith("/var/lib/kubelet/"):
            require(path.startswith(str(pods)+"/") and path.split("/")[5] in uids and
                    "/volumes/kubernetes.io~" in path, "unknown kubelet mount")


def ssh_publications():
    root = Path("/var/lib/fugue/ssh-front/managed")
    if absent(root):
        return {"routes": 0, "copies": 0, "digest": ""}, set()
    trusted(root, True)
    projections = []
    fields = ("app_id", "tenant_id", "runtime_id", "runtime_type", "edge_group_id", "hostname",
              "public_port", "target_host", "target_port", "user", "status", "route_generation")
    for directory in root.iterdir():
        trusted(directory, True)
        file = directory/"routes.json"
        if absent(file):
            continue
        data = json.loads(local_value(file, 2 << 20))
        rows = [{k: v.get(k) for k in fields} for v in data["routes"]]
        rows.sort(key=lambda x: x["public_port"])
        projections.append(rows)
    routes = projections[0] if projections else []
    require(all(v == routes for v in projections), "differing SSH assignments")
    ports = {r["public_port"] for r in routes}
    require(len(ports) == len(routes) and all(type(n) is int and 0 < n < 65536 for n in ports),
            "bad SSH port set")
    return dict(routes=len(routes), copies=len(projections),
                digest=sha(json.dumps(routes, sort_keys=True).encode()) if routes else ""), ports



def public_flows(lines, listener, ssh_ports):
    counts = dict(tcp=0, quic_mappings=0, ssh=0)
    for line in lines:
        fields = line.split()
        if len(fields) < 6 or fields[2] not in ("tcp", "udp"):
            continue
        # Use only the original tuple before kube-proxy DNAT. A response
        # with src=:443 must never be mistaken for a new client.
        values = {}
        for field in fields[5:]:
            key, sep, value = field.partition("=")
            if sep:
                values.setdefault(key, value)
        if fields[2] == "tcp" and fields[5] not in ("TIME_WAIT", "CLOSE"):
            port = int(values["dport"])
            if port in ssh_ports:
                counts["ssh"] += 1
            elif values["dst"] == listener and port in (80,443):
                counts["tcp"] += 1
        elif fields[2] == "udp" and values["dst"] == listener and values["dport"] == "443":
            # A UDP mapping is not proof of an active QUIC connection.
            counts["quic_mappings"] += 1
    return counts


def bootstrap_ready(inputs):
    endpoint = urlsplit(os.environ["FUGUE_API_BASE"])
    ip = inputs["core_ip"]
    if ":" in ip:
        ip = "["+ip+"]"
    target = f"{endpoint.hostname}:{endpoint.port or 443}:{ip}"
    require(endpoint.scheme == "https" and endpoint.hostname and not endpoint.username and
            local_value(TRUST/"core.resolve", 1024) == (target+"\n").encode(), "independent management not pinned")
    code = inspect_command("curl", "-q", "--noproxy", "*", "--proto", "=https", "--resolve", target,
                           "--max-time", "12", "--silent", "--output", "/dev/null", "--write-out", "%{http_code}",
                           "https://"+endpoint.netloc+"/readyz")
    require(code == "200", "pinned control plane unavailable")
    return sha(target.encode())


def staged_selection(cfg):
    generations = STATE/"edge"/"generations"
    directory = generations/str(cfg["generation"])
    for d in (generations, directory):
        trusted(d, True)
    selection = json.loads(local_value(directory/"selection.json", 4096))
    expected = {key: cfg[key] for key in ("revision", "manifest", "engine", "generation")}
    configuration = controller("configuration", str(directory), "edge", cfg["engine"]).decode().strip()
    require(re.fullmatch("[0-9a-f]{64}", configuration) and selection == dict(expected, configuration=configuration),
            "staged identity mismatch")
    return selection


def exit_inventory(p, status):
    result = dict(observed=status)
    cfg = p["inputs"]
    check = "staged_generation"
    try:
        result["staged"] = staged_selection(cfg)
        check = "independent_bootstrap"
        result["management"] = bootstrap_ready(cfg)
        check = "cluster_agent"
        result["agent"] = cluster_agent()
        check = "runtime_inventory"
        result["runtime"], uids, running = runtime_inventory()
        check = "local_storage"
        inspect_volumes(uids)
        check = "host_mounts"
        result["runtime"]["mounts"] = live_mounts(running, cfg["group"])
        check = "ssh_projection"
        result["ssh"], ports = ssh_publications()
        check = "traffic_observation"
        result["activity"] = service_activity(running, ports)
        check = "kernel_flows"
        with Path("/proc/net/nf_conntrack").open() as f:
            result["flows"] = public_flows(f, cfg["listen"], ports)
        check = "runtime_changed"
        current, _, _ = runtime_inventory()
        require(current["workloads"] == result["runtime"]["workloads"], "runtime changed during observation")
        check = "agent_changed"
        require(result["agent"] == cluster_agent(), "agent changed during observation")
        check = ""
    except (KeyError, ValueError, TypeError, OSError, RuntimeError, subprocess.SubprocessError):
        # Only a bounded status is returned. Unit contents, TLS identities,
        # customer SSH routes and process arguments stay on the node.
        pass
    result.update(blocked=check, at=int(time.time()))
    return result


def metric_total(body, key):
    values = []
    for line in body.splitlines():
        name, sep, value = line.rpartition(" ")
        if name.split("{", 1)[0] == key:
            require(sep and value.isdecimal() and value.isascii(), "invalid connection gauge")
            values.append(int(value))
    require(values, "missing connection gauge")
    return sum(values)


def tcp_activity(pid, namespace, endpoint):
    owner = "pid="+pid+","
    listeners = inspect_command(*namespace, "ss", "-Hntlp")
    actual = {int(line.split()[3].rsplit(":",1)[1]) for line in listeners.splitlines() if owner in line}
    require(endpoint in actual, "unverified health endpoint")
    public = actual - {endpoint}
    sessions = inspect_command(*namespace, "ss", "-Htnp", "state", "established")
    count = sum(owner in line and int(line.split()[2].rsplit(":",1)[1]) in public
                for line in sessions.splitlines())
    return public, count


def front_activity(body, pid, namespace):
    ports, established = tcp_activity(pid, namespace, 7831)
    key = "fugue_edge_front_tcp_active_connections"
    # handleMetrics emits one sample per active slot. An idle process emits
    # the TYPE header only. Verify process, both listeners and the metric
    # family before accepting an empty set of samples.
    require(len(ports) == 2 and metric_total(body, "fugue_edge_front_info") == 1 and
            "# TYPE "+key+" gauge" in body.splitlines(), "missing Front evidence")
    if any(line.startswith(key) for line in body.splitlines()):
        return max(metric_total(body, key), established)
    return established


def ssh_activity(status, uid, pid, namespace, ports):
    identity = status.get("instance_uid")
    require(status["status"] == "ok" and not status.get("draining") and
            type(status["active_conns"]) is int and status["active_conns"] >= 0 and
            status["listeners"] == len(ports), "incomplete SSH listener inventory")
    if identity:
        require(identity == uid, "SSH instance changed")
    else:
        # The legacy host-network daemon has no instance UID. Verify the
        # kernel socket owner including the status endpoint instead.
        require(os.stat("/proc/1/ns/net").st_ino == os.stat("/proc/"+pid+"/ns/net").st_ino,
                "missing SSH instance binding")
    actual, count = tcp_activity(pid, namespace, 7836)
    require(actual == ports, "SSH port ownership changed")
    return max(status["active_conns"], count)


def service_activity(containers, ports):
    endpoints = {"ssh-front": (7836, "readyz"), "edge-front": (7831, "metrics"),
                 "http3": (7834, "metrics"), "edge": (7832, "metrics")}
    counts = dict(tcp=0, quic=0, requests=0, ssh=0)
    for c in containers:
        role = c["metadata"]["name"]
        if role not in endpoints:
            continue
        port, path = endpoints[role]
        pid = c["verified_pid"]
        net = ("nsenter", "--target", pid, "--net")
        body = inspect_command(*net, "curl", "-q", "--noproxy", "*", "-fsS",
                               "--max-time", "4", "--max-filesize", "2097152",
                               "http://127.0.0.1:"+str(port)+"/"+path)
        if role == "ssh-front":
            uid = c["labels"]["io.kubernetes.pod.uid"]
            counts["ssh"] += ssh_activity(json.loads(body), uid, pid, net, ports)
        elif role == "http3":
            counts["quic"] += metric_total(body,"fugue_http3_connections")
            counts["requests"] += metric_total(body,"fugue_http3_requests_active")
        elif role == "edge-front":
            counts["tcp"] += front_activity(body, pid, net)
        else:
            counts["requests"] += metric_total(body,"fugue_edge_flow_active")
    return counts
