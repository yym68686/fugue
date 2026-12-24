# Embedded after the common Linux readers in storage_capacity_observer.py.
# The v1 client (including --apply-inodes) is never in the v2 executable.
from contextlib import contextmanager
import fcntl
import hashlib
import struct
import socket
import tempfile
import time

ROOT = Path("/var/lib/fugue/pools/shared-v2")
CONFIG = Path("/etc/fugue/node-storage-v2.json")
STATE = Path("/var/lib/fugue-node-updater/storage-v2")
CAPABILITIES = ["boot_guard", "ext4_project", "idmap", "linear_lv", "storage_grant_v2"]
EAGER_ALLOCATION = "ext4_nodelalloc"
VG_NAME = "fugue_shared_v2"
PROJECT_INHERIT = 0x200
FSGETXATTR = 0x801C581F
FSSETXATTR = 0x401C5820


def canonical(value):
    return json.dumps(value, separators=(",", ":"), sort_keys=True).encode("ascii")


def persist(path, value, *, raw=False):
    fd, tmp = tempfile.mkstemp(dir=path.parent)
    try:
        with os.fdopen(fd, "wb") as output:
            output.write(value.encode() if raw else canonical(value))
            output.flush()
            os.fsync(output.fileno())
        os.replace(tmp, path)
        parent = os.open(path.parent, os.O_DIRECTORY)
        try:
            os.fsync(parent)
        finally:
            os.close(parent)
    finally:
        Path(tmp).unlink(missing_ok=True)


def trusted(path, directory=False):
    st = path.lstat()
    require(path.resolve(strict=True) == path and st.st_uid == 0 and not st.st_mode & 0o022
            and (stat.S_ISDIR(st.st_mode) if directory else stat.S_ISREG(st.st_mode)),
            "untrusted storage control path")
    return path


def read_policy():
    policy = json.loads(trusted(CONFIG).read_text())
    require(policy["driver_version"] == "openebs-4.5.0" and policy["boot_guard_verified"] is True
            and policy["user_namespaces_verified"] is True and policy["physical_backing_attested"] is True,
            "node storage profile is not approved")
    require(re.fullmatch(r"[A-Za-z0-9_-]{16,96}", policy["node_epoch"]), "invalid registration epoch")
    require(type(policy["inode_limit"]) is int and 1 < policy["inode_limit"] < 2**32, "invalid inode limit")
    if "root_directory" in policy:
        root_policy(policy)
    else:
        require(policy["vg_name"] == VG_NAME and policy["dedicated_v2"] is True,
                "dedicated volume group required")
    if "account_v3" in policy:
        require(policy["account_v3"] is True and policy.get("directory_driver_verified") is True,
                "dedicated account directory driver is not approved")
    # A device fingerprint is immutable. Existing v70 journals retain
    # their old capabilities and can report inventory, but cannot attest
    # a new mount profile without an independently approved registration.
    policy["_eager_allocation"] = "root_directory" in policy
    if policy.get("account_v3"):
        policy["_eager_allocation"] = True
        if STATE.exists():
            path = trusted(STATE, True) / "node.json"
            prior = json.loads(trusted(path).read_text())["identity"]
            policy["_eager_allocation"] = EAGER_ALLOCATION in prior["capabilities"]
    return policy


def media(policy):
    device, number = mount_identity(control_mount(policy), policy)
    if "root_directory" in policy:
        quota(device, 0, allow_empty=True)
        return device, *root_media(policy, number)
    base = trusted(ROOT / "volumes", True)
    require(base.stat().st_dev == number and ROOT.stat().st_dev != Path("/").stat().st_dev
            and os.statvfs(ROOT).f_frsize == 4096, "incorrect dedicated volume root or allocation unit")
    data = inventory_lvm(policy, number)
    capabilities = CAPABILITIES
    if policy.get("account_v3"):
        require(not data["volumes"], "account domain cannot share a VG with other volumes")
        capabilities = [*CAPABILITIES, ACCOUNT_TASK]
        if policy["_eager_allocation"]:
            capabilities.append(EAGER_ALLOCATION)
        capabilities.sort()
    identity = dict(runtime_id=policy["runtime_id"], cluster_id=policy["cluster_id"],
                    node_name=policy["node_name"], node_uid=policy["node_uid"], node_epoch=policy["node_epoch"],
                    pv_uuids=sorted(policy["approved_pv_uuids"]), vg_uuid=policy["vg_uuid"],
                    lv_uuid=policy["elastic_lv_uuid"], filesystem_uuid=policy["filesystem_uuid"],
                    device_number=f"{os.major(number)}:{os.minor(number)}", driver_version=policy["driver_version"],
                    capabilities=capabilities)
    return device, identity, data


@contextmanager
def storage_cycle_lock(timeout=0):
    """Serialize journal changes with inventory and grant execution."""
    with (trusted(STATE, True) / "lock").open("a") as lock:
        end = time.monotonic() + timeout
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= end:
                    raise
                time.sleep(.5)
        yield


def journal(identity, register=False):
    key = STATE / "node.json"
    if register:
        require(not STATE.exists() and not list((ROOT / "volumes").iterdir()),
                "registration requires a new empty device and a fresh epoch")
        STATE.mkdir(mode=0o700, parents=True)
        persist(key, dict(identity=identity, domain_id="", pool_id="", sequence=0, allocation_revision=0))
    trusted(STATE, True)
    state = json.loads(trusted(key).read_text())
    require(state["identity"] == identity, "node enrollment changed, operator verification required")
    require(not (STATE / "fenced").exists(), "storage fence requires manual verification")
    return state


def project_flags(fd):
    raw = fcntl.ioctl(fd, FSGETXATTR, bytes(28))
    flags, _, _, project, _, _ = struct.unpack("=IIIII8s", raw)
    return project, flags, raw


def entry_fd(uid):
    name = "pvc-" + uid
    require(PVC.fullmatch(name), "invalid PVC UID")
    path = ROOT / "volumes" / name
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        st = os.fstat(fd)
        require(st.st_dev == ROOT.stat().st_dev and not os.path.ismount(path)
                and os.path.samestat(st, path.lstat()), "wrong project directory or mount")
        if st.st_dev == ROOT_MOUNT.stat().st_dev:
            same_root_mount(path)
        return fd, st
    except Exception:
        os.close(fd)
        raise


def validate_command(state, payload, policy):
    require(not account_device(state), "individual grants prohibited on account device")
    d = state["identity"]
    for key in ("node_epoch", "node_uid", "filesystem_uuid", "vg_uuid", "lv_uuid"):
        require(payload[key] == d[key], "storage command media mismatch")
    for key in ("pool_id", "domain_id"):
        require(payload[key] and payload[key] == state[key], "storage command scope mismatch")
    require(re.fullmatch(r"vol_[0-9]+_[0-9a-f]+", payload["volume_id"]), "invalid volume identity")
    require(PVC.fullmatch("pvc-" + payload["pvc_uid"]), "invalid PVC UID")
    for key in ("generation", "grant_revision", "project_id", "inode_limit", "target_bytes", "confirmed_bytes"):
        require(re.fullmatch(r"0|[1-9][0-9]{0,18}", payload[key]), "noncanonical storage quantity")
    project, revision = int(payload["project_id"]), int(payload["grant_revision"])
    target, prior = int(payload["target_bytes"]), int(payload["confirmed_bytes"])
    require(0 < project < 2**32 and int(payload["generation"]) > 0 and revision > 0
            and int(payload["inode_limit"]) == policy["inode_limit"]
            and 0 < target <= 2**60 and target % 4096 == 0 and 0 <= prior <= 2**60 and prior % 4096 == 0,
            "unsafe quota target")
    if "root_directory" in policy:
        require(10000 <= project < 1048576 and prior <= target <= policy["root_directory"]["budget_bytes"],
                "invalid root project or ceiling")
    return project, revision, prior, target


def forbid_writers(fd, uid):
    # The controller has already fenced restarts. Retained mounts in another
    # namespace and unlinked files can outlive the kubelet mount.
    number = os.fstat(fd).st_dev
    dev = f"{os.major(number)}:{os.minor(number)}"
    prefix = "/volumes/pvc-" + uid
    project = project_flags(fd)[0]
    checked = set()
    for proc in Path("/proc").glob("[0-9]*"):
        try:
            ns = (proc / "ns/mnt").stat().st_ino
            if ns not in checked:
                for line in (proc / "mountinfo").read_text().splitlines():
                    fields = line.split()
                    if fields[2] == dev and (fields[3] == prefix or fields[3].startswith(prefix + "/")):
                        require("ro" in fields[5].split(","), "writable mount still active")
                checked.add(ns)
            for link in (proc / "fd").iterdir():
                try:
                    st = link.stat()
                    if st.st_dev != number or not stat.S_ISREG(st.st_mode):
                        continue
                    handle = os.open(link, os.O_RDONLY | os.O_NONBLOCK)
                    try:
                        require(os.path.samestat(st, os.fstat(handle)), "file identity changed")
                        require(project_flags(handle)[0] != project, "open project file still active")
                    finally:
                        os.close(handle)
                except FileNotFoundError:
                    continue
        except (FileNotFoundError, ProcessLookupError):
            continue
    if ctypes.CDLL(None, use_errno=True).syncfs(fd):
        raise OSError(ctypes.get_errno(), "cannot settle writes")


def backend_id(identity, project, inode):
    return f"{identity['filesystem_uuid']}:{project}:{inode}"


def read_result(device, fd, project, limit, inodes):
    actual, flags, _ = project_flags(fd)
    require(actual == project and flags & PROJECT_INHERIT, "project inheritance lost")
    q = quota(device, project)
    require(q.soft == q.isoft == 0 and q.hard * 1024 == limit and q.ihard == inodes
            and q.space <= limit and q.inodes <= inodes, "incorrect project quota readback")
    return q


def execute_grant(state, policy, payload):
    project, revision, prior, target = validate_command(state, payload, policy)
    device, identity, _ = media(policy)
    require(identity == state["identity"], "storage epoch changed")
    uid = payload["pvc_uid"]
    if "root_directory" in policy:
        require_shared_watch(identity)
        r = policy["root_directory"]
        projects, used, files = check_root_projects(device, r)
        projects[project] = target
        root_limits(r, projects)
    fd, st = entry_fd(uid)
    try:
        backend = backend_id(identity, project, st.st_ino)
        require(not payload["backend_id"] or backend == payload["backend_id"], "backend changed")
        path = STATE / f"project-{project}.json"
        saved = json.loads(trusted(path).read_text()) if path.exists() else None
        if saved:
            old = saved["command"]
            for key in ("volume_id", "generation", "pvc_uid", "node_epoch", "project_id", "pool_id", "domain_id"):
                require(old[key] == payload[key], "project reuse prohibited")
            require(saved["backend"] == backend, "directory was replaced")
            previous = int(old["grant_revision"])
            require(revision == previous and payload == old or revision == previous + 1
                    and saved["complete"] and prior == int(old["target_bytes"]), "stale or conflicting grant")
            if revision == previous and saved["complete"]:
                read_result(device, fd, project, target, policy["inode_limit"])
                return
        else:
            require(revision == 1 and prior == 0, "missing prior grant record")

        current, flags, raw = project_flags(fd)
        q = quota(device, project, allow_empty=True)
        if prior == 0:
            require(current in (0, project) and not os.listdir(fd), "initial directory must be empty")
            if current == project:
                require(flags & PROJECT_INHERIT and q.soft == q.isoft == 0 and q.hard * 1024 in (0, target)
                        and q.ihard in (0, policy["inode_limit"]), "pending initial quota drift")
            require(current == 0 or saved, "unrecorded prior project")
            if current == 0:
                require(q.inodes == q.space == q.hard == q.ihard == q.soft == q.isoft == 0,
                        "project already in use")
        else:
            expected = (prior, target) if saved and not saved["complete"] else (prior,)
            require(current == project and flags & PROJECT_INHERIT and q.hard * 1024 in expected
                    and q.soft == q.isoft == 0 and q.ihard == policy["inode_limit"], "prior quota drift")
        if "root_directory" in policy and target > prior:
            check_root_growth(r, used, files)
        if target < prior:
            forbid_writers(fd, uid)
            q = quota(device, project)
        require(q.space <= target and q.inodes <= policy["inode_limit"], "new grant below actual usage")
        record = dict(command=payload, backend=backend, complete=False)
        persist(path, record)
        if current == 0:
            attrs = bytearray(raw)
            struct.pack_into("=I", attrs, 0, flags | PROJECT_INHERIT)
            struct.pack_into("=I", attrs, 12, project)
            fcntl.ioctl(fd, FSSETXATTR, attrs)
            os.fsync(fd)
        mount = control_mount(policy)
        run("setquota", "-P", str(project), "0", str(target // 1024), "0", str(policy["inode_limit"]), str(mount))
        read_result(device, fd, project, target, policy["inode_limit"])
        require(mount_identity(mount, policy)[0] == device and
                os.path.samestat(st, (ROOT / "volumes" / ("pvc-" + uid)).lstat()), "directory changed")
        record["complete"] = True
        persist(path, record)
    finally:
        os.close(fd)


def inventory(state, policy, *, boot=False):
    observed = datetime.datetime.now(datetime.timezone.utc).replace(tzinfo=None)
    device, identity, data = media(policy)
    require(state["identity"] == identity, "node registration mismatch")
    if account_device(state):
        accounts, members = account_inventory(state, policy, device, boot)
        return snapshot(data, policy, device, identity, observed), {}, [], accounts, members
    seen, unassigned, revisions, cleared = set(), set(), {}, []
    for entry in sorted((ROOT / "volumes").iterdir()):
        matched = PVC.fullmatch(entry.name)
        require(matched, "unexpected storage entry")
        uid = matched[1]
        fd, st = entry_fd(uid)
        try:
            project, flags, _ = project_flags(fd)
            if project == 0:
                require(not os.listdir(fd), "unassigned directory is not empty")
                unassigned.add(uid)
                continue  # The WFFC consumer is read-only.
            require(project not in seen and flags & PROJECT_INHERIT, "project identity conflict")
            seen.add(project)
            proof = json.loads(trusted(STATE / f"project-{project}.json").read_text())
            payload = proof["command"]
            _, revision, _, target = validate_command(state, payload, policy)
            backend = backend_id(identity, project, st.st_ino)
            require(payload["pvc_uid"] == uid and int(payload["project_id"]) == project
                    and backend == proof["backend"], "project directory changed")
            if not proof["complete"]:
                # A crash after setquota but before the journal commit needs
                # only a readback. An incomplete write is never a clearance.
                if not boot:
                    continue
                read_result(device, fd, project, target, policy["inode_limit"])
            q = read_result(device, fd, project, target, policy["inode_limit"])
            data["volumes"].append(dict(kind="project_blocks", pvc_uid=uid, project_id=project,
                                        used_bytes=q.space, inodes_used=q.inodes, allocated_bytes=0,
                                        backend_id=backend, limit_bytes=target, inode_limit=q.ihard))
            revisions[uid] = revision
        finally:
            os.close(fd)
    for path in STATE.glob("project-*.json"):
        project = int(path.stem.split("-")[1])
        if project in seen:
            continue
        proof = json.loads(trusted(path).read_text())
        uid = proof["command"]["pvc_uid"]
        require(uid not in unassigned or not proof["complete"] and not boot, "previously granted project lost")
        q = quota(device, project, allow_empty=True)
        if uid not in unassigned and q.inodes == q.space == q.hard == q.ihard == q.soft == q.isoft == 0:
            cleared.append(project)
        else:
            require(not boot, "unsettled missing project at startup")
    return snapshot(data, policy, device, identity, observed), revisions, sorted(cleared)


def snapshot(data, policy, device, identity, observed):
    if "root_directory" in policy:
        data["root_usage"] = root_usage(data, policy["root_directory"])
    require(mount_identity(control_mount(policy), policy)[0] == device, "changed mount during snapshot")
    fs = os.statvfs(ROOT)
    data.update(node_uid=identity["node_uid"], filesystem_uuid=identity["filesystem_uuid"],
                observed_at=observed.isoformat().rstrip("0").rstrip(".") + "Z" if observed.microsecond else observed.isoformat()+"Z",
                filesystem_bytes=fs.f_blocks * fs.f_frsize, available_bytes=fs.f_bavail * fs.f_frsize,
                total_inodes=fs.f_files, free_inodes=fs.f_favail, quota_enforced=True, inventory_complete=True)
    return data


def shards(state, observation, revisions, cleared, accounts=(), members=()):
    account = account_device(state)
    records = observation["volumes"]
    count = len(records) + len(accounts) + len(members)
    total = max(1, (max(count, len(cleared)) + 255) // 256)
    require(total <= (80 if account else 64) and max(len(accounts), len(members), len(records)) <= 10000,
            "storage inventory exceeds approved profile")
    for index in range(total):
        selection = slice(index * 256, (index + 1) * 256)
        volumes = records[selection]
        part = dict(schema_version=3 if account else 2, device=state["identity"], sequence=state["sequence"],
                    allocation_revision=state["allocation_revision"], part_index=index, part_count=total,
                    record_count=count, digest="", snapshot=dict(observation, volumes=volumes),
                    grant_revisions={v["pvc_uid"]: revisions[v["pvc_uid"]] for v in volumes if v["kind"] == "project_blocks"},
                    cleared_project_ids=cleared[selection])
        if account:
            if accounts[selection]:
                part["accounts"] = accounts[selection]
            portion = members[max(0, selection.start-len(accounts)):max(0, selection.stop-len(accounts))]
            if portion:
                part["members"] = portion
        if state["domain_id"]:
            part["domain_id"] = state["domain_id"]
        part["digest"] = hashlib.sha256(canonical(part)).hexdigest()
        yield part


class NoStorageRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def request(path, body=None):
    base = os.environ["FUGUE_API_BASE"].rstrip("/")
    parsed = urllib.parse.urlsplit(base)
    require(parsed.scheme == "https" and parsed.hostname and not parsed.username
            and not parsed.query and not parsed.fragment, "invalid control plane URL")
    headers = {"Content-Type": "application/json", "Authorization": "Bearer " + os.environ["FUGUE_NODE_UPDATER_TOKEN"]}
    query = urllib.request.Request(base + "/v1/node-updater/" + path, headers=headers,
                                   data=None if body is None else canonical(body))
    with urllib.request.build_opener(NoStorageRedirect).open(query, timeout=8) as response:
        return json.load(response)


def cycle(state, policy):
    require_shared_watch(state["identity"])
    report = inventory(state, policy)
    state["sequence"] += 1
    persist(STATE / "node.json", state)
    for part in shards(state, *report):
        receipt = request("storage-inventories", part)
    for key in ("pool_id", "domain_id"):
        require(not state[key] or state[key] == receipt[key], "control plane identity changed")
        state[key] = receipt[key]
    state["allocation_revision"] = receipt["allocation_revision"]
    persist(STATE / "node.json", state)
    if receipt["state"] not in ("ready", "draining") or receipt["published_sequence"] != state["sequence"]:
        return
    account = account_device(state)
    capability = ACCOUNT_TASK if account else "storage_grant_v2"
    prefix = r"storage(?:account|member)" if account else "storagegrant"
    execute = execute_account if account else execute_grant
    if "root_directory" in policy:
        execute = root_grant
    pending = request(f"tasks?capability={capability}&limit=16")["tasks"]
    for item in pending:
        require(item["type"] == capability and re.fullmatch(prefix + r"_[0-9]+_[0-9a-f]+", item["id"]),
                "invalid updater task")
        path = "tasks/" + item["id"]
        task = request(path + "/claim", {})["task"]
        require(task["id"] == item["id"] and task["type"] == item["type"], "wrong task in response")
        try:
            execute(state, policy, task["payload"])
        except (ValueError, OSError, KeyError, subprocess.SubprocessError):
            request(path + "/complete", dict(status="failed", error_message="storage readback failed"))
            raise
        request(path + "/complete", dict(status="completed", message="storage readback verified"))


def notify_manager(message):
    address = os.environ["NOTIFY_SOCKET"]
    if address.startswith("@"):
        address = "\0" + address[1:]
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
        sock.sendto(message, address)


def check_live_mount(root_fd, device, policy):
    # Recheck the live mount without running the full LVM inventory. The file
    # descriptor pins the approved filesystem even after a lazy unmount.
    root = os.fstat(root_fd)
    mount = control_mount(policy)
    require(os.path.samestat(root, mount.stat()) and not os.statvfs(mount).f_flag & os.ST_RDONLY,
            "storage mount lost")
    require(device.stat().st_rdev == root.st_dev, "storage device changed")
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        fields = line.split()
        if fields[4] == str(mount):
            require(fields[2] == f"{os.major(root.st_dev)}:{os.minor(root.st_dev)}"
                    and fields[3] == "/" and fields[-3] == "ext4",
                    "unexpected storage mount")
            require_storage_options(policy, fields[-1].split(","))
            # Project zero is never assigned to a guest. Its usage record
            # tests that the kernel still supplies project quota evidence.
            quota(device, 0, allow_empty=True)
            if "root_directory" in policy:
                check_pod_group()
                with (STATE / "grant.lock").open("a") as lock:
                    fcntl.flock(lock, fcntl.LOCK_SH)
                    check_root_projects(device, policy["root_directory"])
            return
    raise ValueError("missing dedicated mount")


def fence(root_fd, reason, *, host=False):
    # FIFREEZE on the pinned, preverified V2 filesystem only. No path
    # lookup, recursive unmount, device removal, or automatic thaw.
    try:
        persist(STATE / "fenced", dict(reason=reason, at=int(time.time())))
    finally:
        if host or os.fstat(root_fd).st_dev == Path("/").stat().st_dev:
            freeze_pods()
        else:
            fcntl.ioctl(root_fd, 0xc0045877, 0)


def watch(policy, state, device):
    host = "root_directory" in policy
    root_fd = os.open(control_mount(policy), os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        require(os.fstat(root_fd).st_dev == device.stat().st_rdev
                and (os.fstat(root_fd).st_dev == Path("/").stat().st_dev) == host, "unexpected storage root")
        inventory(state, policy, boot=True)
        check_live_mount(root_fd, device, policy)
        if ROOT_SHARED in state["identity"]["capabilities"]:
            persist(WATCH_PROOF, dict(pid=os.getpid(), digest=hashlib.sha256(canonical(state["identity"])).hexdigest()))
        notify_manager(b"READY=1")
        while True:
            time.sleep(2)
            try:
                check_live_mount(root_fd, device, policy)
                require(not (STATE / "fenced").exists(), "storage isolation requested")
                if host:
                    notify_manager(b"WATCHDOG=1")
            except (OSError, ValueError, KeyError, TypeError) as exc:
                fence(root_fd, type(exc).__name__, host=host)
                raise
    finally:
        os.close(root_fd)


def install_guard(host=False):
    # Registration is an explicit operator action on a prepared worker.
    # No unit is installed by ordinary updater refresh or heartbeat.
    unit_dir = Path("/etc/systemd/system")
    trusted(unit_dir, True)
    dropin = unit_dir / "k3s-agent.service.d"
    dropin.mkdir(exist_ok=True)
    trusted(dropin, True)
    units = {
        dropin / "30-fugue-node-storage.conf": """[Unit]
BindsTo=fugue-node-storage-guard.service
After=fugue-node-storage-guard.service
""",
        unit_dir / "fugue-node-storage-guard.service": """[Unit]
Description=Verify and guard the enrolled Fugue elastic mount
RequiresMountsFor=/var/lib/fugue/pools/shared-v2 /var/lib/fugue-node-updater/storage-v2
Before=k3s-agent.service

[Service]
Type=notify
ExecStart=/usr/local/bin/fugue-node-updater storage-watch
NotifyAccess=main
TimeoutStartSec=90
""",
        unit_dir / "fugue-node-storage.service": """[Unit]
Description=Publish Fugue storage inventory and apply approved grants
Requisite=fugue-node-storage-guard.service
After=fugue-node-storage-guard.service

[Service]
Type=oneshot
EnvironmentFile=/etc/fugue/node-updater.env
ExecStart=/usr/local/bin/fugue-node-updater storage-cycle
TimeoutStartSec=60
""",
        unit_dir / "fugue-node-storage.timer": """[Unit]
Description=Refresh Fugue node storage evidence

[Timer]
OnBootSec=5
OnUnitInactiveSec=4
AccuracySec=1
Unit=fugue-node-storage.service

[Install]
WantedBy=timers.target
"""}
    if host:
        # The slice can otherwise appear only after the first Pod starts.
        # Failure of the observer itself must also contain existing writers.
        guard = unit_dir / "fugue-node-storage-guard.service"
        units[guard] = units[guard].replace("[Unit]\n", """[Unit]
Requires=kubepods.slice
After=kubepods.slice fugue-lvm-localpv-loop.service
""") + """WatchdogSec=90
ExecStopPost=/bin/sh -c 'if [ "$$SERVICE_RESULT" != success ]; then echo 1 > /sys/fs/cgroup/kubepods.slice/cgroup.freeze; touch /var/lib/fugue-node-updater/storage-v2/fenced; fi'
"""
    for path, content in units.items():
        if path.exists():
            require(trusted(path).read_text() == content, "conflicting storage guard configuration")
    for path, content in units.items():
        if not path.exists():
            persist(path, content, raw=True)
    run("systemctl", "daemon-reload")
    run("systemctl", "enable", "--now", "fugue-node-storage.timer")


def register_storage(policy):
    require(run("systemctl", "show", "k3s-agent.service", "-p", "LoadState", "--value") == "loaded"
            and run("systemctl", "show", "k3s-agent.service", "-p", "ActiveState", "--value") == "inactive",
            "registration requires a stopped K3s worker")
    _, identity, _ = media(policy)
    host = "root_directory" in policy
    if host:
        run("setquota", "--version")
        run("repquota", "--version")
        r = policy["root_directory"]
        require(not r.get("sharing", {}).get("protected_project_id"), "use storage-share for an occupied pilot")
        check_root_growth(r, 0, 0)
    state = journal(identity, not STATE.exists())
    if host:
        inventory(state, policy, boot=True)
    install_guard(host)


def storage_main(mode):
    policy = read_policy()
    if mode == "storage-maintain":
        with open("/run/fugue-localpv-expand.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            maintain_root(policy)
        return
    if mode == "storage-register":
        if "root_directory" in policy:
            with open("/run/fugue-localpv-expand.lock", "a") as lock:
                fcntl.flock(lock, fcntl.LOCK_EX)
                register_storage(policy)
        else:
            register_storage(policy)
        return
    device, identity, _ = media(policy)
    if mode == "storage-share":
        with open("/run/fugue-localpv-expand.lock", "a") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            with storage_cycle_lock():
                extend_root(policy, device, identity)
        return
    state = journal(identity)
    if mode == "storage-watch":
        watch(policy, state, device)
        return
    with storage_cycle_lock():
        state = journal(identity)
        if mode == "storage-guard":
            inventory(state, policy, boot=True)
            return
        if mode == "storage-cycle":
            cycle(state, policy)


if __name__ == "__main__":
    try:
        storage_main(sys.argv[1])
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(f"node storage check failed: {type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
