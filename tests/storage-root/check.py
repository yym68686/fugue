"""Run the embedded node executor on a disposable, real ext4 root."""
import errno
import runpy
import signal
import sys

globals().update(runpy.run_path("/bin/worker.py"))


def refused(operation, message):
    try:
        operation()
    except ValueError as exc:
        assert message in str(exc), exc
        return
    raise AssertionError("expected " + message)


def as_container(operation):
    # The executor has host CAP_SYS_RESOURCE. A workload must not. Run
    # inside a real user namespace with container UID 0 mapped to 100000.
    ready, waiting = os.pipe()
    start, configured = os.pipe()
    host_namespace = os.readlink("/proc/self/ns/user")
    pid = os.fork()
    if not pid:
        try:
            os.close(ready)
            os.close(configured)
            os.setgroups([])
            os.unshare(os.CLONE_NEWUSER)
            os.write(waiting, b"1")
            assert os.read(start, 1) == b"1"
            os.setresgid(0, 0, 0)
            os.setresuid(0, 0, 0)
            assert os.getuid() == 0 and "100000" in Path("/proc/self/uid_map").read_text()
            # Only the parent may inspect other processes. Compare against
            # the pre-fork namespace using the child's own information.
            assert os.readlink("/proc/self/ns/user") != host_namespace
            operation()
            os._exit(0)
        except BaseException:
            import traceback
            traceback.print_exc()
            os._exit(1)
    os.close(waiting)
    os.close(start)
    try:
        assert os.read(ready, 1) == b"1"
        assert os.readlink(f"/proc/{pid}/ns/user") != host_namespace
        for name in ("uid_map", "gid_map"):
            Path("/proc", str(pid), name).write_text("0 100000 65536")
        print("FACT isolated workload namespace and UID mapping installed")
        os.write(configured, b"1")
    finally:
        os.close(ready)
        os.close(configured)
    assert os.waitpid(pid, 0)[1] == 0


def exhaust(operation):
    for n in range(128):
        try:
            operation(n)
        except OSError as exc:
            assert exc.errno == errno.EDQUOT, exc
            assert 60 <= n <= 64, n
            print("FACT EDQUOT in user namespace after", n, "operations")
            return
    raise AssertionError("no kernel quota limit")


def check_fragmented(limit):
    # Four disjoint extents fit in the inode. The fifth also needs an
    # extent tree block. Delayed allocation charged beyond the hard limit
    # in this case, even under the workload's unprivileged identity.
    pad, frag = path / "pad", path / "fragmented"
    with pad.open("xb") as f:
        os.posix_fallocate(f.fileno(), 0, limit - quota(dev, 10000).space - 5 * 4096)
        os.fsync(f.fileno())

    def write(first, end):
        writer = os.open(frag, os.O_WRONLY | os.O_CREAT | os.O_DSYNC, 0o600)
        try:
            for i in range(first, end):
                assert os.pwrite(writer, bytes(4096), i * 8192) == 4096
                os.fsync(writer)
        finally:
            os.close(writer)

    def fifth():
        try:
            write(4, 5)
        except OSError as exc:
            assert exc.errno == errno.EDQUOT, exc
            return
        raise AssertionError("fifth extent crossed the project limit")

    as_container(lambda: write(0, 4))
    assert quota(dev, 10000).space == limit - 4096
    as_container(fifth)
    usage = quota(dev, 10000).space
    assert usage <= limit, usage
    print("FACT fragmented write EDQUOT, charged", usage, "ceiling", limit)
    pad.unlink()
    frag.unlink()
    assert quota(dev, 10000).space == 4096


def check_fence():
    # Simulate a Pod retaining an open descriptor when its limit disappears.
    handle = os.open(path / "held", os.O_CREAT | os.O_RDWR, 0o600)
    pid = os.fork()
    if not pid:
        (POD_GROUP / "cgroup.procs").write_text(str(os.getpid()))
        while True:
            os.write(handle, b"x")
            time.sleep(.01)
    try:
        for _ in range(100):
            if os.fstat(handle).st_size:
                break
            time.sleep(.02)
        assert os.fstat(handle).st_size
        # Start the unmodified foreground observer with a real notify socket.
        # It must detect the change without a grant poll or API response.
        sock = "/run/test-notify"
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as supervisor:
            supervisor.bind(sock)
            supervisor.settimeout(45)
            env = dict(os.environ, NOTIFY_SOCKET=sock)
            guard = subprocess.Popen(["/bin/python3", "-IB", "/bin/worker.py", "storage-watch"],
                                     env=env, stderr=subprocess.PIPE)
            try:
                assert supervisor.recv(256) == b"READY=1"
                assert supervisor.recv(256) == b"WATCHDOG=1"
                run("setquota", "-P", "10000", "0", "0", "0", "0", "/")
                _, err = guard.communicate(timeout=20)
                assert guard.returncode == 1 and b"live quota changed" in err, err
            finally:
                if guard.poll() is None:
                    guard.kill()
                    guard.wait()
        assert "frozen 1" in (POD_GROUP / "cgroup.events").read_text().splitlines()
        size = os.fstat(handle).st_size
        persist(Path("/host-progress"), {"heartbeat": 1})
        time.sleep(.2)
        assert os.fstat(handle).st_size == size
        assert (STATE / "fenced").is_file()
        refused(lambda: journal(identity), "manual verification")
        print("FACT watchdog notified, frozen open writer, host fsync succeeded, new grant and restart denied")
    finally:
        os.kill(pid, signal.SIGKILL)
        os.waitpid(pid, 0)
        os.close(handle)


assert Path("/sys/block/vda/serial").read_text().strip() == "FUGUE_DISPOSABLE"
if os.uname().machine == "aarch64" and not PRODUCT_UUID.exists():
    # The virt machine without EFI lacks SMBIOS. Inject a fixture identity
    # only in this guest. The x86_64 test must read the actual DMI property.
    fixture = Path("/tmp/fixture-uuid")
    fixture.write_text("01234567-89ab-cdef-0123-456789abcdef")
    host_identity.__globals__["PRODUCT_UUID"] = fixture
print("FACT firmware", host_identity()[:12], os.uname().machine)
base = ROOT / "volumes"
uid = "00000000-0000-0000-0000-000000000123"
path = base / ("pvc-" + uid)
check_pod_group()
initial = sys.argv[1] == "enroll"
if initial:
    base.mkdir(parents=True)
    CONFIG.parent.mkdir(parents=True)
    image = LEGACY_IMAGE.stat()
    directory = dict(system_uuid_sha256=host_identity(), directory_inode=base.stat().st_ino, host_reserve_bytes=11 << 30,
                     budget_bytes=1 << 30, inode_limit=64, legacy_image_inode=image.st_ino,
                     legacy_image_bytes=image.st_size)
    persist(CONFIG, dict(runtime_id="test", cluster_id="cluster", node_name="worker", node_uid="node-1",
                         node_epoch="test-enrollment-01", filesystem_uuid=run("blkid", "-s", "UUID", "-o", "value", "/dev/vda"),
                         driver_version="openebs-4.5.0", boot_guard_verified=True, physical_backing_attested=True,
                         user_namespaces_verified=True, directory_driver_verified=True, pod_fence_verified=True,
                         exclusive_project_ids_verified=True, root_directory=directory, inode_limit=64))
if initial:
    # This minimal guest boots without systemd. Simulate only unit manager
    # responses, exercising the actual registration and journal code.
    Path("/etc/systemd/system").mkdir(parents=True)
    original_run = run
    def manager(*args):
        if args[0] != "systemctl":
            return original_run(*args)
        if args[1] == "show":
            return {"LoadState": "loaded", "ActiveState": "inactive"}[args[4]]
        assert args[1] in ("daemon-reload", "enable")
    storage_main.__globals__["run"] = manager
    storage_main("storage-register")
    storage_main.__globals__["run"] = original_run
    unit = Path("/etc/systemd/system/fugue-node-storage-guard.service").read_text()
    assert "WatchdogSec=" in unit and "kubepods.slice/cgroup.freeze" in unit
    print("FACT registration with simulated inactive K3s and systemd")
policy = read_policy()
dev, identity, _ = media(policy)
state = journal(identity)
fd = os.open("/", os.O_DIRECTORY)
check_live_mount(fd, dev, policy)
refused(lambda: media(dict(policy, filesystem_uuid="wrong")), "filesystem identity")
refused(lambda: journal(dict(identity, node_uid="wrong")), "enrollment changed")
refused(lambda: media(dict(policy, root_directory=dict(identity["root_directory"], system_uuid_sha256="0"*64))),
        "host identity changed")
refused(lambda: require_storage_options(policy, ["rw"]), "enforcement")
refused(lambda: require_storage_options(policy, ["rw", "prjquota"]), "allocation at write time")
print("FACT root mount and identity guards")
if initial:
    state.update(pool_id="p", domain_id="d", sequence=1)
    persist(STATE / "node.json", state)
    path.mkdir()
    assert inventory(state, policy, boot=True)[0]["root_usage"]["used_bytes"] == 0
    cmd = {k: identity[k] for k in ("node_epoch", "node_uid", "vg_uuid", "lv_uuid", "filesystem_uuid")}
    cmd.update(pool_id="p", domain_id="d", volume_id="vol_1_a", generation="1", grant_revision="1",
               project_id="10000", pvc_uid=uid, backend_id="", inode_limit="64",
               target_bytes=str(4 << 20), confirmed_bytes="0")
    run("setquota", "-P", "10000", "0", "9", "0", "0", "/")
    refused(lambda: root_grant(state, policy, cmd), "project already in use")
    run("setquota", "-P", "10000", "0", "0", "0", "0", "/")
    refused(lambda: root_grant(state, policy, dict(cmd, target_bytes=str(2 << 30))), "ceiling")
    refused(lambda: check_root_growth(dict(directory, host_reserve_bytes=39 << 30), ProjectQuota()), "headroom")
    run("mount", "--bind", str(path), str(path))
    refused(lambda: same_root_mount(path), "mount changed")
    run("umount", str(path))
    root_grant(state, policy, cmd)
    check_live_mount(fd, dev, policy)
    q = quota(dev, 10000)
    assert q.space <= 4096 and q.hard * 1024 == 4 << 20
    print("FACT new project actual bytes", q.space, "hard bytes", q.hard * 1024)
    os.chown(path, 100000, 100000)
    check_fragmented(4 << 20)
    with (path / "blocks").open("wb", buffering=0) as block:
        as_container(lambda: exhaust(lambda n: os.posix_fallocate(block.fileno(), n << 16, 65536)))
        assert quota(dev, 10000).space <= 4 << 20
        cmd.update(confirmed_bytes=cmd["target_bytes"], target_bytes=str(8 << 20), grant_revision="2")
        root_grant(state, policy, cmd)
        as_container(lambda: os.posix_fallocate(block.fileno(), 4 << 20, 65536))
    (path / "blocks").unlink()
    as_container(lambda: exhaust(lambda n: (path / str(n)).touch()))
    assert quota(dev, 10000).inodes == 64
    for file in path.iterdir():
        if file.name.isdecimal():
            file.unlink()
    persist(path / "fixture", {"retained": True})
    print("FACT kernel EDQUOT for blocks and inodes, growth succeeded")
assert json.loads((path / "fixture").read_text())["retained"]
obs, revisions, cleared = inventory(state, policy, boot=True)
assert revisions == {uid: 2} and not cleared
assert 0 < obs["root_usage"]["used_bytes"] < 1 << 20
assert 7 << 30 < obs["root_usage"]["legacy_growth_bytes"] < 8 << 30
part, = shards(state, obs, revisions, cleared)
print("INVENTORY", canonical(part).decode())
if not initial:
    check_fence()
os.close(fd)
