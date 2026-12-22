# Optional single-project profile. Only the explicitly enrolled worker may
# use its root filesystem. No device discovery, mount or formatting here.
ROOT_PROJECT = "root_project_v1"
ROOT_MOUNT = Path("/")
POD_GROUP = Path("/sys/fs/cgroup/kubepods.slice")
LEGACY_IMAGE = Path("/var/lib/fugue/lvm-localpv/fugue-vg.img")
PRODUCT_UUID = Path("/sys/class/dmi/id/product_uuid")


def host_identity():
    product = PRODUCT_UUID.read_text().strip().lower()
    require(re.fullmatch("[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}", product)
            and len(set(product.replace("-", ""))) > 1, "invalid firmware UUID")
    return hashlib.sha256(product.encode("ascii")).hexdigest()


def root_policy(policy):
    r = policy["root_directory"]
    required = {"directory_inode", "host_reserve_bytes", "budget_bytes", "inode_limit",
                "legacy_image_inode", "legacy_image_bytes"}
    require(isinstance(r, dict) and set(r) == required | {"system_uuid_sha256"}
            and r["system_uuid_sha256"] == host_identity()
            and all(type(r[k]) is int and 0 <= r[k] <= 2**60 for k in required),
            "invalid directory budget")
    require(not {"account_v3", "dedicated_v2", "vg_name", "vg_uuid", "elastic_lv_uuid",
                 "approved_pv_uuids", "elastic_bytes"}.intersection(policy)
            and policy.get("directory_driver_verified") is True
            and policy.get("pod_fence_verified") is True
            and policy.get("exclusive_project_ids_verified") is True,
            "root directory profile is not approved")
    require(r["directory_inode"] > 1 and r["host_reserve_bytes"] >= 5 << 30
            and r["budget_bytes"] > 0 and r["budget_bytes"] % 4096 == 0
            and r["inode_limit"] == policy["inode_limit"]
            and ((r["legacy_image_bytes"] == 0 and r["legacy_image_inode"] == 0)
                 or (r["legacy_image_bytes"] > 0 and r["legacy_image_inode"] > 1)),
            "invalid directory allocation or host reserve")


def control_mount(policy):
    return ROOT_MOUNT if "root_directory" in policy else ROOT


def same_root_mount(path):
    # Comparing st_dev alone would also accept a same-device bind mount.
    def mount_id(p):
        fd = os.open(p, os.O_PATH | os.O_NOFOLLOW)
        try:
            rows = Path(f"/proc/self/fdinfo/{fd}").read_text().splitlines()
            value, = [row.split()[1] for row in rows if row.startswith("mnt_id:")]
            return value
        finally:
            os.close(fd)
    require(mount_id(path) == mount_id(ROOT_MOUNT), "directory mount changed")


def check_directory(r):
    for parent in ROOT.parents:
        trusted(parent, True)
    trusted(ROOT, True)
    base = trusted(ROOT / "volumes", True)
    same_root_mount(base)
    require(base.stat().st_ino == r["directory_inode"], "directory identity changed")
    return base


def legacy_growth(r):
    if not r["legacy_image_bytes"]:
        require(not os.path.lexists(LEGACY_IMAGE), "unreviewed legacy image")
        return 0
    st = LEGACY_IMAGE.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_uid == 0 and st.st_nlink == 1
            and LEGACY_IMAGE.resolve(strict=True) == LEGACY_IMAGE
            and st.st_size == r["legacy_image_bytes"] and st.st_ino == r["legacy_image_inode"],
            "legacy image identity or capacity changed")
    same_root_mount(LEGACY_IMAGE)
    return max(0, st.st_size - st.st_blocks * 512)


def root_media(policy, number):
    r = policy["root_directory"]
    require(r["system_uuid_sha256"] == host_identity(), "host identity changed")
    check_directory(r)
    legacy_growth(r)
    fs = os.statvfs(ROOT_MOUNT)
    total = fs.f_blocks * fs.f_frsize
    require(fs.f_frsize == 4096 and total >= r["host_reserve_bytes"] + r["budget_bytes"]
            and fs.f_files >= r["inode_limit"], "root too small for delegated capacity")
    identity = dict(runtime_id=policy["runtime_id"], cluster_id=policy["cluster_id"],
                    node_name=policy["node_name"], node_uid=policy["node_uid"],
                    node_epoch=policy["node_epoch"], filesystem_uuid=policy["filesystem_uuid"],
                    device_number=f"{os.major(number)}:{os.minor(number)}",
                    driver_version=policy["driver_version"], root_directory=r,
                    capabilities=sorted(["boot_guard", EAGER_ALLOCATION, "ext4_project", "idmap",
                                         ROOT_PROJECT, "storage_grant_v2"]),
                    pv_uuids=[], vg_uuid="", lv_uuid="")
    return identity, dict(vg_uuid="", vg_bytes=0, vg_free_bytes=0, extent_bytes=0,
                          elastic_device_bytes=total, thick_verified=False, volumes=[])


def check_root_growth(r, q):
    # Recheck at the writer, after locking out competing local expansion.
    # An approved logical limit is not an allocation of blocks.
    fs = os.statvfs(ROOT_MOUNT)
    reserve = max(r["host_reserve_bytes"], (fs.f_blocks * fs.f_frsize + 9) // 10)
    require(fs.f_bavail * fs.f_frsize - legacy_growth(r) - reserve >= r["budget_bytes"] - q.space
            and fs.f_favail - fs.f_files // 10 >= r["inode_limit"] - q.inodes,
            "root headroom insufficient for authorized growth")


def root_usage(data, r):
    require(len(data["volumes"]) <= 1, "more than one root project")
    v = data["volumes"][0] if data["volumes"] else {}
    return dict(legacy_growth_bytes=legacy_growth(r),
                used_bytes=v.get("used_bytes", 0), used_inodes=v.get("inodes_used", 0))


def check_pod_group():
    # The updater, K3s supervisor and recovery access must live outside
    # the supervised workload hierarchy. Do not accept a host cgroup path
    # configured by a tenant or a path to the root of the cgroup tree.
    group = POD_GROUP
    require(group.resolve(strict=True) == group
            and (group / "cgroup.freeze").read_text().strip() == "0"
            and "frozen 0" in (group / "cgroup.events").read_text().splitlines()
            and "/kubepods.slice" not in Path("/proc/self/cgroup").read_text(),
            "a separate active cgroup v2 workload hierarchy is required")


def freeze_pods():
    # Last-resort node-local containment. A kubelet stop alone leaves open
    # files in existing containers. A frozen cgroup covers those processes,
    # their descendants and new arrivals. Never freeze the host filesystem.
    group = POD_GROUP
    require(group.resolve(strict=True) == group
            and "/kubepods.slice" not in Path("/proc/self/cgroup").read_text(),
            "untrusted workload cgroup")
    (group / "cgroup.freeze").write_text("1")
    for _ in range(100):
        if "frozen 1" in (group / "cgroup.events").read_text().splitlines():
            return
        time.sleep(.05)
    raise RuntimeError("workload cgroup freeze unconfirmed; keep node isolated")


def check_root_projects(device, r):
    # Do not walk the system disk or all processes in the watchdog loop.
    # A grant journal is atomically replaced on either side of setquota.
    # During that interval only the old and new exact ceilings are legal.
    base = check_directory(r)
    entries = list(base.iterdir())
    require(len(entries) <= 1, "only one directory allowed")
    proofs = {int(p.stem.split("-")[1]): p for p in STATE.glob("project-*.json")}
    for path in entries:
        matched = PVC.fullmatch(path.name)
        require(matched, "unexpected directory entry")
        fd, st = entry_fd(matched[1])
        try:
            project, flags, _ = project_flags(fd)
            if project == 0:
                require(not os.listdir(fd), "unassigned project is not empty")
                continue
            require(project in proofs and flags & PROJECT_INHERIT, "unexpected root project")
            proof = json.loads(trusted(proofs.pop(project)).read_text())
            cmd = proof["command"]
            require(cmd["pvc_uid"] == matched[1] and int(cmd["project_id"]) == project
                    and proof["backend"] == backend_id(cmd, project, st.st_ino),
                    "live project identity changed")
            q = quota(device, project, allow_empty=True)
            target = int(cmd["target_bytes"])
            limits = {target}
            if not proof["complete"]:
                limits.add(int(cmd["confirmed_bytes"]))
            require(q.hard * 1024 in limits and target <= r["budget_bytes"]
                    and q.soft == q.isoft == 0
                    and (q.ihard == r["inode_limit"] or (not q.hard and not q.ihard)),
                    "live quota changed")
        finally:
            os.close(fd)
    for project, path in proofs.items():
        # A detached directory may still have open, unlinked inodes.
        # A missing path is safe only after verified offline clearance.
        q = quota(device, project, allow_empty=True)
        require(q.hard == q.ihard == q.soft == q.isoft == q.space == q.inodes == 0,
                "granted directory lost")
        proof = json.loads(trusted(path).read_text())
        require(not proof["complete"] or not entries or
                entries[0].name != "pvc-" + proof["command"]["pvc_uid"], "project cleared on live directory")


def root_grant(state, policy, payload):
    # Never hold this lock over a control-plane call. The guard observes
    # either a complete transaction or a durable interrupted journal.
    with (STATE / "grant.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        require(not (STATE / "fenced").exists(), "node is fenced")
        check_pod_group()
        execute_grant(state, policy, payload)
