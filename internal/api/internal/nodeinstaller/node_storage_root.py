# Optional root project profile. Only the explicitly enrolled worker may
# use its root filesystem. No device discovery, mount or formatting here.
ROOT_PROJECT = "root_project_v1"
ROOT_SHARED = "root_shared_v2"
WATCH_PROOF = Path("/run/fugue-node-storage-watch.json")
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
    require(isinstance(r, dict) and set(r) - {"sharing"} == required | {"system_uuid_sha256"}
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
    if "sharing" in r:
        s = r["sharing"]
        require(isinstance(s, dict) and set(s) == {"max_volumes", "volume_limit_bytes",
                "protected_project_id", "protected_bytes"} and all(type(x) is int for x in s.values()),
                "explicit shared project limits required")
        cap, project, protected = s["volume_limit_bytes"], s["protected_project_id"], s["protected_bytes"]
        require(2 <= s["max_volumes"] <= 64 and 4096 <= cap and cap % 4096 == 0
                and cap * s["max_volumes"] <= 2**60
                and 0 <= protected < r["budget_bytes"] and protected <= cap and protected % 4096 == 0
                and ((project == protected == 0) or (10000 <= project < 1048576 and protected > 0)),
                "invalid shared project ceilings")


def root_slots(r):
    return r.get("sharing", {}).get("max_volumes", 1)


def root_limits(r, projects):
    # Each journal holds the maximum exposure even between setquota and
    # readback. Unlinked files do not release an outstanding quota.
    s = r.get("sharing", {})
    protected = s.get("protected_project_id", 0)
    total = s.get("protected_bytes", 0)
    require(len(projects) <= root_slots(r), "too many projects")
    for project, limit in projects.items():
        require(10000 <= project < 1048576 and limit > 0 and limit % 4096 == 0, "invalid project grant")
        if project == protected:
            require(limit <= s["protected_bytes"], "protected quota exceeded")
        else:
            require(limit <= s.get("volume_limit_bytes", r["budget_bytes"]), "service limit exceeded")
            total += limit
    require(total <= r["budget_bytes"], "shared write budget exhausted")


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
    return legacy_observation(r)[0]


def legacy_observation(r):
    if not r["legacy_image_bytes"]:
        return detached_observation()
    st = LEGACY_IMAGE.lstat()
    require(stat.S_ISREG(st.st_mode) and st.st_uid == 0 and st.st_nlink == 1
            and LEGACY_IMAGE.resolve(strict=True) == LEGACY_IMAGE
            and st.st_size == r["legacy_image_bytes"] and st.st_ino == r["legacy_image_inode"],
            "legacy image identity or capacity changed")
    same_root_mount(LEGACY_IMAGE)
    archived = STATE / "legacy-archive.json"
    if os.path.lexists(archived):
        marker = json.loads(trusted(archived).read_text())
        require(marker["inode"] == st.st_ino and marker["size"] == st.st_size and image_immutable()
                and not run("losetup", "-j", str(LEGACY_IMAGE)),
                "archived legacy storage is no longer isolated")
        return 0, dict(state="archived", handles=marker["handles"], allocated_bytes=st.st_blocks * 512)
    return max(0, st.st_size - st.st_blocks * 512), None


def root_media(policy, number):
    r = policy["root_directory"]
    require(r["system_uuid_sha256"] == host_identity(), "host identity changed")
    check_directory(r)
    legacy_growth(r)
    fs = os.statvfs(ROOT_MOUNT)
    total = fs.f_blocks * fs.f_frsize
    require(fs.f_frsize == 4096 and total >= r["host_reserve_bytes"] + r["budget_bytes"]
            and fs.f_files >= r["inode_limit"] * root_slots(r), "root too small for delegated capacity")
    identity = dict(runtime_id=policy["runtime_id"], cluster_id=policy["cluster_id"],
                    node_name=policy["node_name"], node_uid=policy["node_uid"],
                    node_epoch=policy["node_epoch"], filesystem_uuid=policy["filesystem_uuid"],
                    device_number=f"{os.major(number)}:{os.minor(number)}",
                    driver_version=policy["driver_version"], root_directory=r,
                    capabilities=sorted(["boot_guard", EAGER_ALLOCATION, "ext4_project", "idmap",
                                         ROOT_PROJECT, "storage_grant_v2"]),
                    pv_uuids=[], vg_uuid="", lv_uuid="")
    if "sharing" in r:
        identity["capabilities"] = sorted(identity["capabilities"] + [ROOT_SHARED])
    return identity, dict(vg_uuid="", vg_bytes=0, vg_free_bytes=0, extent_bytes=0,
                          elastic_device_bytes=total, thick_verified=False, volumes=[])


def check_root_growth(r, used, inodes):
    # Recheck at the writer, after locking out competing local expansion.
    # An approved logical limit is not an allocation of blocks.
    fs = os.statvfs(ROOT_MOUNT)
    reserve = max(r["host_reserve_bytes"], (fs.f_blocks * fs.f_frsize + 9) // 10)
    require(fs.f_bavail * fs.f_frsize - legacy_growth(r) - reserve >= r["budget_bytes"] - used
            and fs.f_favail - fs.f_files // 10 >= r["inode_limit"] * root_slots(r) - inodes,
            "root headroom insufficient for authorized growth")


def root_usage(data, r):
    rows = data["volumes"]
    grants = {v["project_id"]: v["limit_bytes"] for v in rows}
    require(len(grants) == len(rows), "duplicate root project")
    root_limits(r, grants)
    growth, archive = legacy_observation(r)
    usage = dict(legacy_growth_bytes=growth,
                 used_bytes=sum(v["used_bytes"] for v in rows), used_inodes=sum(v["inodes_used"] for v in rows))
    if archive is not None:
        usage["archive"] = archive
    return usage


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
    require(len(entries) <= root_slots(r), "unexpected directory count")
    grants, unassigned = {}, set()
    used = inodes = 0
    proofs = {int(p.stem.split("-")[1]): p for p in STATE.glob("project-*.json")}
    for path in entries:
        matched = PVC.fullmatch(path.name)
        require(matched, "unexpected directory entry")
        fd, st = entry_fd(matched[1])
        try:
            project, flags, _ = project_flags(fd)
            if project == 0:
                require(not os.listdir(fd), "unassigned project is not empty")
                unassigned.add(matched[1])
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
            require(q.hard * 1024 in limits and 0 < target <= r["budget_bytes"]
                    and q.soft == q.isoft == 0
                    and (q.ihard == r["inode_limit"] or (not q.hard and not q.ihard)),
                    "live quota changed")
            require(q.space <= target and q.inodes <= r["inode_limit"], "quota readback exceeded")
            grants[project] = max(limits)
            used += q.space
            inodes += q.inodes
        finally:
            os.close(fd)
    for project, path in proofs.items():
        # A detached directory may still have open, unlinked inodes.
        # A missing path is safe only after verified offline clearance.
        q = quota(device, project, allow_empty=True)
        require(q.hard == q.ihard == q.soft == q.isoft == q.space == q.inodes == 0,
                "granted directory lost")
        proof = json.loads(trusted(path).read_text())
        require(not proof["complete"] or proof["command"]["pvc_uid"] not in unassigned,
                "project cleared on live directory")
    root_limits(r, grants)
    return grants, used, inodes


def require_shared_watch(identity):
    if ROOT_SHARED not in identity["capabilities"]:
        return
    # A self-update does not replace the already running monitor. A newly
    # enrolled shared profile cannot report or issue until that exact guard runs.
    witness = json.loads(trusted(WATCH_PROOF).read_text())
    main = run("systemctl", "show", "fugue-node-storage-guard.service", "-p", "MainPID", "--value")
    require(main != "0" and main == str(witness["pid"])
            and witness["digest"] == hashlib.sha256(canonical(identity)).hexdigest(),
            "shared storage guard not active")


def extend_root(policy, device, identity, *, detach=False):
    # Operator has atomically staged an approved config. Never adopt another
    # directory, runtime, disk or epoch. Only the enrollment changes here.
    r = identity["root_directory"]
    s = r["sharing"]
    require(s["protected_project_id"] and not (STATE / "fenced").exists(), "protected project required")
    with (STATE / "grant.lock").open("a") as grants:
        fcntl.flock(grants, fcntl.LOCK_EX)
        state = json.loads(trusted(STATE / "node.json").read_text())
        was = state["identity"]
        prior = was["root_directory"]
        existing = prior.get("sharing")
        if existing:
            require(s["max_volumes"] >= existing["max_volumes"] and
                    s == dict(existing, max_volumes=s["max_volumes"]), "protected slice changed")
        if detach:
            require(existing and prior["legacy_image_bytes"] and
                    identity == dict(was, root_directory=dict(prior, legacy_image_inode=0, legacy_image_bytes=0)),
                    "detachment can only clear the legacy fingerprint")
        else:
            require(prior["budget_bytes"] < r["budget_bytes"] and s["protected_bytes"] <= prior["budget_bytes"]
                    and identity == dict(was, root_directory=dict(prior, sharing=s, budget_bytes=r["budget_bytes"]),
                                        capabilities=was["capabilities"] if existing else sorted(was["capabilities"] + [ROOT_SHARED])),
                    "shared profile changed a protected enrollment property")
        require(state["domain_id"] and state["pool_id"], "missing pool registration")
        check_pod_group()
        projects, used, files = check_root_projects(device, prior)
        p = s["protected_project_id"]
        require(p in projects and (existing or set(projects) == {p}) and projects[p] <= s["protected_bytes"]
                and all(json.loads(trusted(STATE / f"project-{i}.json").read_text())["complete"]
                        for i in projects), "each grant must match a complete journal")
        check_root_growth(r, used, files)
        state["identity"] = identity
        inventory(state, policy, boot=True)
        persist(STATE / "node.json", state)


def root_grant(state, policy, payload):
    # Never hold this lock over a control-plane call. The guard observes
    # either a complete transaction or a durable interrupted journal.
    with (STATE / "grant.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        require(not (STATE / "fenced").exists(), "node is fenced")
        check_pod_group()
        execute_grant(state, policy, payload)


def image_immutable():
    with LEGACY_IMAGE.open("rb") as f:
        # FS_IOC_GETFLAGS, FS_IMMUTABLE_FL on the enrolled 64-bit Linux node.
        return bool(struct.unpack("=I", fcntl.ioctl(f.fileno(), 0x80086601, bytes(8))[:4])[0] & 0x10)


def unit(*args):
    return subprocess.check_output(["systemctl", *args], text=True, timeout=150).strip()


def archive_legacy(r, handles, dry):
    # There is no format, resize or volume removal path. Only the complete
    # retired set on the previously enrolled, sparse file may go offline.
    marker = STATE / "legacy-archive.json"
    require(r["legacy_image_bytes"] and handles and len(set(handles)) == len(handles)
            and all(PVC.fullmatch(h) for h in handles), "exact retired volume set required")
    legacy_growth(r)
    record = dict(inode=r["legacy_image_inode"], size=r["legacy_image_bytes"], handles=sorted(handles))
    if os.path.lexists(marker):
        require(json.loads(trusted(marker).read_text()) == record, "archive record differs")
        return
    name = "fugue-lvm-localpv-loop.service"
    folder = Path("/etc/systemd/system") / (name + ".d")
    drop = folder / "90-storage-archive.conf"
    gate = "[Unit]\nConditionPathExists=!" + str(marker) + "\n"
    trusted(folder.parent, True)
    if os.path.lexists(folder):
        trusted(folder, True)
    if os.path.lexists(drop):
        require(trusted(drop).read_text() == gate, "unexpected legacy service policy")
    image = str(LEGACY_IMAGE)
    pending = STATE / "legacy-archive.pending"
    recovery = os.path.lexists(pending)
    if recovery:
        require(json.loads(trusted(pending).read_text()) == record, "archive attempt differs")
    loop = run("losetup", "-j", image, "-l", "-n", "-O", "NAME,OFFSET,SIZELIMIT,RO,AUTOCLEAR").split()
    if loop:
        require(len(loop) == 5 and re.fullmatch(r"/dev/loop[0-9]+", loop[0])
                and loop[1:] == ["0"] * 4, "legacy loop identity changed")
        pv = rows("pv", "pv_name,vg_name", "--select", "vg_name=fugue-vg")
        require(len(pv) == 1 and pv[0]["pv_name"] == loop[0] and pv[0]["vg_name"] == "fugue-vg",
                "unexpected legacy volume group")
        volumes = rows("lv", "lv_name,lv_attr,lv_device_open,origin,pool_lv,devices", "-a", "fugue-vg")
        require(sorted(v["lv_name"] for v in volumes) == sorted(handles), "unreviewed legacy volume")
        for v in volumes:
            require(not v["origin"] and not v["pool_lv"] and v["lv_attr"].startswith("-")
                    and v["devices"].startswith(loop[0] + "(") and v["lv_device_open"] != "open"
                    and v["lv_attr"][5] == "-", "legacy volume is open or not linear")
            if not recovery or v["lv_attr"][4] == "a":
                # Read-only full ext4 verification, including the shutdown state.
                path = "/dev/mapper/fugue--vg-" + v["lv_name"].replace("-", "--")
                require(stat.S_ISBLK(os.stat(path).st_mode), "legacy mapper unavailable")
                run("e2fsck", "-fn", path)
        require(not unit("show", name, "-p", "RequiredBy", "--value"), "dependent host units")
    else:
        require(recovery, "original loop unavailable")
    if dry:
        return
    if not recovery:
        persist(pending, record)
    folder.mkdir(exist_ok=True, mode=0o755)
    trusted(folder, True)
    persist(drop, gate, raw=True)
    unit("daemon-reload")
    unit("stop", name)
    require(unit("show", name, "-p", "ActiveState", "--value") == "inactive",
            "legacy activation still enabled")
    if loop and run("losetup", "-j", image):
        # The unit may also detach the loop. If not, require every device
        # to be inactive, independently of its service exit status.
        require(all(v["lv_attr"][4:6] == "--" for v in rows("lv", "lv_attr", "-a", "fugue-vg")),
                "legacy block device still active")
        require(not list((Path("/sys/class/block") / Path(loop[0]).name / "holders").iterdir()),
                "legacy device still has holders")
        require(run("losetup", "-j", image, "-l", "-n", "-O", "NAME") == loop[0], "loop changed")
        run("losetup", "-d", loop[0])
    require(not run("losetup", "-j", image), "legacy image still attached")
    legacy_growth(r)
    run("chattr", "+i", image)
    require(image_immutable(), "legacy write protection failed")
    persist(marker, record)
    require(legacy_growth(r) == 0, "legacy isolation failed")
    pending.unlink(missing_ok=True)


def expand_root(policy, change, dry):
    r = policy["root_directory"]
    requested = dict(r, budget_bytes=change["budget_bytes"],
                     sharing=dict(r["sharing"], max_volumes=change["max_volumes"]))
    prev = dict(r, budget_bytes=change["previous_budget_bytes"],
                sharing=dict(r["sharing"], max_volumes=change["previous_max_volumes"]))
    require(r in (prev, requested) and requested["budget_bytes"] > prev["budget_bytes"]
            and root_slots(requested) >= root_slots(prev), "unexpected root budget transition")
    transition_root(policy, prev, requested, dry)


def transition_root(policy, prev, requested, dry, *, detach=False):
    r = policy["root_directory"]
    after = dict(policy, root_directory=requested)
    root_policy(after)
    device, identity, _ = media(after)
    _, old, _ = media(dict(policy, root_directory=prev))
    check_pod_group()
    with (STATE / "grant.lock").open("a") as grants:
        fcntl.flock(grants, fcntl.LOCK_SH)
        projects, used, files = check_root_projects(device, r)
        require(requested["sharing"]["protected_project_id"] in projects, "protected writer missing")
        check_root_growth(requested, used, files)
    agent, guard = "k3s-agent.service", "fugue-node-storage-guard.service"
    timer = "fugue-node-storage.timer"
    require(unit("show", agent, "-p", "KillMode", "--value") == "process", "agent restart affects workloads")
    if dry:
        require_shared_watch(old)
        return
    restart_timer = unit("show", timer, "-p", "ActiveState", "--value") == "active"
    if restart_timer:
        unit("stop", timer)
    try:
        # Verifying rejects the old inventory. A finished oneshot may stay
        # failed until the timer resumes. Hold the writer lock through both
        # replacements, including recovery after only the journal advanced.
        with storage_cycle_lock(timeout=60):
            require(read_policy() == policy, "storage policy changed during extension")
            current = json.loads(trusted(STATE / "node.json").read_text())["identity"]
            if current == old:
                extend_root(after, device, identity, detach=detach)
            journal(identity)
            persist(CONFIG, {k: v for k, v in after.items() if k != "_eager_allocation"})
            require(read_policy() == after, "configuration readback differs")
        witness = json.loads(trusted(WATCH_PROOF).read_text()) if WATCH_PROOF.exists() else {}
        if witness.get("digest") != hashlib.sha256(canonical(identity)).hexdigest():
            unit("restart", guard, agent)
        require_shared_watch(identity)
        require(unit("is-active", agent) == "active", "node agent unavailable")
        check_pod_group()
    finally:
        if restart_timer:
            unit("start", timer)


def maintain_root(policy):
    change = json.loads(os.environ["FUGUE_NODE_UPDATE_TASK_POLICY_JSON"])
    dry = os.environ["FUGUE_NODE_UPDATE_TASK_DRY_RUN"]
    require(dry in ("true", "false") and "sharing" in policy["root_directory"]
            and change["node_uid"] == policy["node_uid"] and change["epoch"] == policy["node_epoch"]
            and change["boot_id"] == Path("/proc/sys/kernel/random/boot_id").read_text().strip(),
            "unreviewed target or boot")
    trusted(STATE, True)
    state = json.loads(trusted(STATE / "node.json").read_text())
    require(state["pool_id"] == change["pool_id"] and state["domain_id"] and not (STATE / "fenced").exists(),
            "storage pool changed or fenced")
    if change["action"] == "expand":
        expand_root(policy, change, dry == "true")
    elif change["action"] in ("detach", "retire"):
        require(dry == "false", "retirement requires the reviewed transition")
        maintain_archive(policy, state, change)
    else:
        require(change["action"] == "archive", "unsupported storage task")
        _, identity, _ = media(policy)
        journal(identity)
        require_shared_watch(identity)
        check_pod_group()
        archive_legacy(policy["root_directory"], change["handles"], dry == "true")
    print("verified", change["action"], "dry_run=" + dry, "pool=" + state["pool_id"],
          "budget=" + str(read_policy()["root_directory"]["budget_bytes"]))
