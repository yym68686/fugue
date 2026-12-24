# Only the fixed, previously archived shared-root image may be unlinked.
# The original archive marker remains the systemd activation interlock.
LEGACY_UNIT = "fugue-lvm-localpv-loop.service"


def legacy_interlock(archive):
    marker = STATE / "legacy-archive.json"
    drop = Path("/etc/systemd/system") / (LEGACY_UNIT + ".d") / "90-storage-archive.conf"
    require(not os.path.lexists(STATE / "legacy-archive.pending")
            and json.loads(trusted(marker).read_text()) == archive
            and trusted(drop).read_text() == "[Unit]\nConditionPathExists=!" + str(marker) + "\n"
            and unit("show", LEGACY_UNIT, "-p", "ActiveState", "--value") == "inactive"
            and not unit("show", LEGACY_UNIT, "-p", "RequiredBy", "--value")
            and not any(v["vg_name"] == "fugue-vg" for v in rows("vg", "vg_name"))
            and not list(Path("/dev/mapper").glob("fugue--vg-*")),
            "legacy service, volume group or activation gate changed")


def check_legacy_file(proof):
    image = proof["image"]
    for parent in LEGACY_IMAGE.parents:
        trusted(parent, True)
    st = trusted(LEGACY_IMAGE).lstat()
    require(st.st_nlink == 1 and st.st_ino == image["inode"] and st.st_size == image["size"]
            and st.st_blocks * 512 == proof["allocated_bytes"] and st.st_dev == ROOT_MOUNT.stat().st_dev
            and not run("losetup", "-j", str(LEGACY_IMAGE)), "legacy allocation or attachment changed")
    same_root_mount(LEGACY_IMAGE)
    return st


def detached_observation():
    # Zero-image profiles never tolerate a replacement. During the two-phase
    # handoff the old file is an isolated artifact, not part of the device ID.
    receipt = STATE / "legacy-retirement.json"
    exists = os.path.lexists(LEGACY_IMAGE)
    if not os.path.lexists(receipt):
        require(not exists, "unreviewed legacy image")
        return 0, None
    proof = json.loads(trusted(receipt).read_text())
    state = proof["state"]
    result = dict(state="detached", handles=proof["image"]["handles"],
                  plan_sha256=proof["plan_sha256"], allocated_bytes=proof["allocated_bytes"])
    if state == "retired":
        require(not exists, "retired image path reused")
        result.update(state="retired", free_before_bytes=proof["free_before_bytes"],
                      free_after_bytes=proof["free_after_bytes"])
    else:
        require(state in ("detached", "unlinking") and (exists or state == "unlinking"),
                "incomplete or unreviewed image removal")
        if exists:
            st = check_legacy_file(proof)
            if state == "unlinking" and not image_immutable():
                # Recover only the exact inode in the fsynced unlink window.
                with LEGACY_IMAGE.open("rb") as src:
                    require(os.path.samestat(st, os.fstat(src.fileno())), "legacy inode changed")
                    set_immutable(src.fileno(), True)
            require(image_immutable(), "detached artifact lost immutable protection")
    return 0, result


def forbid_image_users(st):
    # Check bind mounts across mount namespaces, mmap users and open file
    # descriptors, including readers which could postpone block reclamation.
    seen = set()
    for proc in Path("/proc").glob("[0-9]*"):
        try:
            ns = (proc / "ns/mnt").stat().st_ino
            if ns not in seen:
                for line in (proc / "mountinfo").read_bytes().splitlines():
                    require(line.split()[3] != bytes(LEGACY_IMAGE), "legacy file is bind mounted")
                seen.add(ns)
            for line in (proc / "maps").read_bytes().splitlines():
                fields = line.split(None, 5)
                if int(fields[4]) == st.st_ino:
                    major, minor = fields[3].split(b":")
                    require(os.makedev(int(major, 16), int(minor, 16)) != st.st_dev, "legacy image mapped")
            for entry in (proc / "fd").iterdir():
                try:
                    require(not os.path.samestat(st, entry.stat()), "legacy image still open")
                except FileNotFoundError:
                    continue
        except (FileNotFoundError, ProcessLookupError):
            continue


def set_immutable(fd, locked):
    flags = struct.unpack("=I", fcntl.ioctl(fd, 0x80086601, bytes(8))[:4])[0]
    updated = (flags | 0x10) if locked else (flags & ~0x10)
    fcntl.ioctl(fd, 0x40086602, struct.pack("=I", updated) + bytes(4))
    os.fsync(fd)


def unlink_legacy_image(proof):
    st = check_legacy_file(proof)
    require(image_immutable(), "expected archived immutable file")
    forbid_image_users(st)
    parent = os.open(LEGACY_IMAGE.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        name = LEGACY_IMAGE.name
        fd = os.open(name, os.O_RDONLY | os.O_NOFOLLOW, dir_fd=parent)
        try:
            require(os.path.samestat(st, os.fstat(fd)), "image replaced")
            try:
                set_immutable(fd, False)
                require(os.path.samestat(st, os.stat(name, dir_fd=parent, follow_symlinks=False))
                        and os.fstat(fd).st_nlink == 1 and not run("losetup", "-j", str(LEGACY_IMAGE)),
                        "archive changed before unlink")
                os.unlink(name, dir_fd=parent)
                require(os.fstat(fd).st_nlink == 0, "legacy inode still linked")
            finally:
                if os.fstat(fd).st_nlink:
                    set_immutable(fd, True)
        finally:
            os.close(fd)
        os.fsync(parent)
    finally:
        os.close(parent)


def root_free():
    fs = os.statvfs(ROOT_MOUNT)
    return fs.f_bavail * fs.f_frsize


def maintain_archive(policy, state, change):
    r = policy["root_directory"]
    handles = change["handles"]
    require(handles and handles == sorted(set(handles)) and all(PVC.fullmatch(h) for h in handles)
            and re.fullmatch("[a-f0-9]{64}", change["plan_sha256"]) and change["allocated_bytes"] > 0
            and change["image_inode"] > 1 and change["image_bytes"] > 0, "incomplete archive review")
    image = dict(inode=change["image_inode"], size=change["image_bytes"], handles=handles)
    previous = dict(r, legacy_image_inode=image["inode"], legacy_image_bytes=image["size"])
    clean = dict(r, legacy_image_inode=0, legacy_image_bytes=0)
    proof = dict(image=image, plan_sha256=change["plan_sha256"], allocated_bytes=change["allocated_bytes"],
                 domain_id=state["domain_id"], pool_id=state["pool_id"], node_uid=policy["node_uid"],
                 epoch=policy["node_epoch"], state="detached")
    receipt = STATE / "legacy-retirement.json"
    legacy_interlock(image)
    saved = json.loads(trusted(receipt).read_text()) if os.path.lexists(receipt) else None
    if change["action"] == "detach":
        require(r in (previous, clean) and (saved == proof or saved is None and r == previous),
                "unexpected detachment or archive identity")
        require(image_immutable(), "unprotected legacy image")
        forbid_image_users(check_legacy_file(proof))
        if saved is None:
            _, prior, _ = media(policy)
            journal(prior)
            require_shared_watch(prior)
            persist(receipt, proof)
        transition_root(policy, previous, clean, False, detach=True)
        return
    require(change["action"] == "retire" and r == clean and saved and
            all(saved[k] == v for k, v in proof.items() if k != "state"), "unapproved image removal")
    with storage_cycle_lock(timeout=60), (STATE / "grant.lock").open("a") as grants:
        fcntl.flock(grants, fcntl.LOCK_EX)
        require(read_policy() == policy and json.loads(trusted(receipt).read_text()) == saved,
                "retirement review changed")
        device, identity, _ = media(policy)
        current = journal(identity)
        require_shared_watch(identity)
        check_pod_group()
        require(unit("is-active", "k3s-agent.service") == "active"
                and unit("is-active", "fugue-node-storage.timer") == "active", "storage services unavailable")
        inventory(current, policy, boot=True)
        _, used, files = check_root_projects(device, r)
        check_root_growth(r, used, files)
        if saved["state"] == "retired":
            return
        legacy_interlock(image)
        if os.path.lexists(LEGACY_IMAGE):
            saved = dict(proof, state="unlinking", free_before_bytes=root_free())
            persist(receipt, saved)
            unlink_legacy_image(saved)
        require(saved["state"] == "unlinking" and not os.path.lexists(LEGACY_IMAGE),
                "legacy file removal not observed")
        persist(receipt, dict(saved, state="retired", free_after_bytes=root_free()))
        inventory(current, policy, boot=True)
        require_shared_watch(identity)
