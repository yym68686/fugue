# Embedded into the same isolated updater process as the v2 device readers.
import errno

ACCOUNT_TASK = "storage_account_v3"


def account_device(state):
    return ACCOUNT_TASK in state["identity"]["capabilities"]


def check_account_command(state, payload, policy):
    require(account_device(state) and policy.get("account_v3") is True, "unapproved account device")
    for key in ("node_epoch", "node_uid", "filesystem_uuid", "vg_uuid", "lv_uuid"):
        require(payload[key] == state["identity"][key], "account media mismatch")
    for key in ("pool_id", "domain_id"):
        require(payload[key] and payload[key] == state[key], "account domain mismatch")
    require(re.fullmatch(r"quota_[0-9]+_[0-9a-f]+", payload["quota_id"]), "invalid quota identity")
    member = payload["task_kind"] == "member"
    common = {"task_kind", "quota_id", "quota_generation", "project_id", "revision", "pool_id", "domain_id",
              "node_epoch", "node_uid", "filesystem_uuid", "vg_uuid", "lv_uuid"}
    numbers = {"quota_generation", "revision", "project_id"}
    if member:
        require(set(payload) == common | {"volume_id", "generation", "pvc_uid"}
                and re.fullmatch(r"vol_[0-9]+_[0-9a-f]+", payload["volume_id"])
                and PVC.fullmatch("pvc-" + payload["pvc_uid"]), "invalid member command")
        numbers.add("generation")
    else:
        require(payload["task_kind"] == "quota"
                and set(payload) == common | {"inode_limit", "target_bytes", "confirmed_bytes"}, "invalid quota command")
        numbers.update(("target_bytes", "confirmed_bytes", "inode_limit"))
    for key in numbers:
        require(re.fullmatch(r"0|[1-9][0-9]{0,18}", payload[key])
                and (key == "confirmed_bytes" or int(payload[key]) > 0), "invalid account quantity")
    project = int(payload["project_id"])
    require(project < 2**32, "invalid project")
    if not member:
        previous, target = int(payload["confirmed_bytes"]), int(payload["target_bytes"])
        require(0 <= previous < target <= 2**60 and previous % (1 << 30) == target % (1 << 30) == 0
                and int(payload["inode_limit"]) == policy["inode_limit"], "unsafe account target")
    return project


def account_identity(payload):
    return (payload["quota_id"], payload["quota_generation"], payload["project_id"])


def account_result(q, command):
    limit, inodes = int(command["target_bytes"]), int(command["inode_limit"])
    require(q.soft == q.isoft == 0 and q.hard * 1024 == limit and q.ihard == inodes
            and q.space <= limit and q.inodes <= inodes, "account quota drift")
    return dict(quota_id=command["quota_id"], project_id=int(command["project_id"]),
                revision=int(command["revision"]), limit_bytes=limit, inode_limit=inodes,
                used_bytes=q.space, inodes_used=q.inodes)


def empty_project(q):
    return q.inodes == q.space == q.hard == q.ihard == q.soft == q.isoft == 0


def apply_account_limit(state, policy, payload, project, device):
    path = STATE / f"quota-{project}.json"
    saved = json.loads(trusted(path).read_text()) if path.exists() else None
    revision, prior, target = (int(payload[k]) for k in ("revision", "confirmed_bytes", "target_bytes"))
    q = quota(device, project, allow_empty=True)
    if saved:
        old = saved["command"]
        require(account_identity(old) == account_identity(payload), "project reuse prohibited")
        if payload == old:
            if saved["complete"] or q.hard * 1024 == target:
                account_result(q, payload)
                if not saved["complete"]:
                    persist(path, dict(command=payload, complete=True))
                return
        else:
            require(saved["complete"] and revision == int(old["revision"]) + 1
                    and prior == int(old["target_bytes"]), "stale or conflicting account order")
    else:
        require(revision == 1 and prior == 0, "missing prior account journal")
    if prior == 0:
        require(empty_project(q), "project already in use")
    else:
        account_result(q, dict(payload, target_bytes=str(prior)))
    persist(path, dict(command=payload, complete=False))
    require(mount_identity(ROOT, policy)[0] == device, "changed mount before quota delivery")
    run("setquota", "-P", str(project), "0", str(target // 1024), "0", str(policy["inode_limit"]), str(ROOT))
    account_result(quota(device, project), payload)
    require(mount_identity(ROOT, policy)[0] == device, "changed account mount")
    persist(path, dict(command=payload, complete=True))


def attach_account_member(state, policy, payload, project, device):
    proof = json.loads(trusted(STATE / f"quota-{project}.json").read_text())
    command = proof["command"]
    require(proof["complete"] and check_account_command(state, command, policy) == project
            and account_identity(command) == account_identity(payload)
            and command["revision"] == payload["revision"], "unverified account grant")
    q = quota(device, project)
    account_result(q, command)
    uid = payload["pvc_uid"]
    fd, st = entry_fd(uid)
    try:
        path = STATE / f"member-{uid}.json"
        backend = backend_id(state["identity"], project, st.st_ino)
        saved = json.loads(trusted(path).read_text()) if path.exists() else None
        actual, flags, raw = project_flags(fd)
        if saved:
            require(saved["command"] == payload and saved["backend"] == backend, "member identity changed")
            if saved["complete"]:
                require(actual == project and flags & PROJECT_INHERIT, "member lost project assignment")
                return
        require(not os.listdir(fd) and (actual == 0 or saved and actual == project), "unapproved directory")
        if actual == 0:
            require(q.space + 4096 <= int(command["target_bytes"]) and q.inodes < q.ihard,
                    "insufficient account capacity for directory")
            persist(path, dict(command=payload, backend=backend, complete=False))
            attrs = bytearray(raw)
            struct.pack_into("=I", attrs, 0, flags | PROJECT_INHERIT)
            struct.pack_into("=I", attrs, 12, project)
            fcntl.ioctl(fd, FSSETXATTR, attrs)
            os.fsync(fd)
        actual, flags, _ = project_flags(fd)
        require(actual == project and flags & PROJECT_INHERIT and not os.listdir(fd)
                and mount_identity(ROOT, policy)[0] == device
                and os.path.samestat(st, (ROOT / "volumes" / ("pvc-" + uid)).lstat()), "directory readback failed")
        persist(path, dict(command=payload, backend=backend, complete=True))
    finally:
        os.close(fd)


def execute_account(state, policy, payload):
    project = check_account_command(state, payload, policy)
    device, identity, _ = media(policy)
    require(identity == state["identity"], "account registration changed")
    if payload["task_kind"] == "member":
        attach_account_member(state, policy, payload, project, device)
    else:
        apply_account_limit(state, policy, payload, project, device)


# Linux if_nextdqblk appends the project ID after dqb_valid. Enumerating
# nonzero IDs also detects a configured quota whose local journal was lost.
class NextProjectQuota(ctypes.Structure):
    _fields_ = ProjectQuota._fields_ + [("project", ctypes.c_uint32)]


def account_projects(device):
    result, cursor = {}, 1
    libc = ctypes.CDLL(None, use_errno=True)
    get_next = ctypes.c_uint((0x800009 << 8) | 2)
    while cursor < 2**32:
        q = NextProjectQuota()
        if libc.quotactl(get_next, os.fsencode(device), ctypes.c_uint(cursor), ctypes.byref(q)):
            if ctypes.get_errno() == errno.ENOENT:
                break
            raise OSError(ctypes.get_errno(), "cannot enumerate workspace project quotas")
        require(q.valid & 15 == 15 and q.project >= cursor, "invalid workspace quota enumeration")
        if not empty_project(q):
            require(len(result) < 10000, "too many workspace quotas")
            result[q.project] = q
        cursor = q.project + 1
    return result


def account_inventory(state, policy, device, boot):
    # Exactly one quotactl read per project, even with thousands of members.
    require(not any(STATE.glob("project-*.json")), "legacy journal on account device")
    observed = account_projects(device)
    accounts, grants, members = [], {}, []
    for path in sorted(STATE.glob("quota-*.json")):
        proof = json.loads(trusted(path).read_text())
        cmd = proof["command"]
        project = check_account_command(state, cmd, policy)
        require(cmd["task_kind"] == "quota" and path.name == f"quota-{project}.json", "wrong account journal")
        q = observed.pop(project, ProjectQuota())
        if not proof["complete"]:
            if q.hard * 1024 == int(cmd["target_bytes"]):
                account_result(q, cmd)
                if not boot:
                    persist(path, dict(command=cmd, complete=True))
            elif int(cmd["confirmed_bytes"]) == 0:
                require(empty_project(q), "unknown initial quota")
                continue
            else:
                cmd = dict(cmd, revision=str(int(cmd["revision"]) - 1), target_bytes=cmd["confirmed_bytes"])
        accounts.append(account_result(q, cmd))
        grants[project] = cmd

    require(not observed, "project quota without an account journal")
    pending = set(STATE.glob("member-*.json"))
    volumes, backends = set(), set()
    for entry in sorted((ROOT / "volumes").iterdir()):
        match = PVC.fullmatch(entry.name)
        require(match, "unexpected account entry")
        uid = match[1]
        fd, st = entry_fd(uid)
        try:
            project, flags, _ = project_flags(fd)
            path = STATE / f"member-{uid}.json"
            proof = json.loads(trusted(path).read_text()) if path in pending else None
            pending.discard(path)
            if project == 0:
                require(not os.listdir(fd) and (not proof or not proof["complete"]), "unassigned member drift")
                if proof:
                    cmd = proof["command"]
                    expected = check_account_command(state, cmd, policy)
                    require(cmd["pvc_uid"] == uid and proof["backend"] == backend_id(state["identity"], expected, st.st_ino),
                            "pending member replaced")
                continue
            require(proof and project in grants and flags & PROJECT_INHERIT, "unknown member or missing inheritance")
            cmd = proof["command"]
            backend = backend_id(state["identity"], project, st.st_ino)
            require(check_account_command(state, cmd, policy) == project and cmd["task_kind"] == "member"
                    and cmd["pvc_uid"] == uid and backend == proof["backend"]
                    and account_identity(cmd) == account_identity(grants[project])
                    and int(cmd["revision"]) <= int(grants[project]["revision"])
                    and cmd["volume_id"] not in volumes and backend not in backends, "invalid member identity")
            volumes.add(cmd["volume_id"])
            backends.add(backend)
            if not proof["complete"]:
                require(not os.listdir(fd), "unfinished member received writes")
                if not boot:
                    persist(path, dict(command=cmd, backend=backend, complete=True))
            members.append(dict(quota_id=cmd["quota_id"], project_id=project, pvc_uid=uid,
                                backend_id=backend, volume_id=cmd["volume_id"], generation=int(cmd["generation"])))
        finally:
            os.close(fd)
    require(not pending, "missing registered account directory")
    return accounts, members
