"""Identity-bound local Retain volume retirement. Never accepts a shell command."""

import contextlib
import ctypes
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import stat
import struct
import subprocess
import sys
import tempfile
import time


def beneath(path, root):
    return path == root or path.startswith(root.rstrip("/") + "/")


def read(path):
    with open(path, encoding="utf-8") as stream:
        return stream.read().strip()


def identity():
    return {"hostname": socket.gethostname(), "machine_id": read("/etc/machine-id"),
            "boot_id": read("/proc/sys/kernel/random/boot_id")}


def validate_path(path, root):
    # One direct child of the explicitly selected storage root, never a broad
    # directory. Reject symlink parents as well as a linked target.
    if (not path.startswith("/") or not root.startswith("/") or
            os.path.normpath(path) != path or os.path.normpath(root) != root or
            len(root.split("/")) < 4 or os.path.dirname(path) != root or
            os.path.realpath(root) != root or os.path.realpath(path) != path):
        raise ValueError("unsafe storage root, target path or symlink")
    current = "/"
    for component in root.strip("/").split("/"):
        current = os.path.join(current, component)
        info = os.lstat(current)
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise ValueError("storage parent is not a real directory")
    if os.path.lexists(path):
        info = os.lstat(path)
        if not stat.S_ISDIR(info.st_mode) or stat.S_ISLNK(info.st_mode):
            raise ValueError("volume target is not a real directory")


def scan_tree(path, project=None):
    before = os.lstat(path)
    if not stat.S_ISDIR(before.st_mode):
        raise ValueError("target is not a directory")
    digest = hashlib.sha256()
    allocated = files = 0
    pending = [(path, "")]
    seen = set()
    while pending:
        current, relative = pending.pop()
        info = os.lstat(current)
        mode = info.st_mode
        if (info.st_dev != before.st_dev or stat.S_ISLNK(mode) or
                not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)) or
                stat.S_ISREG(mode) and info.st_nlink != 1):
            raise ValueError("linked, shared, special or cross-device entry in volume")
        if project is not None:
            project.check_entry(current, info)
        key = (info.st_dev, info.st_ino)
        if key in seen:
            raise ValueError("duplicate inode in volume")
        seen.add(key)
        files += 1
        if files > 500000:
            raise ValueError("volume metadata scan exceeds safety bound")
        allocated += info.st_blocks * 512
        record = [relative, info.st_dev, info.st_ino, mode, info.st_size,
                  info.st_mtime_ns, info.st_ctime_ns, info.st_blocks]
        digest.update(json.dumps(record, separators=(",", ":")).encode())
        if stat.S_ISDIR(mode):
            with os.scandir(current) as entries:
                names = sorted(entry.name for entry in entries)
            pending.extend((os.path.join(current, name), relative + "/" + name)
                           for name in reversed(names))
        if metadata_version(os.lstat(current)) != metadata_version(info):
            raise ValueError("volume changed during metadata scan")
    if metadata_version(os.lstat(path)) != metadata_version(before):
        raise ValueError("volume root changed during metadata scan")
    return {"device": before.st_dev, "inode": before.st_ino,
            "allocated_bytes": allocated, "entry_count": files,
            "tree_sha256": digest.hexdigest()}


def metadata_version(info):
    # readdir may update atime during a strictly read-only preview.
    return (info.st_dev, info.st_ino, info.st_mode, info.st_nlink, info.st_size,
            info.st_mtime_ns, info.st_ctime_ns, info.st_blocks)


def unescape_mount(value):
    return re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), value)


def active_users(paths, proc="/proc"):
    """Inspect all visible mount namespaces, open files and cwd/root handles.

    Unknown permission errors fail closed. Only processes/descriptors that
    vanished during the read are ignored. A bind mount's filesystem root is
    checked as well as its mountpoint (container paths need not name the host).
    """
    blockers = set()
    namespaces = set()
    # A container bind mount exposes the filesystem-relative root, which need
    # not equal the host pathname when storage is on a separate filesystem.
    with open(proc + "/self/mountinfo", encoding="utf-8") as stream:
        host_mounts = [line.split() for line in stream]
    aliases = []
    for path in paths:
        candidates = [parts for parts in host_mounts if len(parts) >= 7 and
                      beneath(path, unescape_mount(parts[4]).rstrip("/") or "/")]
        if not candidates:
            raise ValueError("cannot resolve volume filesystem mount")
        mount = max(candidates, key=lambda parts: len(parts[4]))
        mountpoint = unescape_mount(mount[4])
        relative = os.path.relpath(path, mountpoint)
        aliases.append((mount[2], os.path.normpath(os.path.join(unescape_mount(mount[3]), relative))))
    for pid in os.listdir(proc):
        if not pid.isdigit():
            continue
        base = os.path.join(proc, pid)
        try:
            namespace = os.stat(base + "/ns/mnt").st_ino
            if namespace not in namespaces:
                namespaces.add(namespace)
                with open(base + "/mountinfo", encoding="utf-8") as stream:
                    for line in stream:
                        parts = line.split()
                        if len(parts) < 7 or "-" not in parts:
                            raise ValueError("invalid process mount table")
                        mount_root, mount_point = map(unescape_mount, parts[3:5])
                        if (any(beneath(mount_root, p) or beneath(mount_point, p) for p in paths) or
                                any(parts[2] == device and beneath(mount_root, relative)
                                    for device, relative in aliases)):
                            blockers.add("mounted_volume")
            for name in ["cwd", "root", "exe"]:
                try:
                    target = os.readlink(base + "/" + name).removesuffix(" (deleted)")
                    if any(beneath(target, p) for p in paths):
                        blockers.add("process_reference")
                except FileNotFoundError:
                    pass
            for name in os.listdir(base + "/fd"):
                try:
                    target = os.readlink(base + "/fd/" + name).removesuffix(" (deleted)")
                    if any(beneath(target, p) for p in paths):
                        blockers.add("open_file")
                except FileNotFoundError:
                    pass
        except (FileNotFoundError, ProcessLookupError):
            pass
    return sorted(blockers)


def filesystem(path):
    info = os.statvfs(path)
    return {"available_bytes": info.f_bavail * info.f_frsize,
            "free_bytes": info.f_bfree * info.f_frsize,
            "total_bytes": info.f_blocks * info.f_frsize}


PROJECT_ROOT = "/var/lib/fugue/pools/shared-v2/volumes"
STATE = Path("/var/lib/fugue-node-updater/storage-v2")


def ensure(ok, reason):
    if not ok:
        raise ValueError(reason)


def trusted(path):
    st = path.lstat()
    ensure(path.resolve(strict=True) == path and st.st_uid == 0 and not st.st_mode & 0o022
           and stat.S_ISREG(st.st_mode), "untrusted project control file")
    return path


class Quota(ctypes.Structure):
    # Linux if_dqblk. Limits are KiB, current usage is bytes.
    _fields_ = [(name, ctypes.c_uint64) for name in
                ("hard", "soft", "space", "ihard", "isoft", "inodes", "btime", "itime")] + [
                    ("valid", ctypes.c_uint32)]


@contextlib.contextmanager
def control_lock(name):
    with trusted(STATE / name).open("rb") as lock:
        end = time.monotonic() + 45
        while True:
            try:
                fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                break
            except BlockingIOError:
                if time.monotonic() >= end:
                    raise
                time.sleep(.25)
        yield


class RootProject:
    """Retire one retained V2 application grant. Never modify the enrollment or grant journal."""

    def __init__(self, plan):
        self.plan = plan
        self.path = plan["path"]
        self.grant = a = plan["project"]
        self.number = n = a["project_id"]
        uid = plan["pvc_uid"]
        ensure(10000 <= n < 1048576 and re.fullmatch(r"[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}", uid)
               and self.path == PROJECT_ROOT + "/pvc-" + uid and plan["pv"] == "pvc-" + uid
               and plan["pv_uid"] and not plan.get("source") and not plan.get("database_cluster"),
               "expected one identified root application project")
        st = STATE.lstat()
        root = os.stat(PROJECT_ROOT)
        ensure(STATE.resolve(strict=True) == STATE and stat.S_ISDIR(st.st_mode) and st.st_uid == 0
               and not st.st_mode & 0o022 and st.st_dev == root.st_dev == os.stat("/").st_dev,
               "untrusted root storage enrollment")
        state = json.loads(trusted(STATE / "node.json").read_text())
        dev = state["identity"]
        view = dev["root_directory"]
        self.device = os.fsencode("/dev/block/%d:%d" % (os.major(root.st_dev), os.minor(root.st_dev)))
        ensure(stat.S_ISBLK(os.stat(self.device).st_mode) and os.stat(self.device).st_rdev == root.st_dev
               and dev["device_number"] == os.path.basename(self.device).decode()
               and dev["node_uid"] == plan["node_uid"] and dev["node_name"] == plan["node"]
               and dev["cluster_id"] == plan["kube_system_uid"] and dev["node_epoch"] == a["node_epoch"]
               and state["pool_id"] == a["pool_id"] and state["domain_id"] == a["domain_id"]
               and view["directory_inode"] == root.st_ino and "root_shared_v2" in dev["capabilities"]
               and not os.path.lexists(STATE / "fenced"), "root storage identity or fencing changed")
        watch = json.loads(trusted(Path("/run/fugue-node-storage-watch.json")).read_text())
        pid = subprocess.check_output(["systemctl", "show", "fugue-node-storage-guard.service",
                                       "-p", "MainPID", "--value"], text=True, timeout=5).strip()
        digest = hashlib.sha256(json.dumps(dev, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        ensure(pid != "0" and str(watch["pid"]) == pid and watch["digest"] == digest, "storage guard changed")
        record = json.loads(trusted(STATE / f"project-{n}.json").read_text())
        command = record["command"]
        ensure(record["complete"] is True and record["backend"] == a["backend_id"]
               and command["pvc_uid"] == uid and command["node_uid"] == dev["node_uid"]
               and command["filesystem_uuid"] == dev["filesystem_uuid"]
               and all(command[k] == str(a[k]) for k in ("node_epoch", "pool_id", "domain_id", "volume_id",
                       "generation", "grant_revision", "project_id", "target_bytes"))
               and int(command["inode_limit"]) == view["inode_limit"], "grant journal mismatch")
        self.filesystem = dev["filesystem_uuid"]
        self.limit = a["target_bytes"] // 1024
        self.ilimit = view["inode_limit"]
        ensure(a["target_bytes"] % 4096 == 0 and 0 < a["target_bytes"] <= view["budget_bytes"]
               and self.ilimit > 0, "invalid project grant")

    def check_entry(self, path, info):
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_NOATIME)
        try:
            flags, _, _, number, _, _ = struct.unpack("=IIIII8s", fcntl.ioctl(fd, 0x801C581F, bytes(28)))
            ensure(os.path.samestat(info, os.fstat(fd)) and number == self.number
                   and (not stat.S_ISDIR(info.st_mode) or flags & 0x200), "unexpected project or inheritance")
        finally:
            os.close(fd)

    def quota(self, limits=None):
        result = Quota()
        op = 0x800007  # Q_GETQUOTA
        if limits is not None:
            op = 0x800008  # Q_SETQUOTA, change only block and inode limits
            result.hard, result.ihard = limits
            result.valid = 1 | 4
        cmd = ctypes.c_uint((op << 8) | 2)  # PRJQUOTA
        if ctypes.CDLL(None, use_errno=True).quotactl(cmd, self.device, ctypes.c_uint(self.number), ctypes.byref(result)):
            raise OSError(ctypes.get_errno(), "project quota operation failed")
        if limits is None:
            ensure(result.valid & 15 == 15, "incomplete project quota readback")
            return result

    def verify(self, tree):
        expected = f"{self.filesystem}:{self.number}:{tree['inode']}"
        q = self.quota()
        ensure(self.grant["backend_id"] == expected and (q.hard, q.ihard) == (self.limit, self.ilimit)
               and not (q.soft or q.isoft) and (q.space, q.inodes) == (tree["allocated_bytes"], tree["entry_count"]),
               "project quota, inode, usage or external file mismatch")

    def verify_absent(self):
        q = self.quota()
        ensure(not os.path.lexists(self.path) and not any((q.hard, q.soft, q.ihard, q.isoft, q.space, q.inodes)),
               "project directory, usage or limits still present")

    def finish_empty(self, quarantine):
        # Only the final empty directory is moved. Hold the watchdog's grant
        # lock very briefly. Failure before rmdir restores the same inode and
        # limits before the guard can observe an intermediate state.
        with control_lock("grant.lock"):
            tree = scan_tree(self.path, self)
            ensure(tree["entry_count"] == 1 and not os.path.lexists(quarantine), "project no longer empty")
            self.verify(tree)
            mask = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGTERM, signal.SIGHUP,
                                                            signal.SIGINT, signal.SIGALRM})
            try:
                os.rename(self.path, quarantine)
                try:
                    ensure(os.lstat(quarantine).st_ino == tree["inode"], "project identity changed")
                    self.quota((0, 0))
                    check = self.quota()
                    ensure(not (check.hard or check.ihard or check.soft or check.isoft)
                           and check.inodes == 1, "project limit reset failed")
                    os.rmdir(quarantine)
                except BaseException:
                    try:
                        self.quota((self.limit, self.ilimit))
                    finally:
                        os.rename(quarantine, self.path)
                    raise
                self.verify_absent()
            finally:
                signal.pthread_sigmask(signal.SIG_SETMASK, mask)

    def remove(self, receipt, receipt_path):
        path = self.path
        quarantine = receipt["quarantine"]
        with control_lock("lock"):
            # Recheck the enrolled device and settled grant under the same
            # cycle lock used by the inventory and grant executor.
            current = RootProject(self.plan)
            ensure(current.device == self.device and current.ilimit == self.ilimit
                   and not os.path.lexists(quarantine), "enrollment changed or incomplete clearance")
            if receipt["state"] == "data_deleted" or not os.path.lexists(path):
                ensure(receipt["state"] in ("project_deleting", "data_deleted"), "unexplained project loss")
                self.verify_absent()
                return
            ensure(receipt["state"] in ("prepared", "project_deleting"), "invalid project receipt phase")
            tree = scan_tree(path, self)
            self.verify(tree)
            ensure(receipt["state"] == "project_deleting" or tree == self.plan["tree"], "project data changed")
            ensure(not active_users([path, quarantine]), "project still in use")
            receipt["state"] = "project_deleting"
            atomic_json(receipt_path, receipt)
            # Keep the directory tagged and quota enforced throughout deletion.
            # Removing large trees never blocks the guard's two-second scan.
            fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY | os.O_NOFOLLOW)
            try:
                ensure(os.fstat(fd).st_ino == tree["inode"], "volume changed during deletion")
                for name in os.listdir(fd):
                    if stat.S_ISDIR(os.stat(name, dir_fd=fd, follow_symlinks=False).st_mode):
                        shutil.rmtree(name, dir_fd=fd)
                    else:
                        os.unlink(name, dir_fd=fd)
                os.fsync(fd)
            finally:
                os.close(fd)
            ensure(not active_users([path, quarantine]), "project acquired a user")
            self.finish_empty(quarantine)


def root_project(root, plan):
    if root == PROJECT_ROOT:
        ensure(plan and plan.get("project") and plan.get("storage_root") == root, "retained project plan required")
        return RootProject(plan)
    ensure(not plan.get("project") and not beneath(root, PROJECT_ROOT) and not beneath(PROJECT_ROOT, plan.get("path", "/missing")),
           "cannot use generic retirement on the managed root")
    return None


def matches_node(host, expected):
    # A kubelet may register just the first DNS label of the OS hostname.
    # Never shorten two different qualified names or drop the domain in the plan.
    for key in ("machine_id", "boot_id"):
        if not host[key] or host[key] != expected.get(key):
            return False
    name = expected["hostname"]
    actual = host["hostname"]
    if not name or not actual:
        return False
    if name == actual:
        return True
    labels = actual.split(".")
    return (name == labels[0] and len(actual) <= 253 and
            all(re.fullmatch(r"[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?", label) for label in labels))


def inspect(request):
    path, root = request["path"], request["storage_root"]
    validate_path(path, root)
    host = identity()
    if not matches_node(host, request):
        raise ValueError("SSH host does not match Kubernetes node identity")
    project = root_project(root, request.get("plan") or {"path": path})
    tree = scan_tree(path, project)
    if project:
        project.verify(tree)
    blockers = active_users([path])
    return {"host": host, "tree": tree, "filesystem": filesystem(root),
            "blockers": blockers}


def atomic_json(path, value):
    fd, temporary = tempfile.mkstemp(prefix=os.path.basename(path) + ".tmp-",
                                     dir=os.path.dirname(path))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as stream:
            json.dump(value, stream, sort_keys=True)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
        directory = os.open(os.path.dirname(path), os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)
    finally:
        with contextlib.suppress(FileNotFoundError):
            os.unlink(temporary)


def retire(request):
    plan = request["plan"]
    path, root = plan["path"], plan["storage_root"]
    validate_path(path, root)
    if not re.fullmatch(r"[a-f0-9]{64}", request["plan_sha256"]):
        raise ValueError("invalid plan digest")
    pv_uid = plan["pv_uid"]
    retirement_id = plan.get("retirement_id") or pv_uid
    if not re.fullmatch(r"[a-zA-Z0-9-]{1,64}", retirement_id):
        raise ValueError("invalid retirement identity")
    host = identity()
    if host != plan["host"]:
        raise ValueError("node identity or boot changed; preview again")
    if not shutil.rmtree.avoids_symlink_attacks:
        raise ValueError("host lacks fd-safe directory removal")
    project = root_project(root, plan)
    # A managed volume root may contain only PVC directories, never logs,
    # temporary files, locks, or quarantine names.
    control = STATE if project else root
    receipt_path = os.path.join(control, ".fugue-volume-retire-" + retirement_id + ".json")
    quarantine = os.path.join(control, ".fugue-volume-retired-" + retirement_id)
    lock_path = receipt_path + ".lock"
    lock = os.open(lock_path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW, 0o600)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if os.path.lexists(receipt_path):
            fd = os.open(receipt_path, os.O_RDONLY | os.O_NOFOLLOW)
            with os.fdopen(fd, encoding="utf-8") as stream:
                receipt = json.load(stream)
            if (receipt.get("plan_sha256") != request["plan_sha256"] or
                    receipt.get("path") != path or receipt.get("pv_uid") != pv_uid or
                    (receipt.get("retirement_id") or pv_uid) != retirement_id):
                raise ValueError("node retirement receipt belongs to another plan")
        else:
            if os.path.lexists(quarantine):
                raise ValueError("quarantine already exists without receipt")
            current = inspect({"path": path, "storage_root": root, "plan": plan, **host})
            if current["blockers"] or current["tree"] != plan["tree"]:
                raise ValueError("volume changed or became active since preview")
            receipt = {"plan_sha256": request["plan_sha256"], "pv_uid": pv_uid,
                       "path": path, "quarantine": quarantine, "state": "prepared",
                       "tree": plan["tree"], "filesystem_before": filesystem(root)}
            if plan.get("retirement_id"):
                receipt["retirement_id"] = retirement_id
            atomic_json(receipt_path, receipt)
        state = receipt["state"]
        if project:
            if receipt.get("quarantine") != quarantine or receipt.get("tree") != plan["tree"]:
                raise ValueError("project retirement receipt changed")
            project.remove(receipt, receipt_path)
            receipt["quota_cleared"] = True
            receipt["backend_id"] = plan["project"]["backend_id"]
        elif state == "prepared":
            if os.path.lexists(path) and os.path.lexists(quarantine):
                raise ValueError("source and quarantine both exist")
            if os.path.lexists(path):
                current = inspect({"path": path, "storage_root": root, **host})
                if current["blockers"] or current["tree"] != plan["tree"]:
                    raise ValueError("volume changed before quarantine")
                os.rename(path, quarantine)
            info = os.lstat(quarantine)
            if (info.st_dev, info.st_ino) != (plan["tree"]["device"], plan["tree"]["inode"]):
                raise ValueError("quarantine identity changed")
            receipt["state"] = "quarantined"
            atomic_json(receipt_path, receipt)
        if not project and receipt["state"] in ("quarantined", "deleting"):
            if os.path.lexists(path):
                raise ValueError("original path reappeared; refusing deletion")
            if os.path.lexists(quarantine):
                info = os.lstat(quarantine)
                if (info.st_dev, info.st_ino) != (plan["tree"]["device"], plan["tree"]["inode"]):
                    raise ValueError("quarantine identity changed")
                # Re-scan after quarantine too, and on every resumed deletion.
                # Renaming changes directory ctime, so compare root identity
                # and entry validity rather than the original tree hash here.
                remaining = scan_tree(quarantine)
                if active_users([path, quarantine]):
                    raise ValueError("volume still has mounts or open files")
                receipt["state"] = "deleting"
                receipt["remaining_bytes_before_attempt"] = remaining["allocated_bytes"]
                atomic_json(receipt_path, receipt)
                shutil.rmtree(quarantine)
        if receipt["state"] in ("quarantined", "deleting", "project_deleting"):
            receipt["state"] = "data_deleted"
            receipt["deleted_allocated_bytes"] = plan["tree"]["allocated_bytes"]
            receipt["completed_at_unix"] = int(time.time())
            atomic_json(receipt_path, receipt)
        if receipt["state"] != "data_deleted" or os.path.lexists(path) or os.path.lexists(quarantine):
            raise ValueError("retirement has not verified both data paths absent")
        receipt["filesystem_after"] = filesystem(root)
        receipt["available_bytes_delta"] = (receipt["filesystem_after"]["available_bytes"] -
                                             receipt["filesystem_before"]["available_bytes"])
        receipt["verified_absent"] = True
        atomic_json(receipt_path, receipt)
        return receipt
    finally:
        os.close(lock)


def main():
    signal.signal(signal.SIGALRM, lambda *_: (_ for _ in ()).throw(TimeoutError("node operation deadline")))
    signal.alarm(600)
    request = json.load(sys.stdin)
    try:
        if os.geteuid() != 0:
            raise ValueError("complete /proc inspection requires node root access")
        if request["mode"] == "inspect":
            result = inspect(request)
        elif request["mode"] == "retire":
            result = retire(request)
        else:
            raise ValueError("unsupported node operation")
        print(json.dumps(result, sort_keys=True))
    except Exception as error:
        print(json.dumps({"error": str(error)}))
        sys.exit(1)


if __name__ == "__main__":
    main()
