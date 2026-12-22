#!/usr/bin/env python3
"""Single-node capacity inventory. No formatting, provisioning or volume cleanup.

Requires an explicitly enrolled ext4 LV, dedicated linear VG and operator-attested
physical devices. Without --apply-inodes the entire scan is read-only.
"""
import argparse
import ctypes
import datetime
import json
import os
from pathlib import Path
import re
import stat
import subprocess
import sys
import urllib.parse
import urllib.request

ROOT = Path("/var/lib/fugue/pools/elastic")
PVC = re.compile(r"pvc-([0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12})")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def run(*args):
    env = {"LC_ALL": "C", "PATH": "/usr/sbin:/usr/bin:/sbin:/bin"}
    return subprocess.check_output(args, text=True, env=env, timeout=10).strip()


def rows(kind, columns, *args):
    raw = run(kind + "s", "--reportformat", "json", "--units", "b", "--nosuffix",
              "-o", columns, *args)
    return json.loads(raw)["report"][0][kind]


def require_storage_options(policy, options):
    require("rw" in options and "prjquota" in options, "ext4 project quota enforcement is required")
    if policy.get("_eager_allocation"):
        require("nodelalloc" in options and "delalloc" not in options,
                "this storage profile requires allocation at write time")


def mount_identity(root, policy):
    record, = json.loads(run("findmnt", "-J", "-M", str(root), "-o",
                             "FSTYPE,SOURCE,OPTIONS,UUID,TARGET"))["filesystems"]
    require(record["target"] == str(root) and root.resolve(strict=True) == root,
            "the pool must be a dedicated mount, never a fallback directory")
    require(record["fstype"] == "ext4", "ext4 is required")
    require_storage_options(policy, record["options"].split(","))
    require(record["uuid"] == policy["filesystem_uuid"], "filesystem identity mismatch")
    device = Path(record["source"])
    st = device.stat()
    require(stat.S_ISBLK(st.st_mode) and st.st_rdev == root.stat().st_dev, "mount device mismatch")
    features = run("tune2fs", "-l", str(device))
    flags, = [s.split(":", 1)[1].split() for s in features.splitlines() if s.startswith("Filesystem features:")]
    require({"quota", "project"} <= set(flags), "ext4 quota and project features required")
    return device, st.st_rdev


def inventory_lvm(policy, device_number):
    name = policy["vg_name"]
    require(re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_.+-]*", name), "invalid VG name")
    group, = rows("vg", "vg_uuid,vg_size,vg_free,vg_extent_size", name)
    require(group["vg_uuid"] == policy["vg_uuid"], "VG UUID changed")
    devices = {}
    for pv in rows("pv", "pv_name,pv_uuid,vg_uuid,pv_attr"):
        if pv["vg_uuid"] != group["vg_uuid"]:
            continue
        path = pv["pv_name"]
        require(path.startswith("/dev/") and pv["pv_attr"].startswith("a--"), "unknown or missing PV")
        types = run("lsblk", "-sno", "TYPE", path).split()
        require(types in (["disk"], ["part", "disk"]), "only an attested disk or partition is eligible")
        devices[path] = pv["pv_uuid"]
    require(devices and sorted(devices.values()) == sorted(policy["approved_pv_uuids"]) and
            policy["physical_backing_attested"] is True, "physical backing is not authorized")
    # Index actual mount roots once. Each candidate is still checked against
    # the live dev_t immediately before taking filesystem measurements.
    mounts = {}
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        parts = line.split()
        if parts[3] == "/" and parts[4].startswith("/var/lib/kubelet/"):
            mounts.setdefault(parts[2], []).append(parts[4])
    lvs = {}
    parent = None
    for lv in rows("lv", "lv_name,lv_uuid,lv_size,lv_attr,segtype,devices,lv_kernel_major,lv_kernel_minor", "-a", name):
        require(lv["lv_attr"].startswith("-") and lv["segtype"] == "linear" and
                lv["devices"].split("(", 1)[0] in devices, "unexpected LV layout or dependency")
        size = int(lv["lv_size"])
        if lv["lv_uuid"] == policy["elastic_lv_uuid"]:
            require(int(lv["lv_kernel_major"]) == os.major(device_number) and
                    int(lv["lv_kernel_minor"]) == os.minor(device_number) and
                    size == policy["elastic_bytes"], "elastic LV size or mount identity mismatch")
            parent = size
            continue
        match = PVC.fullmatch(lv["lv_name"])
        if not match:
            require(not policy.get("dedicated_v2"), "unmanaged LV in dedicated VG")
            continue  # Other linear LVs are already reflected in VG free.
        uid = match[1]
        lvs[uid] = dict(pvc_uid=uid, backend_id=lv["lv_uuid"], kind="thick_lv",
                        allocated_bytes=size, limit_bytes=size)
        major, minor = int(lv["lv_kernel_major"]), int(lv["lv_kernel_minor"])
        if major >= 0 and minor >= 0:
            for path in mounts.get(f"{major}:{minor}", ()):
                if os.stat(path).st_dev == os.makedev(major, minor):
                    fs = os.statvfs(path)
                    lvs[uid].update(used_bytes=(fs.f_blocks - fs.f_bfree) * fs.f_frsize,
                                    filesystem_capacity_bytes=fs.f_blocks * fs.f_frsize)
                    break
    require(parent, "attested elastic LV not found")
    return dict(vg_uuid=group["vg_uuid"], vg_bytes=int(group["vg_size"]), vg_free_bytes=int(group["vg_free"]),
                extent_bytes=int(group["vg_extent_size"]), elastic_device_bytes=parent,
                thick_verified=True, volumes=list(lvs.values()))


# Linux <linux/quota.h> struct if_dqblk. Quota limits are KiB, dqb_curspace
# is in bytes and can include allocations invisible to a directory scan.
class ProjectQuota(ctypes.Structure):
    _fields_ = [(field, ctypes.c_uint64) for field in
                ("hard", "soft", "space", "ihard", "isoft", "inodes", "btime", "itime")] + [
                    ("valid", ctypes.c_uint32)]


def quota(device, project, *, allow_empty=False):
    result = ProjectQuota()
    libc = ctypes.CDLL(None, use_errno=True)
    get_project_quota = ctypes.c_uint((0x800007 << 8) | 2)
    if libc.quotactl(get_project_quota, os.fsencode(device), ctypes.c_uint(project), ctypes.byref(result)):
        raise OSError(ctypes.get_errno(), "cannot read project quota")
    require(result.valid & 15 == 15 and (allow_empty or result.hard > 0), "missing hard quota or usage evidence")
    return result


def inventory_projects(device, policy, apply_inodes):
    base = ROOT / "volumes"
    require(base.resolve(strict=True) == base and base.stat().st_dev == ROOT.stat().st_dev,
            "volume root outside elastic mount")
    projects = {}
    for entry in base.iterdir():
        match = PVC.fullmatch(entry.name)
        st = entry.lstat()
        require(match and stat.S_ISDIR(st.st_mode) and st.st_dev == base.stat().st_dev,
                "unexpected entry or mount under volumes")
        number, flags, _ = run("lsattr", "-pd", str(entry)).split(maxsplit=2)
        project = int(number)
        require(0 < project < 2**32 and project not in projects and "P" in flags,
                "missing, non-inheriting or duplicate project ID")
        projects[project] = (match[1], st.st_ino)
    # Retained quotas and deleted-but-open files must block a release.
    for line in run("repquota", "-P", "-n", "-v", str(ROOT)).splitlines():
        if line.startswith("#"):
            parts = line.split()
            project = int(parts[0][1:])
            if project and project not in projects:
                require(all(n == "0" for n in parts[2:]), "unsettled orphan project quota")
    limit = policy["inode_limit"]
    require(type(limit) is int and 0 < limit < 2**32, "invalid inode limit")
    result = []
    for project, (uid, inode) in projects.items():
        q = quota(device, project)
        if not q.ihard and apply_inodes:
            require(q.inodes == 1 and q.isoft == 0, "only provision-time inode limits can be initialized")
            run("setquota", "-P", str(project), str(q.soft), str(q.hard), "0", str(limit), str(ROOT))
            observed = quota(device, project)
            require((observed.soft, observed.hard) == (q.soft, q.hard), "block quota changed")
            q = observed
        require(q.ihard == limit, "incorrect project inode limit")
        result.append(dict(kind="project_blocks", pvc_uid=uid, project_id=project, allocated_bytes=0,
                           backend_id=f"{policy['filesystem_uuid']}:{project}:{inode}", used_bytes=q.space,
                           limit_bytes=q.hard * 1024, inode_limit=q.ihard, inodes_used=q.inodes))
    return result


def observe(policy, apply_inodes=False):
    now = datetime.datetime.now(datetime.timezone.utc)
    device, number = mount_identity(ROOT, policy)
    data = inventory_lvm(policy, number)
    data["volumes"].extend(inventory_projects(device, policy, apply_inodes))
    require(mount_identity(ROOT, policy) == (device, number), "pool changed during inventory")
    fs = os.statvfs(ROOT)
    data.update(node_uid=policy["node_uid"], filesystem_uuid=policy["filesystem_uuid"],
                observed_at=now.isoformat(), filesystem_bytes=fs.f_blocks * fs.f_frsize,
                available_bytes=fs.f_bavail * fs.f_frsize, total_inodes=fs.f_files, free_inodes=fs.f_favail,
                quota_enforced=True, inventory_complete=True)
    return data


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, *args):
        return None


def submit(data):
    base = os.environ["FUGUE_API_BASE"].rstrip("/")
    parsed = urllib.parse.urlsplit(base)
    require(parsed.scheme == "https" and parsed.hostname and not parsed.username and
            not parsed.query and not parsed.fragment, "expected an HTTPS control plane")
    request = urllib.request.Request(base + "/v1/node-updater/storage-capacity",
                                     data=json.dumps(data).encode("utf-8"), method="POST",
                                     headers={"Content-Type": "application/json",
                                              "Authorization": "Bearer " + os.environ["FUGUE_NODE_UPDATER_TOKEN"]})
    with urllib.request.build_opener(NoRedirect).open(request, timeout=10) as response:
        require(response.status == 200, "inventory not accepted")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--policy", type=Path, required=True)
    parser.add_argument("--apply-inodes", action="store_true")
    parser.add_argument("--submit", action="store_true")
    args = parser.parse_args()
    policy = json.loads(args.policy.read_text())
    result = observe(policy, args.apply_inodes)
    if args.submit:
        submit(result)
    else:
        print(json.dumps(result, sort_keys=True))


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, subprocess.SubprocessError) as exc:
        print(f"capacity evidence withheld: {exc}", file=sys.stderr)
        sys.exit(1)
