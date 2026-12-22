"""Build fixture initramfs archives entirely in the throw-away tmpfs."""

import glob
import lzma
import os
import shutil
import subprocess as sp
import sys
from pathlib import Path

kernel = Path("/guest-version").read_text().strip()
output = Path.cwd()
(output / "synthetic-password").write_text(os.urandom(32).hex())
roles = ("root",) if sys.argv[1:] == ["--root-project"] else ("server", "client", "vault", "worker")
for role in roles:
    server = role in ("server", "worker", "vault")
    dest = output / role
    dest.mkdir()
    os.chdir(dest)
    for d in [
        "bin",
        "sbin",
        "dev",
        "etc",
        "proc",
        "sys",
        "tmp",
        "run",
        "var/log",
        "var/lib/nfs",
        "var/lib/nfs/v4recovery",
        "var/lib/nfs/sm",
        "var/lib/nfs/sm.bak",
        "var/lib/nfs/rpc_pipefs",
        "var/lib/rpcbind",
        "run/rpcbind",
        "run/lock",
        "home",
        "root",
        "pool",
        "archive",
        "exports",
        "data",
        "probe",
        "modules",
    ]:
        Path(d).mkdir(parents=True, exist_ok=True)
    for d in ["bin", "sbin"]:
        Path("usr").mkdir(exist_ok=True)
        Path("usr", d).symlink_to("../" + d)
    Path("var/run").symlink_to("/run")
    Path("etc/mtab").symlink_to("/proc/mounts")

    def copy(path, destination=None):
        target = Path(destination or path.lstrip("/"))
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.is_symlink():
            target.unlink()
        if not target.exists():
            shutil.copy(path, target)

    if role == "client":
        copy("/tools/dirty", "dirty")
    if role == "vault":
        copy("/tools/vault", "vault")
    if role == "worker":
        copy(str(output / "synthetic-password"), "synthetic-password")
        os.chmod("synthetic-password", 0o444)
    copy("/usr/bin/busybox", "bin/busybox")
    for command in sp.check_output(["busybox", "--list"], text=True).splitlines():
        if command != "busybox":
            Path("bin", command).symlink_to("/bin/busybox")
    cmds = [
        "dash",
        "setsid",
        "ip",
        "wg",
        "ss",
        "flock",
        "fsfreeze",
        "setpriv",
        "fallocate",
        "mount",
        "umount",
        "dd",
        "stat",
        "sync",
        "mount.nfs",
        "mount.nfs4",
        "umount.nfs4",
        "umount.nfs",
        "sha256sum",
    ]
    if server:
        cmds += [
            "nsenter",
            "unshare",
            "rpc.nfsd",
            "rpc.mountd",
            "rpcbind",
            "rpc.idmapd",
            "exportfs",
            "nfsidmap",
            "nfsdcld",
            "mkfs.ext4",
            "e2fsck",
            "tune2fs",
            "setquota",
            "repquota",
            "quotaon",
            "lsattr",
            "chattr",
            "restic",
            "jq",
            "du",
            "setfattr",
            "getfattr",
        ]
    if server:
        cmds += ["blkid", "df", "filefrag"]
    if role == "root":
        cmds = ("dash mount umount switch_root findmnt blkid losetup lvm dmsetup truncate mkfs.ext4 e2fsck "
                "tune2fs setquota repquota chattr lsattr python3").split()

    def dependencies(exe):
        for dep in sp.run(["ldd", exe], stdout=sp.PIPE, text=True, check=True).stdout.splitlines():
            for part in dep.split():
                if part.startswith("/"):
                    copy(part)

    for cmd in cmds:
        # Keep one implementation per command across both PATH and
        # direct exec. No BusyBox alternative for these tools.
        link = Path("bin", cmd)
        if link.is_symlink():
            link.unlink()
        exe = shutil.which(cmd)
        if not exe:
            if cmd == "nfsdcld":
                continue
            raise RuntimeError(cmd)
        copy(exe, ("sbin/" if "/sbin/" in exe else "bin/") + cmd)
        dependencies(exe)
    if role == "root":
        python = Path(os.__file__).parent
        shutil.copytree(python, python.relative_to("/"), ignore=shutil.ignore_patterns("__pycache__"))
        for ext in (python / "lib-dynload").glob("*.so"):
            dependencies(ext)
        src = Path("/src")
        reader = (src / "storage_capacity_observer.py").read_text().split("def inventory_projects(")[0]
        executor = [reader] + [(src / name).read_text() for name in (
            "node_storage_account.py", "node_storage_root.py", "node_storage.py")]
        Path("bin/worker.py").write_text("\n".join(executor))
        copy("/lab/check.py", "bin/check.py")
    # BusyBox ash prefers its compiled-in utilities to iproute2 and
    # util-linux, even with sbin first in PATH. Use a normal POSIX shell.
    Path("bin/sh").unlink()
    Path("bin/sh").symlink_to("dash")
    for file in [
        "passwd",
        "group",
        "services",
        "netconfig",
        "protocols",
        "nsswitch.conf",
        "rpc",
        "idmapd.conf",
        "nfs.conf",
        "mke2fs.conf",
        "networks",
        "gai.conf",
    ]:
        if Path("/etc", file).is_file():
            copy("/etc/" + file)
    for path in glob.glob("/lib/aarch64-linux-gnu/libnss_*.so.2"):
        copy(path)
    for file in ["exports", "fstab", "default/nfs-common"]:
        Path("etc", file).parent.mkdir(exist_ok=True, parents=True)
        Path("etc", file).touch()
    Path("etc/hosts").write_text(
        "127.0.0.1 localhost\n"
        + "".join(
            f"10.77.{i}.{j} " + ("store" if j == 1 else f"c{i}") + "\n"
            for i in range(1, 4)
            for j in (1, 2)
        )
    )
    Path("etc/nsswitch.conf").write_text(
        "hosts: files\nnetworks: files\npasswd: files\ngroup: files\nservices: files\nprotocols: files\nrpc: files\n"
    )
    mods = ["virtio_mmio", "virtio_net", "wireguard"] + (
        ["virtio_blk", "ext4", "quota_v2", "nfsd"] if server else ["nfsv4"]
    )
    if role == "root":
        mods = ["virtio_mmio", "virtio_blk", "ext4", "quota_v2", "loop", "dm_mod"]
        if kernel.endswith("-amd64"):
            mods[0] = "virtio_pci"
    order = []
    for mod in mods:
        for line in sp.check_output(
            ["modprobe", "-S", kernel, "--show-depends", mod], text=True
        ).splitlines():
            if not line.startswith("insmod "):
                continue
            path = line.split()[1]
            name = Path(path).name.removesuffix(".xz")
            if name in order:
                continue
            assert name.endswith(".ko")
            order.append(name)
            data = Path(path).read_bytes()
            Path("modules", name).write_bytes(
                lzma.decompress(data) if path.endswith(".xz") else data
            )
    Path("load").write_text("".join(f"insmod /modules/{m} || echo FAILED_{m}\n" for m in order))
    shutil.copyfile("/lab/init", "init")
    for script in Path("/lab").glob("guest-*.sh"):
        shutil.copyfile(script, script.name)
    Path("init").chmod(0o755)
    sp.run(
        "find . -print0 | cpio -0 -o --format=newc --owner=0:0 >../" + dest.name + ".cpio",
        shell=True,
        check=True,
    )
    os.chdir(output)
    shutil.rmtree(dest)
    print(
        "built", dest.name, kernel, len(order), Path(dest.name + ".cpio").stat().st_size, flush=True
    )
