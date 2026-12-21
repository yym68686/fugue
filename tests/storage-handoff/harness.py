"""Three disposable NFSv4 client kernels against one ext4 project quota.
No tap, host mount or forwarding. The only shared devices are guest serial
pipes and loopback TCP streams inside an unprivileged, networkless container.
"""

import json
import queue
import re
import subprocess as sp
import threading
import time
from pathlib import Path

procs = []
version = Path("/guest-version").read_text().strip()


def fact(kind, **fields):
    print("FACT", json.dumps(dict(kind=kind, **fields), sort_keys=True), flush=True)


class VM:
    def __init__(self, name, idx=None, volume=None, frozen=False):
        self.name = name
        self.q = queue.Queue()
        role = "client" if idx else "server"
        if name == "vault":
            role, volume = "vault", "vault"
        elif volume:
            role = "worker"
        cmd = [
            "qemu-system-aarch64",
            "-M",
            "virt,accel=tcg",
            "-cpu",
            "cortex-a72",
            "-smp",
            "1",
            "-m",
            "352" if idx else "820",
            "-nodefaults",
            "-display",
            "none",
            "-serial",
            "stdio",
            "-monitor",
            "none",
            "-no-reboot",
            "-kernel",
            "/boot/vmlinuz-" + version,
            "-initrd",
            role + ".cpio",
            "-append",
            "console=ttyAMA0 rdinit=/init random.trust_cpu=on loglevel=3 panic=1 fixture="
            + name,
        ]
        if name == "store":
            cmd += [
                "-drive",
                "file=account.raw,format=raw,if=none,id=account,cache=writeback",
                "-device",
                "virtio-blk-device,drive=account,serial=account",
            ]
        if volume:
            readonly = ",readonly=on" if volume == "snapshot" or frozen else ""
            cmd += [
                "-drive",
                f"file={volume}.raw,format=raw,if=none,id=source,cache=writeback"
                + readonly,
                "-device",
                f"virtio-blk-device,drive=source,serial={volume}",
            ]
        listen = name in ("store", "vault")
        for n in [4] if name == "vault" or volume else [idx] if idx else [1, 2, 3]:
            address = f"stream,id=n{n},server={'on' if listen else 'off'},addr.type=inet,addr.host=127.0.0.1,addr.port={38100 + n}"
            cmd += [
                "-netdev",
                address + ("" if listen else ",reconnect-ms=900"),
                "-device",
                f"virtio-net-device,netdev=n{n},mac=52:54:00:77:0{2 if name == 'vault' or idx else 1}:0{n}",
            ]
        self.p = sp.Popen(
            cmd, stdin=sp.PIPE, stdout=sp.PIPE, stderr=sp.STDOUT, bufsize=0
        )
        procs.append(self.p)
        threading.Thread(target=self.lines, daemon=True).start()

    def stop(self):
        self.p.terminate()
        self.p.wait(timeout=8)

    def lines(self):
        for line in self.p.stdout:
            s = line.decode(errors="replace").strip()
            if s:
                if not s.startswith("PEER "):
                    print(f"[{self.name}] {s}", flush=True)
                self.q.put(s)
        self.q.put(None)

    def send(self, cmd):
        assert "\n" not in cmd and len(cmd) < 3800
        self.last = re.sub(r"[A-Za-z0-9+/]{43}=", "<peer>", cmd)
        self.p.stdin.write((cmd + "\n").encode())

    def read(self, ready=False, success=True, timeout=100):
        end = time.monotonic() + timeout
        out = []
        while True:
            try:
                s = self.q.get(timeout=max(0.01, end - time.monotonic()))
            except queue.Empty:
                raise RuntimeError(
                    ("timeout", self.name, getattr(self, "last", "boot"))
                )
            if s is None:
                raise RuntimeError(("vm-exit", self.name))
            if ready and s == "LAB_READY":
                assert not any("FAILED_" in line for line in out), out
                return out
            if s.startswith("LAB_RESULT "):
                rc = int(s.split()[-1])
                if success is not None and (rc == 0) != success:
                    raise AssertionError((self.name, self.last, rc, out))
                return rc, out
            out.append(s)

    def run(self, cmd, **kw):
        self.send(cmd)
        return self.read(**kw)


def discard(vm, *names):
    # Unlink can leave the blocks charged to an open inode. For these
    # synthetic scratch files, release the data explicitly before unlink.
    # Callers still check the authoritative project charge at each boundary.
    assert names and all(re.fullmatch("[a-z][a-z0-9.-]+", x) for x in names)
    paths = " ".join("/data/" + x for x in names)
    vm.run(
        f'set -eu; for f in {paths}; do test -f "$f"; truncate -s0 "$f"; '
        'sync "$f"; test "$(stat -c %s "$f")" = 0; rm "$f"; done; sync /data'
    )


def hostfs(s, delayed, limit_kib):
    # Keep the inode table and journal of the sparse extent fixture small.
    layout = "-O quota,project -E quotatype=prjquota"
    if limit_kib > 61440:
        layout = "-N 65536 -m 0 -J size=32 -O quota,project,^resize_inode -E quotatype=prjquota,lazy_itable_init=0,nodiscard"
    options = "prjquota,delalloc" if delayed else "prjquota,nodelalloc"
    s.run(
        f'set -eu; test "$(hostname)" = store; test "$(cat /sys/block/vda/serial)" = account; test -z "$(blkid -o value -s TYPE /dev/vda || true)"; mkfs.ext4 -q -b 4096 {layout} /dev/vda; mount -t ext4 -o {options} /dev/vda /pool; grep -w /pool /proc/mounts; quotaon -pP /pool | grep -F "project quota on /pool" | grep -F " is on"'
    )
    if not delayed:
        s.run("grep -w /pool /proc/mounts | grep -w nodelalloc")
    fact("filesystem", options=options, kernel=version)
    s.run(
        f"set -e; mkdir /pool/services; chattr -p 17001 +P /pool/services; setquota -P 17001 0 {limit_kib} 0 5000 /pool; i=0; for d in a b c; do i=$((i+1)); p=/pool/services/$d; mkdir $p; chown $((40000+i)):$((40000+i)) $p; chmod 0700 $p; lsattr -pd $p; test -d /exports/$d; done; repquota -Pn /pool"
    )
