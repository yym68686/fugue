"""Exercise the service boundary using a separate disk, kernel and S3 fixture."""

import json
import re
import subprocess as sp
from pathlib import Path

from harness import VM, fact


def mark(client):
    client.run(
        """set -e; cd /probe; echo before >marker; chmod 0640 marker; ln marker hard; ln -s marker relative; mkdir small; for i in $(seq 1 60); do echo "member-$i" >"small/$i"; done; truncate -s 8M sparse; dd if=/dev/urandom of=sparse bs=4096 count=1 seek=2000 conv=notrunc,fsync status=none; dd if=/dev/urandom of=payload bs=65536 count=6 seek=60 conv=notrunc,fsync status=none; sync marker; sync -f .""",
        timeout=90,
    )


def retrieve(vm, cmd, key):
    _, out = vm.run("set -eu; " + cmd)
    (value,) = [line[len(key) + 1 :] for line in out if line.startswith(key + " ")]
    return value


def snapshot(s):
    # Copy a frozen virtual device only after the active peers agree.
    # No storage endpoint, device or destination is accepted from outside.
    s.run("fsfreeze -f /pool")
    try:
        sp.run(["cp", "--sparse=always", "account.raw", "snapshot.raw"], check=True, timeout=30)
    finally:
        s.run("fsfreeze -u /pool")
    assert Path("snapshot.raw").stat().st_size == 384 * 1024 * 1024


def upload(source, which):
    vm = VM("reader", volume="snapshot")
    vm.read(ready=True)
    try:
        _, lines = vm.run(f"/bin/sh /guest-archive.sh {source} {which}", timeout=240)
        (report,) = [json.loads(row) for row in lines if row.startswith('{"snapshot_id":')]
        assert re.fullmatch("[a-f0-9]{64}", report["snapshot_id"])
        fact("uploaded", stage=which, **report)
        return report
    finally:
        vm.stop()
        Path("snapshot.raw").unlink()


def archive(s, n):
    client = n[3]
    vault = VM("vault")
    vault.read(ready=True)
    vault.run(
        "set -eu; test -z \"$(ls /sys/block|grep '^vd' || true)\"; /bin/setsid /vault </dev/null >/tmp/ops 2>&1 & echo $! >/state/pid; for tick in $(seq 1 80); do if ss -ltpn|grep -q ':9000 '; then break; fi; sleep .1; done; cat /tmp/ops; ss -ltpn|grep ':9000 '; kill -0 $(cat /state/pid)"
    )
    mark(client)
    n[2].run("set -e; echo separate > /data/neighbor-b; sync /data/neighbor-b")
    client.run("set -e; echo separate > /data/neighbor-c; sync /data/neighbor-c")
    source = retrieve(
        s,
        "read epoch state uuid ino boot peer </pool/leases/a; test $epoch = 2; test $state = active; echo SOURCE $uuid $ino $boot",
        "SOURCE",
    )
    assert re.fullmatch("[a-f0-9-]{36} [0-9]+ [a-f0-9-]{36}", source)
    attrs = retrieve(s, "echo ATTR $(stat -c '%u:%g:%a:%Y' /pool/services/a/marker)", "ATTR")
    assert re.fullmatch("40001:40001:640:[0-9]+", attrs)
    content = retrieve(
        s,
        "cd /pool/services/a; echo CONTENT $(sha256sum payload sparse marker epoch hard small/*|sha256sum|cut -d' ' -f1)",
        "CONTENT",
    )
    assert re.fullmatch("[0-9a-f]{64}", content)
    snapshot(s)
    client.run("set -e; echo delta > /probe/marker; sync /probe/marker")
    n[2].run("set -e; echo ongoing > /data/neighbor-b; sync /data/neighbor-b")
    first = upload(source, "first")
    snapshot(s)
    second = upload(source, "changed")
    snapshot(s)
    client.run("set -e; echo later >/probe/after-snapshot; sync /probe/after-snapshot")
    third = upload(source, "unchanged")
    assert len({x["snapshot_id"] for x in (first, second, third)}) == 3
    assert first["data_blobs"] > second["data_blobs"] > 0 and third["data_blobs"] == 0
    assert not Path("snapshot.raw").exists()
    vm = VM("restore", volume="target")
    vm.read(ready=True)
    _, out = vm.run(f"/bin/sh /guest-archive.sh {first['snapshot_id']} {attrs}", timeout=310)
    assert "CONTENT " + content in out
    vm.stop()
    vault.run(
        "set -e; kill -0 $(cat /state/pid); grep -c '^GET ' /tmp/ops; grep -c '^PUT ' /tmp/ops"
    )
    vault.stop()
    client.run(
        'set -e; test "$(cat /probe/after-snapshot)" = later; test "$(cat /probe/marker)" = delta; test "$(cat /data/neighbor-c)" = separate'
    )
    n[2].run(
        'set -e; test "$(cat /data/neighbor-b)" = ongoing; echo remaining > /data/neighbor-b; sync /data/neighbor-b'
    )
    s.run(
        'set -e; test "$(cat /pool/services/b/neighbor-b)" = remaining; test ! -e /pool/services/a/new-write; test "$(cat /pool/services/a/after-snapshot)" = later'
    )
    fact(
        "restore",
        scope="local-s3-double",
        separateGuest=True,
        service="a",
        manifest=content,
        sourceDiskMounted=False,
        otherMembersRestored=False,
        postPointDataRestored=False,
        project=19003,
    )
