"""Exercise the service boundary using a separate disk, kernel and S3 fixture."""

import hashlib
import json
import re
import subprocess as sp
from pathlib import Path

from harness import VM, fact, procs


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
        sp.run(
            ["cp", "--sparse=always", "account.raw", "snapshot.raw"],
            check=True,
            timeout=30,
        )
    finally:
        s.run("fsfreeze -u /pool")
    assert Path("snapshot.raw").stat().st_size == 384 * 1024 * 1024


def upload(source, which):
    vm = VM("reader", volume="snapshot")
    vm.read(ready=True)
    try:
        _, lines = vm.run(f"/bin/sh /guest-archive.sh {source} {which}", timeout=240)
        (report,) = [
            json.loads(row) for row in lines if row.startswith('{"snapshot_id":')
        ]
        assert re.fullmatch("[a-f0-9]{64}", report["snapshot_id"])
        fact("uploaded", stage=which, **report)
        return report
    finally:
        vm.stop()
        Path("snapshot.raw").unlink()


def archive(s, n):
    client = n[3]
    vault, boot = start_bucket("archive")
    mark(client)
    n[2].run("set -e; echo separate > /data/neighbor-b; sync /data/neighbor-b")
    client.run("set -e; echo separate > /data/neighbor-c; sync /data/neighbor-c")
    source = retrieve(
        s,
        "read epoch state uuid ino boot peer </pool/leases/a; test $epoch = 2; test $state = active; echo SOURCE $uuid $ino $boot",
        "SOURCE",
    )
    assert re.fullmatch("[a-f0-9-]{36} [0-9]+ [a-f0-9-]{36}", source)
    attrs = retrieve(
        s, "echo ATTR $(stat -c '%u:%g:%a:%Y' /pool/services/a/marker)", "ATTR"
    )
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
    _, out = vm.run(
        f"/bin/sh /guest-archive.sh {first['snapshot_id']} {attrs}", timeout=310
    )
    assert "CONTENT " + content in out
    vm.stop()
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
    Path("target.raw").unlink()
    catalog = Path("recovery.json")
    catalog.write_text(
        json.dumps(
            {
                "version": 1,
                "service": "a",
                "writer": 2,
                "repository": "volume-a",
                "disk": source.split()[0],
                "inode": int(source.split()[1]),
                "point": first["snapshot_id"],
                "content": content,
                "attrs": attrs,
                "keyRef": "synthetic-password",
                "format": "restic-v2",
            },
            sort_keys=True,
        )
    )
    catalog_digest = digest(catalog)
    vault.run(
        """set -eu; grep -c '^GET$' /tmp/ops; grep -c '^PUT$' /tmp/ops; kill -TERM "$(cat /state/pid)"; for n in $(seq 1 50);do if ! ss -ltpn|grep -q ':9000 '; then break; fi; sleep .1; done; sync -f /archive; umount /archive"""
    )
    vault.stop()
    return catalog_digest, boot


def cold_restore(s, n, catalog_digest, boot):
    for guest in [*n.values(), s]:
        guest.stop()
    assert all(p.poll() is not None for p in procs)
    Path("account.raw").unlink()
    assert [p.name for p in Path.cwd().glob("*.raw")] == ["vault.raw"]
    fact(
        "shutdown",
        sourceKernels=4,
        remainingVMs=0,
        sourceDisk=False,
        clones=0,
        bucketClosed=True,
        catalogSHA256=catalog_digest,
    )
    # Recovery starts in a new interpreter. Sources and the warm restore
    # are gone. The harness retains the catalog digest and old boot ID.
    sp.run(
        ["python3", "-u", "/lab/archive.py", catalog_digest, boot],
        check=True,
        timeout=960,
    )


def start_bucket(mode):
    assert mode in ("archive", "cold", "missing")
    vm = VM("vault", frozen=mode != "archive")
    vm.read(ready=True)
    boot = retrieve(vm, "/bin/sh /guest-bucket.sh " + mode, "BOOT")
    assert re.fullmatch("[a-f0-9-]{36}", boot)
    return vm, boot


def digest(path):
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def trusted(expected):
    p = Path("recovery.json")
    raw = p.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected:
        raise ValueError("untrusted recovery catalog")
    c = json.loads(raw)
    assert c["service"] == "a" and c["writer"] == 2 and c["repository"] == "volume-a"
    assert (
        c["version"] == 1
        and c["format"] == "restic-v2"
        and c["keyRef"] == "synthetic-password"
    )
    assert re.fullmatch("[a-f0-9-]{36}", c["disk"]) and c["inode"] > 0
    assert re.fullmatch("40001:40001:640:[0-9]+", c["attrs"])
    for k in ("point", "content"):
        assert re.fullmatch("[a-f0-9]{64}", c[k])
    return c


def recover(anchor, old):
    assert not Path("account.raw").exists() and not Path("snapshot.raw").exists()
    assert not Path("target.raw").exists()
    try:
        trusted("0" * 64)
    except ValueError:
        assert not procs
        fact("untrusted", accepted=False, guestsStarted=len(procs))
    else:
        raise RuntimeError("untrusted catalog accepted")
    c = trusted(anchor)
    frozen = digest(Path("vault.raw"))
    boots = {old}
    for fault in ("missing", "cold"):
        vault, boot = start_bucket(fault)
        assert boot not in boots
        boots.add(boot)
        with Path("target.raw").open("xb") as f:
            f.truncate(112 * 1024 * 1024)
        vm = VM("restore", volume="target")
        vm.read(ready=True)
        cmd = f"/bin/sh /guest-archive.sh {c['point']} {c['attrs']}"
        if fault == "missing":
            rc, _ = vm.run(cmd, success=False, timeout=330)
            vault.run("grep -c '^FAULT data unavailable' /tmp/ops")
            vm.run(
                """set -eu; test -z "$(blkid -o value -s TYPE /dev/vda || true)"; test ! -e /archive/isolated"""
            )
            fact("missingPack", rc=rc, restored=False, targetFormatted=False)
        else:
            bad = "0" * 64
            rc, _ = vm.run(
                f"/bin/sh /guest-archive.sh {bad} {c['attrs']}",
                success=False,
                timeout=330,
            )
            assert rc == 72
            vm.run('test -z "$(blkid -o value -s TYPE /dev/vda || true)"')
            fact("unknownPoint", accepted=False, rc=rc, targetFormatted=False)
            _, out = vm.run(cmd, timeout=390)
            assert "CONTENT " + c["content"] in out
        vm.stop()
        vault.run(
            "set -eu; grep -c '^GET$' /tmp/ops; test $(grep -Ec '^(PUT|DELETE|POST|PATCH)$' /tmp/ops) = 0"
        )
        vault.stop()
        assert digest(Path("vault.raw")) == frozen
        Path("target.raw").unlink()
    fact(
        "coldRestore",
        scope="local-s3-double",
        point=c["point"],
        service="a",
        manifest=c["content"],
        sourceExists=False,
        originalClientCount=0,
        readsOnly=True,
        vaultDiskIdentical=True,
        distinctVaultBoots=len(boots),
        project=19003,
        otherMembersRestored=False,
        postPointDataRestored=False,
    )


if __name__ == "__main__":
    import sys

    if not __debug__ or len(sys.argv) != 3:
        raise RuntimeError("recovery requires assertions, trust anchor and old boot")
    try:
        recover(*sys.argv[1:])
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()
                p.wait()
