"""Competing writers share one enforced quota. Units here are KiB."""

from harness import fact


def write(path, count, unit=256):
    assert count % unit == 0
    return f"dd if=/dev/zero of=/data/{path} bs={unit}K count={count // unit} oflag=dsync conv=fsync status=none"


def race(s, n, measure):
    a, b, c = n.values()
    baseline = measure(s)
    limit, free = 61440, 2048
    breaches = []
    # Reserve all but the last 2 MiB. Ask for the remainder twice.
    s.run(
        f"set -eu; fallocate -l {(limit - free - baseline) * 1024} /pool/services/a/filler; chown 40001:40001 /pool/services/a/filler"
    )
    for x, y, unit, xbytes, ybytes in [
        (a, b, 256, 2048, 2048),
        (b, a, 128, 2048, 2048),
        (c, b, 64, 2048, 1536),
        (a, c, 256, 1536, 2048),
    ]:
        assert measure(s) == limit - free
        x.send(write("race", xbytes, unit))
        y.send(write("race", ybytes, unit))
        result = [vm.read(success=None) for vm in (x, y)]
        assert any(rc for rc, _ in result)
        for rc, out in result:
            if rc:
                assert "quota" in str(out).lower(), out
        used = measure(s)
        _, lines = s.run("stat -c '%s %b %n' /pool/services/*/race")
        files = [row.split() for row in lines if row.endswith("/race")]
        assert len(files) == 2
        shares = {path.split("/")[-2]: int(blocks) // 2 for size, blocks, path in files}
        length = sum(int(size) for size, _, _ in files)
        charged = used - (limit - free)
        assert charged > 0 and sum(shares.values()) == charged
        fact(
            "race",
            clients=[x.name, y.name],
            unitKiB=unit,
            requestsKiB=[xbytes, ybytes],
            usedKiB=used,
            distributedKiB=shares,
            fileBytes=length,
            limitKiB=limit,
        )
        if used > limit or length > free * 1024:
            s.run("filefrag -v /pool/services/*/race")
            breaches.append(
                {
                    "scenario": "race",
                    "chargedKiB": charged,
                    "availableKiB": free,
                    "fileBytes": length,
                }
            )
        for vm in (x, y):
            vm.run("rm /data/race && sync /data")
    assert measure(s) == limit - free
    a.run(write("solo", free, free))
    assert measure(s) == limit
    _, out = c.run(write("excess", 4, 4), success=False)
    assert "quota" in str(out).lower()
    c.run("rm -f /data/excess")
    a.run("set -eu; truncate -s 12M /data/payload; sync /data/payload")
    assert measure(s) == limit - 8192
    b.run("set -eu; for i in $(seq 1 8);do " + write("reused.$i", 1024, 1024) + ";done")
    assert measure(s) == limit
    b.run("rm /data/reused.* && sync /data")
    a.run(
        "set -eu; rm /data/solo /data/filler; dd if=/dev/zero of=/data/payload bs=1M count=8 seek=12 conv=notrunc,fsync status=none"
    )
    assert measure(s) == baseline
    fact("reuse", limitKiB=limit, soloKiB=free, releasedByA=8192, writtenByB=8192, controller=False)

    # The fifth noncontiguous block may require an extent tree block.
    # Collect the kernel charge before evaluating the strict upper bound.
    s.run(
        f"set -eu; fallocate -l {(limit - 20 - baseline) * 1024} /pool/services/a/pad; chown 40001:40001 /pool/services/a/pad"
    )
    assert measure(s) == limit - 20
    block = "dd if=/dev/zero of=/data/fragmented bs=4096 count=1 conv=notrunc,fsync oflag=dsync status=none"
    a.run(f"set -eu; for k in 0 2 4 6;do {block} seek=$k; done")
    assert measure(s) == limit - 4
    s.run("filefrag -v /pool/services/a/fragmented")
    rc, lines = a.run(block + " seek=8", success=None)
    if rc:
        assert "quota" in str(lines).lower()
    used = measure(s)
    _, lines = s.run(
        "set -eu; stat -c 'BLOCKS %s %b' /pool/services/a/fragmented; filefrag -v /pool/services/a/fragmented"
    )
    _, length, blocks = next(r.split() for r in lines if r.startswith("BLOCKS "))
    assert int(blocks) // 2 == used - (limit - 20)
    fact(
        "fragmentation",
        limitKiB=limit,
        usedKiB=used,
        lastWriteResult=rc,
        fileLength=int(length),
        chargedKiB=int(blocks) // 2,
        maximumDataKiB=20,
    )
    if used > limit:
        breaches.append({"scenario": "extent_tree", "chargedKiB": used, "limitKiB": limit})
    probe, lines = b.run(write("probe", 4, 4), success=None)
    observed = measure(s)
    fact("lastPage", usedKiB=observed, rc=probe)
    if used < limit:
        assert used == limit - 4 and probe == 0 and observed == limit
    else:
        assert probe != 0 and "quota" in str(lines).lower() and observed == used
    b.run("rm -f /data/probe")
    a.run("rm /data/pad /data/fragmented && sync /data")
    assert measure(s) == baseline
    fact("quotaQualification", strictLimitMet=not breaches, violations=breaches)
    if breaches:
        raise AssertionError("the observed quota charge exceeded the contract")
