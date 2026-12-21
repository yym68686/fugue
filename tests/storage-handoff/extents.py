"""Measure GiB-sized extents and synchronized markers over NFSv4.2.
All quota measurements are in KiB. The device is sparse on the host.
"""

from pathlib import Path

from harness import discard, fact

GIB = 1024**2
LIMIT = 60 * GIB


def extent(file, amount):
    return f"fallocate -l {amount * 1024} /data/{file}"


def file_size(s, name):
    _, out = s.run("stat -c %s /pool/services/b/" + name)
    return int(out[-1])


def quota_only(result):
    rc, lines = result
    if rc:
        assert any("quota" in l.lower() for l in lines), lines
    return rc


def compete(s, n, measure):
    a, b, c = n.values()
    initial = measure(s)
    a.run(extent("held", 8 * GIB))
    delta = measure(s) - initial
    assert delta >= 8 * GIB
    c.run(extent("pad", 58 * GIB - measure(s) - 8192))
    gap = 58 * GIB - measure(s)
    assert 0 < gap <= 8192
    c.run(extent("adjust", gap))
    base = measure(s)
    assert base == 58 * GIB
    for x, y, m, q in [
        (a, b, 2 * GIB, 2 * GIB),
        (b, a, 2 * GIB, 2 * GIB),
        (c, b, GIB, 2 * GIB),
        (a, c, 2 * GIB, GIB // 2),
    ]:
        x.send(extent("race", m))
        y.send(extent("race", q))
        codes = [quota_only(vm.read(success=None, timeout=130)) for vm in (x, y)]
        assert any(codes)
        used = measure(s)
        _, out = s.run("stat -c '%s %b %n' /pool/services/*/race")
        stats = [row.split() for row in out if row.endswith("/race")]
        assert len(stats) == 2
        actual = {f.split("/")[-2]: int(charge) // 2 for _, charge, f in stats}
        fact(
            "extentRace",
            clients=[x.name, y.name],
            requestsKiB=[m, q],
            usedKiB=used,
            additionalKiB=used - base,
            chargesKiB=actual,
            status=codes,
        )
        assert 0 < used - base <= 2 * GIB and sum(actual.values()) == used - base
        for vm in [x, y]:
            discard(vm, "race")
        assert measure(s) == base
    r = quota_only(b.run(extent("solo", 2 * GIB), success=None))
    after = measure(s)
    length = file_size(s, "solo")
    assert 0 < length <= 2 * GIB * 1024 and after == LIMIT
    fact("solo", status=r, usedKiB=after, logicalBytes=length, chargedKiB=after - base)
    b.run(
        'set -e; printf SOLO |dd of=/data/solo conv=notrunc,fsync status=none; test "$(head -c4 /data/solo)" = SOLO'
    )
    assert quota_only(
        c.run(
            "dd if=/dev/zero of=/data/no-space bs=4096 count=1 conv=fsync status=none",
            success=False,
        )
    )
    # A rejected write is not a committed operation. Inspect both sides of
    # that failure before accepting any later claim that space was reclaimed.
    c.run("set -eu; rm /data/no-space; test ! -e /data/no-space")
    rc, why = c.run("sync -f /data", success=None)
    if rc:
        assert any("Input/output error" in l for l in why), why
    s.run(
        "set -eu; test ! -e /pool/services/c/no-space; sync -f /pool; test $(head -c8 /pool/services/c/payload) = marker-3"
    )
    assert measure(s) == LIMIT
    c.run("set -eu; test $(head -c8 /data/payload) = marker-3; sync /data/payload")
    fact(
        "refusal",
        fileSync="quota_exceeded",
        afterUnlinkClientSyncfs=rc,
        serverCleanupVerified=True,
        otherFilesIntact=True,
        usedKiB=LIMIT,
    )
    discard(a, "held")
    rc = quota_only(b.run(extent("reuse", 8 * GIB), success=None))
    b.run("set -e; printf reuse |dd of=/data/reuse conv=notrunc,fsync status=none")
    used = measure(s)
    length = file_size(s, "reuse")
    fact(
        "reuse",
        releasedKiB=delta,
        chargedKiB=used - (LIMIT - delta),
        usedKiB=used,
        logicalBytes=length,
        rc=rc,
    )
    assert 0 < used - (LIMIT - delta) <= delta and 0 < length <= 8 * GIB * 1024
    discard(b, "solo", "reuse")
    discard(c, "pad", "adjust")
    assert measure(s) == initial


def grow(s, n, measure):
    _, b, c = n.values()
    c.run(
        'set -e; test "$(head -c8 /probe/payload)" = marker-1; test "$(head -c8 /data/payload)" = marker-3; test "$(cat /probe/epoch)" = successor'
    )
    before = measure(s)
    assert 45 * GIB <= before < 45 * GIB + 8192
    assert quota_only(b.run(extent("restore", 18 * GIB), success=False, timeout=150))
    used = measure(s)
    assert used <= LIMIT
    discard(b, "restore")
    assert measure(s) == before
    fact(
        "restoreRefused",
        deficitKiB=before + 18 * GIB - LIMIT,
        afterRefusalKiB=used,
        afterCleanupKiB=before,
    )
    grown = 100 * GIB
    s.run(f"set -eu; setquota -P 17001 0 {grown} 0 5000 /pool; sync -f /pool")
    assert measure(s, grown) == before
    b.run(extent("restore", 18 * GIB), timeout=150)
    b.run(
        'set -e; printf recovered |dd of=/data/restore conv=notrunc,fsync status=none; test "$(head -c9 /data/restore)" = recovered; test "$(head -c8 /data/payload)" = marker-2'
    )
    used = measure(s, grown)
    assert before + 18 * GIB <= used <= grown
    c.run(
        'set -e; test "$(head -c8 /probe/payload)" = marker-1; test "$(cat /data/version)" = c1'
    )
    allocated = Path("account.raw").stat().st_blocks * 512
    assert allocated < 800 * 1024**2
    fact(
        "grown",
        projectKiB=used,
        limitKiB=grown,
        sparseHostBytes=allocated,
        fullPayload=False,
    )
