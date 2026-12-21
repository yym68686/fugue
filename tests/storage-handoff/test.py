import re
import signal
import subprocess as sp
import sys
import time

from harness import VM, fact, hostfs, procs

EXTENTS = sys.argv[1:] == ["extents"]
UNIT_KIB = 1024**2 if EXTENTS else 1024
LIMIT_KIB = 60 * UNIT_KIB
PROTOCOL = "4.2" if EXTENTS else "4.1"


def prepare(delayed):
    s = VM("store")
    s.read(ready=True)
    nodes = {i: VM("node" + str(i), i) for i in range(1, 4)}
    s.run(
        'set -e; /bin/setsid /sbin/ip -V | grep iproute2; /bin/setsid /bin/unshare --version | grep util-linux; test "$(readlink /bin/sh)" = dash; wg --version'
    )
    hostfs(s, delayed, LIMIT_KIB)
    s.run(
        "set -e; which wg; /sbin/ip -br link; grep -w nfsd /proc/filesystems; ss -lnt; mkdir -m 0700 /pool/leases; chmod 0700 /pool; stat -c %d:%i /pool/services/a"
    )
    for i, n in nodes.items():
        n.read(ready=True)
        n.run(f"set -e; ping -c1 -W5 10.77.{i}.1; which ip; ip -br link")
    s.run(
        """set -e; dev=$(awk '$2=="/pool"{print $1}' /proc/mounts); disk=$(blkid -s UUID -o value "$dev"); test -n "$disk"; echo "$disk" >/pool/leases/registered; for d in a b c; do echo 0 drained "$disk" "$(stat -c %i /pool/services/$d)" "$(cat /proc/sys/kernel/random/boot_id)" none >"/pool/leases/$d"; done; /bin/sync -f /pool"""
    )
    return s, nodes


def key(vm, path):
    _, out = vm.run(
        f"set -e; umask 077; test ! -e {path}; wg genkey >{path}; echo PEER $(wg pubkey <{path})"
    )
    return public(out)


def public(lines):
    (found,) = [s.split()[1] for s in lines if s.startswith("PEER ")]
    assert re.fullmatch("[A-Za-z0-9+/]{43}=", found)
    return found


def barrier(s, member, epoch):
    s.run(f"/bin/sh /guest-writer.sh withdraw {member} {epoch}", timeout=55)
    s.run(f'test "$(cut -d " " -f1-2 /pool/leases/{member})" = "{epoch} drained"')
    fact("withdrawn", member=member, epoch=epoch, authority="storage")


def reject(s, cmd, code):
    status, _ = s.run(cmd, success=False, timeout=15)
    assert status == code, (status, code)


def measure(s, expected=LIMIT_KIB):
    _, lines = s.run("sync -f /pool; repquota -vPn /pool |grep '^#17001 '")
    parts = next(line for line in lines if line.startswith("#17001 ")).split()
    used, limit = int(parts[2]), int(parts[4])
    assert used >= 0 and limit == expected
    return used


def issue(s, client, volume, epoch, i, slot="/data"):
    j = "abc".index(volume) + 1
    port = 40100 + j
    name = f"{volume}{epoch}"
    addr = f"10.99.{j}.1"
    peer = f"10.99.{j}.2"
    clientkey = key(client, "/state/" + name + ".key")
    _, out = s.run(
        f"/bin/sh /guest-writer.sh issue {volume} {epoch} {clientkey}", timeout=55
    )
    serverkey = public(out)
    client.run(
        f"set -e; ip link add w{name} type wireguard; wg set w{name} private-key /state/{name}.key peer {serverkey} allowed-ips {addr}/32 endpoint 10.77.{i}.1:{port}; ip addr add {peer}/30 dev w{name}; ip link set w{name} up; ping -c1 -W6 {addr}; ip -br address"
    )
    client.run(
        f'set -e; /bin/mount -t nfs4 -o vers={PROTOCOL},proto=tcp,sec=sys,nosuid,nodev,noexec,rsize=262144,wsize=262144,retry=0,timeo=15,retrans=2,hard {addr}:/ {slot}; grep " {slot} " /proc/mounts |grep -F "vers={PROTOCOL},"; test $(stat -c %u {slot}) = {40000 + j}; test ! -e {slot}/services; echo {name} >{slot}/version; /bin/sync {slot}/version',
        timeout=70,
    )
    s.run(
        f'set -e; test "$(cat /pool/services/{volume}/version)" = {name}; test "$(stat -c %u /pool/services/{volume}/version)" = {40000 + j}; lsattr -pd /pool/services/{volume}/version|grep 17001'
    )
    fact(
        "writer",
        protocol=PROTOCOL,
        member=volume,
        epoch=epoch,
        client=i,
        port=port,
        uid=40000 + j,
    )

    return clientkey, serverkey


def number(vm, command):
    _, out = vm.run("set -e; " + command)
    return int(out[-1])


def populate(s, n):
    a, b, c = n.values()
    oldpeer, prev = issue(s, a, "a", 1, 1)
    issue(s, b, "b", 1, 2)
    issue(s, c, "c", 1, 3)
    sizes = [20, 15, 10]
    for idx, (client, count) in enumerate(zip(n.values(), sizes), 1):
        if EXTENTS:
            write = (
                f"fallocate -l {count}G /data/payload; "
                f"printf marker-{idx} | dd of=/data/payload conv=notrunc,fsync status=none"
            )
        else:
            write = f"dd if=/dev/zero of=/data/payload bs=1M count={count} conv=fsync status=none"
        client.send(
            f'set -eu; test "$(cat /data/version)" = "{chr(96 + idx)}1"; {write}; '
            f'test "$(stat -c %s /data/payload)" = {count * UNIT_KIB * 1024}'
        )
    for client in n.values():
        client.read(timeout=120)
    used = measure(s)
    expected = sum(sizes) * UNIT_KIB
    assert expected <= used < expected + min(UNIT_KIB, 8192)
    fields = (
        {"dataGiB": sizes, "payloadMarkers": True, "fullPayload": False}
        if EXTENTS
        else {"dataMiB": sizes}
    )
    fact("combined", usedKiB=used, limitKiB=LIMIT_KIB, exportRoots=3, **fields)
    return oldpeer, prev


def handover(s, n, oldpeer, prev):
    a, b, c = n.values()
    # A real advisory lock, a long-lived descriptor and delayed writes.
    # The old client is deliberately kept alive through the handover.
    a.run("/bin/sh /guest-partition.sh isolate", timeout=42)
    b.run(
        """set -e; /bin/setsid /bin/sh -c 'x=0; while test ! -f /state/halt;do x=$((x+1)); echo "$x" >/data/next; sync /data/next; mv /data/next /data/pulse; sleep .3; done' </dev/null >/tmp/pulse 2>&1 & echo $! >/state/pulse"""
    )
    b.run(
        "set -e; for k in $(seq 1 80); do test ! -f /data/pulse || break; sleep .1; done; cat /tmp/pulse; test -s /data/pulse"
    )
    s.run(
        'set -e; test "$(cat /pool/services/a/epoch)" = old; test "$(head -c 1 /pool/services/a/page)" = o'
    )
    left = number(s, "cat /pool/services/b/pulse")
    # An unreachable client may still write. Only the storage server can
    # revoke its authority. Interrupt after the last transport is removed.
    reject(s, "/bin/sh /guest-writer.sh issue a 2 invalid", 21)
    reject(s, "/bin/sh /guest-writer.sh withdraw a 1 interrupt", 73)
    reject(s, "/bin/sh /guest-writer.sh issue a 2 invalid", 21)
    s.run(
        'set -e; test "$(cut -d " " -f2 /pool/leases/a)" = draining; test ! -e /run/netns/a1'
    )
    barrier(s, "a", 1)
    barrier(s, "a", 1)
    reject(s, "/bin/sh /guest-writer.sh issue a 2 " + oldpeer, 24)
    newpeer, newserver = issue(s, c, "a", 2, 3, "/probe")
    assert oldpeer != newpeer and prev != newserver
    reject(s, "/bin/sh /guest-writer.sh withdraw a 1", 21)
    reject(s, "/bin/sh /guest-writer.sh issue a 1 invalid", 21)
    c.run(
        f"""set -e; test "$(cat /probe/epoch)" = old; test "$(head -c 1 /probe/page)" = o; echo successor >/probe/page; sync /probe/page; test "$(cat /data/version)" = c1; test "$(stat -c %s /probe/payload)" = {20 * UNIT_KIB * 1024}; ( flock -xn 4; printf successor >&4 ) 4<>/probe/epoch; sync /probe/epoch; test "$(cat /probe/epoch)" = successor"""
    )
    a.run("/bin/sh /guest-partition.sh reconnect")
    a.run("ping -c1 -W2 10.99.1.1", success=False)
    # Wait longer than the test lease. Confirm current service progress and
    # inspect the authoritative filesystem after the old client reconnects.
    for i in range(3):
        c.run(
            f'set -e; echo {i} >/probe/commit; sync /probe/commit; test "$(cat /data/version)" = c1'
        )
        time.sleep(4)
    a.run("/bin/sh /guest-partition.sh verify")
    b.run(
        'set -e; kill -0 $(cat /state/pulse); touch /state/halt; test "$(cat /data/version)" = b1'
    )
    right = number(s, "cat /pool/services/b/pulse")
    assert right > left
    s.run(
        f'set -e; sync -f /pool; test "$(cat /pool/services/a/epoch)" = successor; test "$(cat /pool/services/a/commit)" = 2; test "$(cat /pool/services/a/page)" = successor; test ! -e /pool/services/a/forbidden; test "$(ip netns exec a2 wg show writer peers)" = {newpeer}; test "$(cat /pool/services/c/version)" = c1'
    )
    fact(
        "handover",
        fromClient=1,
        toClient=3,
        previousKernelOnline=True,
        oldNetworkRecovered=True,
        oldPeerAccepted=False,
        oldWritesCommitted=False,
        dirtyMappingVerified=True,
        oldLockReplaced=True,
        interruptedWithdrawalRecovered=True,
        rejectedReplay=True,
        storageEpoch=2,
        neighborProgress=[left, right],
        sharedKiB=measure(s),
        scope="synthetic-local",
    )


def restart(s, n):
    barrier(s, "a", 2)
    before = measure(s)
    s.run("set -eu; test $(cut -d' ' -f2 /pool/leases/b) = active; sync -f /pool")
    _, report = s.run(
        "set -e; echo SOURCE $(cat /pool/leases/registered) $(cat /proc/sys/kernel/random/boot_id)"
    )
    (owner,) = [row.split()[1:] for row in report if row.startswith("SOURCE ")]
    disk, old = owner
    old_process = s.p
    assert old_process.poll() is None
    old_process.kill()
    terminated = old_process.wait(timeout=10)
    assert terminated == -signal.SIGKILL
    cold = VM("store")
    cold.read(ready=True)
    cold.run(
        'set -e; test "$(cat /sys/block/vda/serial)" = account; mount -t ext4 -o prjquota,nodelalloc /dev/vda /pool; grep -w /pool /proc/mounts | grep -w nodelalloc; test "$(cat /pool/services/b/neighbor-b)" = remaining; test "$(cat /pool/services/a/epoch)" = successor; test -z "$(ip netns list)"'
    )
    assert before == measure(cold) <= 61440
    reject(cold, "/bin/sh /guest-writer.sh issue a 3 invalid", 22)
    reject(cold, "/bin/sh /guest-writer.sh issue b 2 invalid", 21)
    reject(cold, "/bin/sh /guest-writer.sh withdraw b 1", 21)
    fact(
        "restart",
        oldOwnerProved=False,
        newGrants=0,
        retainedKiB=before,
        availability="blocked",
    )
    _, lines = cold.run("echo NEW $(cat /proc/sys/kernel/random/boot_id)")
    (new,) = [r.split()[1] for r in lines if r.startswith("NEW ")]
    assert old != new and all(
        re.fullmatch("[a-f0-9-]{36}", x) for x in (disk, old, new)
    )
    takeover = f"/bin/sh /guest-recover.sh {disk} {old} {new}"
    reject(cold, f"/bin/sh /guest-recover.sh {disk} {disk} {new}", 22)
    # This supervisor owns all disk writers. A production handoff must
    # instead wait for an independent storage-provider fence of the owner.
    assert old_process.returncode == -signal.SIGKILL
    cold.run(takeover)
    reject(cold, takeover, 22)
    issue(cold, n[2], "a", 3, 2, "/probe")
    n[2].run(
        'set -eu; test "$(cat /probe/epoch)" = successor; test "$(cat /probe/page)" = successor; test "$(cat /probe/after-snapshot)" = later; echo online-after-owner-change > /probe/epoch; sync /probe/epoch'
    )
    n[3].run("ping -c1 -W5 10.77.3.1")
    n[3].run("ping -c1 -W2 10.99.1.1", success=False)
    cold.run(
        'set -eu; test "$(cat /pool/services/a/epoch)" = online-after-owner-change; test "$(cat /pool/services/b/neighbor-b)" = remaining'
    )
    assert before == measure(cold) <= 61440
    barrier(cold, "a", 3)
    fact(
        "ownerHandoff",
        fence="local-qemu-process-exit",
        epoch=3,
        client=2,
        retainedKiB=before,
        oldReceiptRejected=True,
        unreviewedMembersDisabled=True,
    )
    return cold


try:
    if not __debug__:
        raise RuntimeError("assertions must be enabled")
    s, n = prepare(sys.argv[1:] == ["delayed"])
    peers = populate(s, n)
    if sys.argv[1:] in (["capacity"], ["delayed"]):
        from capacity import fragmented, race

        fragmented(s, n, measure)
        if sys.argv[1:] == ["capacity"]:
            race(s, n, measure)
    elif EXTENTS:
        from extents import compete, grow

        compete(s, n, measure)
        handover(s, n, *peers)
        grow(s, n, measure)
    elif sys.argv[1:] == ["handover"]:
        handover(s, n, *peers)
        from archive import archive, cold_restore

        catalog, boot = archive(s, n)
        successor = restart(s, n)
        cold_restore(successor, n, catalog, boot)
    else:
        raise ValueError("expected capacity, extents, delayed or handover")
    fact("complete", scenario=sys.argv[1])
finally:
    for p in procs:
        if p.poll() is None:
            p.terminate()
    for p in procs:
        try:
            p.wait(timeout=6)
        except sp.TimeoutExpired:
            p.kill()
            p.wait()
