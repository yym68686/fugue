#!/bin/sh
# Guest-only side of a single closed NFSv4.1 service boundary.
set -eu
test "$(hostname)" = store
test "$(readlink /bin/sh)" = dash
test "$$" = 1
state=$1 root=$2 address=$3 peer=$4 uid=$5
test -d "$state" && test -d "$root"
test "$(stat -c %u "$root")" = "$uid"
mount -t tmpfs tmpfs /run
mkdir -p /run/rpcbind /run/lock /run/rpc_pipefs
mount -t tmpfs tmpfs /var/lib/nfs
mkdir -p /var/lib/nfs/sm /var/lib/nfs/sm.bak /var/lib/nfs/rpc_pipefs /var/lib/nfs/v4recovery
mount -t rpc_pipefs rpc_pipefs /var/lib/nfs/rpc_pipefs
mount -t nfsd nfsd /proc/fs/nfsd
mount --bind "$root" /instance
test "$(stat -c %d:%i "$root")" = "$(stat -c %d:%i /instance)"
test "$(ls -1 /sys/class/net | wc -l)" -ge 1
test "$(ip -o link | wc -l)" -eq 2
ip link set lo up
ip link set writer up
ip addr add "$address/30" dev writer
printf '/instance %s(rw,fsid=0,sync,subtree_check,all_squash,anonuid=%s,anongid=%s)\n' "$peer" "$uid" "$uid" > "$state/exports"
mount --bind "$state/exports" /etc/exports
rpcbind -w
rpc.mountd -N 3 -u
rpc.nfsd -H "$address" -N 3 -G 10 -L 10 2
exportfs -ra
exportfs -v
grep -w /instance /var/lib/nfs/etab
test "$(wc -l </var/lib/nfs/etab)" = 1
test "$(cat /proc/fs/nfsd/threads)" = 2
grep -q '+4.1' /proc/fs/nfsd/versions
ip -br link
ss -lt
echo serving >"$state/ready"
while test ! -e "$state/stop"; do sleep .1; done
# Remove ingress first. Drain requests and release locks in this namespace
# before making a durable barrier. No action depends on client responsiveness.
ip link set writer down
wg set writer peer "$(cat "$state/peer")" remove
test -z "$(wg show writer peers)"
ip link del writer
test "$(ip -o link | wc -l)" = 1
echo 0 >/proc/fs/nfsd/threads
test "$(cat /proc/fs/nfsd/threads)" = 0
exportfs -au
test ! -s /var/lib/nfs/etab
/bin/sync -f /instance
umount /instance
echo drained >"$state/drained"
