#!/bin/sh
set -eu
test "$(hostname)" = vault
test "$(ls /sys/block | grep '^vd')" = vda
test "$(cat /sys/block/vda/serial)" = vault
test "$(ip -o link | wc -l)" = 2
test ! -f /synthetic-password
case "$1" in
archive)
    test "$(cat /sys/block/vda/ro)" = 0
    test -z "$(blkid -o value -s TYPE /dev/vda || true)"
    mkfs.ext4 -q -b 4096 /dev/vda
    mount -t ext4 -o rw,nosuid,nodev /dev/vda /archive
    test ! -f /archive/bucket.db
    ;;
missing|cold)
    test "$(cat /sys/block/vda/ro)" = 1
    mount -t ext4 -o ro,noload,nosuid,nodev /dev/vda /archive
    grep ' /archive ext4 ro,' /proc/mounts
    test -s /archive/bucket.db
    ;;
*) exit 7 ;;
esac
/bin/setsid /vault "$1" </dev/null >/tmp/ops 2>&1 &
echo $! >/state/pid
for tick in $(seq 1 80); do
    if ss -ltpn | grep -q ':9000 ';then break;fi
    sleep .1
done
cat /tmp/ops
ss -ltpn | grep ':9000 '
kill -0 "$(cat /state/pid)"
echo BOOT "$(cat /proc/sys/kernel/random/boot_id)"
