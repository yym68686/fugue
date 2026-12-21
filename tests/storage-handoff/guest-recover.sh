#!/bin/sh
# Run only by the owner of the private QEMU processes after waitpid
# has confirmed that the previous disk owner was killed.
set -eu
test "$(hostname)" = store
test "$(cat /sys/block/vda/serial)" = account
test "$(cat /sys/block/vda/ro)" = 0
test -z "$(ip netns list)"
cd /pool/leases
test "$(blkid -s UUID -o value /dev/vda)" = "$1"
test "$(cat registered)" = "$1"
test "$(cat /proc/sys/kernel/random/boot_id)" = "$3"
test "$2" != "$3"
quotaon -pP /pool |grep -q ' is on'
exec 9>a.lock
flock -x 9
read -r epoch status disk inode boot peer <a
test "$epoch" = 2 && test "$status" = drained || exit 21
test "$disk" = "$1" && test "$boot" = "$2" || exit 22
test "$inode" = "$(stat -c %i /pool/services/a)"
printf '%s drained %s %s %s %s\n' "$epoch" "$disk" "$inode" "$3" "$peer" >a.new
sync a.new
mv a.new a
sync -f .
