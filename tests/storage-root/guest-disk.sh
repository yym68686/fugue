#!/bin/sh
# Guest-only. The dedicated virtio serial and boot argument are both required.
set -eu
test "$(cat /sys/block/vda/serial)" = FUGUE_DISPOSABLE
phase="$1"
grep -qw "phase=$phase" /proc/cmdline
if [ "$phase" = rescue ]; then
    ! grep -qw vda /proc/mounts
    e2fsck -fn /dev/vda
    tune2fs -O project -Q prjquota /dev/vda
    e2fsck -fn /dev/vda
    tune2fs -l /dev/vda | grep -E 'Filesystem (UUID|features)|Project quota'
    exit
fi
prefix=
if [ "$phase" = create ]; then
    test ! -e /data/bin
    mkfs.ext4 -q -F -O '^quota,^project' -b 4096 -i 65536 -E nodiscard /dev/vda
    mount /dev/vda /data
    mkdir -p /data/dev /data/proc /data/run /data/sys /data/tmp
    cp -a /bin /usr /lib* /sbin /etc /guest-disk.sh /data/
    chroot /data /bin/sh -ec '/bin/python3 -IB -c "import ctypes, fcntl, hashlib, socket"'
    prefix=/data
else
    trap 'echo "FAIL $phase"; poweroff -f' EXIT
    test "$$" = 1
    findmnt -n -M / -o FSTYPE,SOURCE,OPTIONS
    test "$(findmnt -n -M / -o SOURCE)" = /dev/vda
fi
echo "filesystem $(blkid /dev/vda)"
image=$prefix/var/lib/fugue/lvm-localpv/fugue-vg.img
if [ "$phase" = create ]; then
    mkdir -p "$(dirname "$image")"
    truncate -s 8G "$image"
fi
loop=$(losetup --find --show "$image")
mkdir -p /etc/lvm /run/lock/lvm
echo 'activation { udev_sync=0 udev_rules=0 } devices { use_devicesfile=0 }' >/etc/lvm/lvm.conf
if [ "$phase" = create ]; then
    lvm pvcreate "$loop"
    lvm vgcreate fugue-vg "$loop"
    lvm lvcreate -L 5G -n primary fugue-vg
    lvm lvcreate -L 2G -n workspace fugue-vg
    echo persisted | dd of=/dev/mapper/fugue--vg-workspace bs=4096 conv=fsync
else
    lvm vgchange -ay fugue-vg
fi
test "$(dd if=/dev/mapper/fugue--vg-workspace bs=10 count=1 2>/dev/null)" = persisted
lvm lvs --noheadings --units b -o vg_uuid,lv_uuid,lv_name,lv_size | sort > /ids
if [ "$phase" = create ]; then
    cp /ids /data/original
else
    cmp /ids /original
fi
echo "FACT two original LVs and data intact"
if [ "$phase" = enroll ] || [ "$phase" = restart ]; then
    /bin/python3 -IBu /bin/check.py "$phase"
fi
lvm vgchange -an fugue-vg
losetup -d "$loop"
if [ "$phase" = create ]; then
    umount /data
else
    sync
    mount -o remount,ro /dev/vda /
    echo "PASS $phase"
    trap - EXIT
    poweroff -f
fi
