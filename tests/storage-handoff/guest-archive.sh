#!/bin/sh
# Invoked inside a read-only snapshot guest or a separate empty recovery
# guest. Neither is connected to the service network.
set -eu
umask 077
export GOMAXPROCS=1 GOMEMLIMIT=260MiB
export RESTIC_PASSWORD_FILE=/synthetic-password RESTIC_REPOSITORY=s3:http://10.77.4.2:9000/volume-a
export AWS_ACCESS_KEY_ID=fixture AWS_SECRET_ACCESS_KEY=fixture AWS_DEFAULT_REGION=us-east-1
test "$(ls /sys/block | grep '^vd')" = vda
test "$(ip -o link | wc -l)" = 2
ping -c1 -W6 10.77.4.2
rest() {
    restic -o s3.bucket-lookup=path --no-cache "$@"
}
case "$(hostname)" in
reader)
    test "$(cat /sys/block/vda/serial)" = snapshot
    test "$(cat /sys/block/vda/ro)" = 1
    mount -t ext4 -o ro,noload /dev/vda /pool
    test "$(blkid -s UUID -o value /dev/vda)" = "$1"
    read -r epoch status disk inode owner peer </pool/leases/a
    test "$epoch" = 2
    test "$status" = active
    test "$disk" = "$1"
    test "$inode" = "$2"
    test "$inode" = "$(stat -c %i /pool/services/a)"
    test "$owner" = "$3"
    test "$(stat -c %u /pool/services/a)" = 40001
    test -f /pool/services/b/neighbor-b
    test -f /pool/services/c/neighbor-c
    test "$(cat /pool/services/a/epoch)" = successor
    mkdir /stable
    mount --bind /pool/services/a /stable
    grep -E ' /stable .* ro,' /proc/mounts
    test "$(stat -c %d:%i /stable)" = "$(stat -c %d:%i /pool/services/a)"
    setpriv --reuid=40001 --regid=40001 --clear-groups --bounding-set=-all --no-new-privs \
        /bin/sh /guest-export.sh "$4"
    umount /stable
    umount /pool
    ;;
restore)
    # The backup writer is gone. Allow a reader that cannot write any
    # repository locks. Cold recovery also enforces this at both the
    # object endpoint and the underlying block device.
    rest() { restic -o s3.bucket-lookup=path --no-cache --no-lock "$@"; }
    rest check --read-data
    rest snapshots --json > /tmp/index
    jq -e --arg id "$1" 'length==3 and any(.[]; .id==$id and .paths==["/stable"] and .hostname=="volume-a")' /tmp/index || exit 72
    test "$(cat /sys/block/vda/serial)" = target
    test "$(cat /sys/block/vda/ro)" = 0
    test ! -e /stable
    test ! -e /pool/services
    test -z "$(blkid -o value -s TYPE /dev/vda || true)"
    mkfs.ext4 -q -b 4096 -O quota,project -E quotatype=prjquota /dev/vda
    mount -t ext4 -o prjquota,nodelalloc /dev/vda /archive
    mkdir /archive/isolated
    chattr -p 19003 +P /archive/isolated
    setquota -P 19003 0 61440 0 5000 /archive
    quotaon -pP /archive | grep ' is on'
    for point in $(jq -r '.[].id' /tmp/index); do
        rest ls --json "$point" > /tmp/listing
        jq -se '[.[]|select(.struct_type=="node")|.path] as $p | ($p|length>10) and all($p[]; . == "/stable" or startswith("/stable/")) and all($p[]; (contains("neighbor-b") or contains("neighbor-c") or contains("after-snapshot"))|not)' /tmp/listing
    done
    chown 40001:40001 /archive/isolated
    # Restoration also runs as the service, subject to project quota.
    chmod 711 /archive
    setpriv --reuid=40001 --regid=40001 --clear-groups --no-new-privs --bounding-set=-all \
        env HOME=/tmp restic -o s3.bucket-lookup=path --no-cache --no-lock restore "$1" --target /archive/isolated --sparse --verify
    cd /archive/isolated/stable
    test "$(cat marker)" = before
    test "$(cat version)" = a2
    test "$(cat epoch)" = successor
    test ! -e after-snapshot
    test ! -e neighbor-b
    test ! -e neighbor-c
    test "$(stat -c '%i' marker)" = "$(stat -c '%i' hard)"
    test "$(stat -c '%u:%g:%a:%Y' marker)" = "$2"
    test "$(readlink relative)" = marker
    test "$(stat -c %s payload)" = 20971520
    test "$(stat -c %s sparse)" = 8388608
    test "$(stat -c %b sparse)" -lt 16384
    find . -type f -exec lsattr -p {} \; > /tmp/attrs
    awk '($1!=19003){exit 1} END{if (NR<10)exit 2}' /tmp/attrs
    setpriv --reuid=40001 --regid=40001 --clear-groups /bin/sh -c 'echo recovered > new-write; sync new-write'
    lsattr -p new-write |grep 19003
    repquota -vPn /archive | grep '^#19003 '
    echo CONTENT "$(sha256sum payload sparse marker epoch hard small/* |sha256sum |cut -d' ' -f1)"
    cd /
    umount /archive
    ;;
*) exit 2 ;;
esac
