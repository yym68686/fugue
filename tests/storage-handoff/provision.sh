#!/usr/bin/env bash
# Install only in a disposable ARM64 Debian container. No guest uses the
# host's kernel modules, credentials, mount namespaces or network interfaces.
set -euo pipefail
export DEBIAN_FRONTEND=noninteractive
apt-get -o Acquire::Retries=1 -o Acquire::http::Timeout=45 update
apt-get -o Acquire::Retries=1 -o Acquire::http::Timeout=75 -y install --no-install-recommends \
 qemu-system-arm qemu-utils cpio zstd kmod busybox-static python3 e2fsprogs nfs-kernel-server nfs-common rpcbind \
 quota attr wireguard-tools file restic jq procps xz-utils util-linux coreutils libcap2-bin iproute2 udev lz4 lvm2
cd /tmp
kernel=$(apt-cache depends linux-image-arm64 |awk '/^[ ]*Depends: linux-image-[0-9]/{print $2;exit}')
test -n "$kernel"
echo "kernel=$kernel"
apt-get download "$kernel"
dpkg-deb -x ./linux-image-*.deb /
rm ./linux-image-*.deb
kern=$(basename /lib/modules/*)
depmod "$kern"
printf '%s\n' "$kern" >/guest-version
file /boot/vmlinuz-*
for m in virtio_mmio virtio_net virtio_blk nfsd nfsv4 nfs ext4 quota_v2 wireguard;do
  printf 'module=%s ' "$m"
  modprobe -S "$kern" --show-depends "$m"|tail -1
done
grep -E 'CONFIG_(QUOTA_.*|QFMT_V2|QUOTA|NFSD_V4|NFS_V4_1|NFS_FS|EXT4_FS|VIRTIO_BLK|VIRTIO_NET|VIRTIO_MMIO)=' /boot/config-* |head -24
qemu-system-aarch64 --version |head -1
restic version
ls /usr/sbin/*quota*|head -22
dpkg-query -W -f='${Package} ${Version}\n' qemu-system-arm restic quota nfs-kernel-server nfs-common rpcbind attr wireguard-tools e2fsprogs
apt-get clean
rm -rf /var/lib/apt/lists/*
