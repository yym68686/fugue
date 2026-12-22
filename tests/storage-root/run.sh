#!/bin/bash
# Run inside an unprivileged, networkless Debian fixture only.
set -euo pipefail
test "$PWD" = /work && test "$(id -u)" != 0 && test ! -e /dev/vda
test "$(findmnt -n -o FSTYPE -T /work)" = tmpfs
if test -e /fixture/root.cpio; then
    emulator=(qemu-system-x86_64 -M pc,accel=tcg -cpu max)
    kernel=/fixture/vmlinuz
    initrd=/fixture/root.cpio
    console=ttyS0
    disk=virtio-blk-pci
else
    python3 /handoff/bundle.py --root-project
    emulator=(qemu-system-aarch64 -M virt,accel=tcg -cpu cortex-a72)
    kernel="/boot/vmlinuz-$(cat /guest-version)"
    initrd=root.cpio
    console=ttyAMA0
    disk=virtio-blk-device
fi
truncate -s 40G synthetic.img
for phase in create rescue ordinary enroll restart; do
    echo "boot $phase"
    timeout 240 "${emulator[@]}" -m 1024 -nodefaults -uuid 01234567-89ab-cdef-0123-456789abcdef \
        -display none -serial stdio -monitor none -no-reboot -kernel "$kernel" \
        -initrd "$initrd" -append "console=$console panic=1 quiet rdinit=/init phase=$phase" \
        -drive file=synthetic.img,format=raw,if=none,id=disk \
        -device "$disk",drive=disk,serial=FUGUE_DISPOSABLE | tee "$phase.log"
    grep -q "^PASS $phase" "$phase.log"
done
