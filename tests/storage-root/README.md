# Isolated root project exercise

Run `bash tests/storage-root/verify.sh` from the repository root. Use a
Docker builder capable of running Debian amd64 build steps. The build
downloads Debian packages and the Go verifier may need module access.
The guest has no network, host disk, shared mount, Kubernetes credentials
or production data. The unprivileged QEMU process owns one sparse image
on a temporary filesystem. The disposable disk, serial and size are
checked in the guest before initialization. Run only the wrapper.

Five cold boots exercise a Debian 13 root filesystem and the embedded
updater. The first creates two synthetic LVs inside an 8 GiB loop image.
The second checks the unmounted root, enables project accounting and
enforcement, and checks again. The third verifies legacy activation before
enrollment. The last two run from the real ext4 root, use the firmware
UUID, verify both original LV identities and data, exercise user namespace
block and inode limits and check a larger grant and retained project.
Those two boots require `nodelalloc`. A fifth sparse write that requires
both data and extent metadata must fail with EDQUOT while the project
remains within its hard limit. A mount missing this option fails validation.
A real watcher reports readiness and liveness over a Unix socket. Removing
the project's ceiling must stop a writer with an open descriptor while
host fsync still works. The Go reader validates both inventory
digests, using their original sample times.

The guest simulates systemd management calls and an inactive K3s worker
during registration. It uses an isolated cgroup hierarchy and a synthetic
workload. The guest does not qualify a real CSI or OpenEBS installation,
Kubernetes admission, a remote backup target, an operator rescue console
or an actual production host. Keep the [deployment checks](../../docs/storage/root-directory-pilot.md)
separate.
