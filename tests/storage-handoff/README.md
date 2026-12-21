# Workspace storage qualification in isolated guests

This test runs the data path of a candidate shared storage service. It does
not install a driver, configure a runtime, approve a storage device or grant
access to any workspace. It has no connection to a Fugue server.

## Run

Use an ARM64 Docker host with several GiB of free memory, Go 1.25.10 or
newer, and a Debian 13 ARM64 fixture image. Build the image once, or use an
already built image containing the packages and kernel in
[provision.sh](provision.sh). Image preparation and the initial Go module
download need package access. The scenarios use separate, networkless
Docker runs with user-space emulation. A test can take several minutes.
Run the suites sequentially on an otherwise idle host.

```sh
cd tests/storage-handoff
docker build --platform linux/arm64 -t storage-lab:local .
bash verify.sh storage-lab:local capacity
bash verify.sh storage-lab:local extents
bash verify.sh storage-lab:local handover
```

All three scenarios must exit zero. Retain the lines beginning with `FACT `,
including the kernel, options, exact snapshot IDs and the final
`complete` event. A timeout, missing evidence, failed check or interrupted
process is inconclusive for deployment. The local credentials, peer keys
and raw disks disappear with the test. Never run guest scripts on a node.

To reproduce the rejected baseline separately, run
`bash verify.sh storage-lab:local delayed`. This runs the fragmented-write
check on fresh storage with delayed allocation. It exits nonzero on a
violation. Only a measured violation counts as a negative result. An error
during setup, writeback or cleanup is inconclusive.
On Linux 6.12 we observed a fifth noncontiguous 4 KiB write consume 8 KiB
including metadata, moving the project charge from 61,436 to 61,444 KiB
against a 61,440 KiB hard limit. Check the
[ext4 metadata allocation path](https://github.com/torvalds/linux/blob/v6.12/fs/ext4/balloc.c#L699-L706)
and [allocation options](https://www.kernel.org/doc/html/v6.12/admin-guide/ext4.html).
With `nodelalloc` the write was refused and a different client could still
use the last page. This result covers the specified workloads and kernel.
It does not establish a universal bound on filesystem overhead.

## What the tests verify

- Three independent Linux clients mount separate NFSv4 service roots.
  One storage kernel owns the ext4 device and the inherited project ID.
  Two clients may occupy the same underlying workspace only through their
  private exports. Each export has a single mapped non-root identity, a
  private NFS server in its own namespaces and one rotating WireGuard peer.
  See the [network namespace model](https://www.wireguard.com/netns/) and
  [NFS subdirectory limitations](https://man7.org/linux/man-pages/man5/exports.5.html).
  The client kernels represent trusted platform nodes.
- The capacity test writes 20, 15 and 10 MiB, competes for the last 2 MiB
  in both orders, fills it from one client, and reuses 8 MiB released by
  another. It checks committed blocks after failed writes, fragmented
  writes, quota enforcement and release without a controller. Short
  writes can consume space. An unlink alone cannot prove that space was
  returned. A deleted file held open by the storage kernel remains
  charged until close. Scratch files for successive races are truncated
  explicitly and the starting balance is checked on the server.
- The extents test uses NFSv4.2 ALLOCATE and synchronized markers to
  exercise the 60 GiB and 100 GiB limits on a sparse 112 GiB guest disk.
  It checks the surviving files after writer handoff and the peak space
  for a separate 18 GiB restore. It measures allocated extents. Only the
  smaller NFSv4.1 test writes the full payload. After an expected quota
  error a client filesystem sync can still return an I/O error. The test
  records it and checks cleanup on the server before counting any release.
- Handover keeps an old client alive with a locked descriptor and a dirty
  shared mapping. An exclusive server-side journal binds the filesystem,
  service root, writer generation and boot. New authority is refused until
  the old peer and listener are gone, the private
  [NFS server has discarded its state](https://docs.kernel.org/admin-guide/nfs/nfsd-admin-interfaces.html)
  and the storage barrier is durable. The test interrupts that transition,
  resumes it and checks the old client after the network recovers.
  A hard mount can remain blocked. The check concerns persistence and the
  new holder's ability to write.
- All synthetic members allow temporary local snapshots. After flushing
  acknowledged writes the harness freezes the filesystem, copies its raw
  image, and thaws it. Only the snapshot reader sees the temporary copy.
  It verifies the historical identity and exposes only the authorized
  read-only root to an unprivileged restic process. Three restore points
  go to a disk-backed S3 test double in a separate guest. A guest with a single
  empty disk and a connection only to the vault verifies the repository,
  selects the first point, restores as the service user and verifies the
  file digest, permissions, links, sparse allocation, project inheritance
  and a new write. The original and neighboring services remain separate.
- A forced storage VM exit simulates losing the parent owner. A fresh
  server refuses old and new grants. Only the supervisor owning the
  exclusive local QEMU process can establish that this writer exited.
  The test uses that fact to recover one member with a new peer and a
  higher generation. Other members remain blocked.
- The cold restore starts after all guest kernels stop and the original
  disk, snapshots and first recovery disk are gone. A fresh process uses
  the saved catalog and its separately retained digest, the synthetic key
  and the vault device mounted read-only. The digest is trusted by this
  local supervisor only. The test rejects an untrusted catalog before
  boot, then withholds data packs and requests an unknown snapshot.
  Both failures must leave the target unformatted. A clean recovery
  verifies the first point again. The vault must see no write requests
  and its disk digest must remain unchanged. This exercises a cold data
  restore in one test container. No external identity, provider durability
  or cluster failover is implied.

## Release boundary

Keep production admission closed pending real CSI snapshot and clone
verification, independent remote storage and catalog recovery, multi-host
writer and parent fencing, sustained performance measurements and operator
approval of the exact devices, budgets and pilot. This fixture provides
neither a Kubernetes admission decision nor proof about R2, Longhorn,
cluster isolation, production storage costs or database consistency.
It must never be used as an enrollment or failover mechanism.
