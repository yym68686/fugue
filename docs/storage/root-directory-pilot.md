# One elastic application volume on an existing worker

Use this profile for an explicitly approved ext4 root directory. The
[dedicated VG procedure](node-pools.md) remains available on separate
workers. Each worker has one immutable enrollment. Neither updating the
API nor downloading updater v72 enrolls a node. Existing claims retain
their storage classes and identities.

## Boundaries

* One managed shared runtime, one Kubernetes node UID, one workspace,
  one independent single-writer application volume. An internal worker
  owned by a tenant requires [exact owner delegation](legacy-adoption.md).
  A shared runtime label alone grants no access.
* Use the existing V2 directory provisioner, project quotas, grant journal
  and billing ledger. No full reservation, dedicated database, shared
  directory, replacement, legacy adoption or account-quota layout can
  consume this pool. An explicit class on an ordinary deployment stays
  explicit.
* A limit caps growth. A zero reservation does not preallocate blocks.
  Approved write grants still count against the workspace budget.
  Stopping retains the last confirmed grant. Automatic downward resizing
  is disabled because the dedicated-volume writer scan would cover the
  host filesystem. Keep the claim and journal until independent clearance
  and the ordinary retained-volume release checks succeed.

## Before maintenance

Rehearse cold boot, quota enforcement, loss of quota, recovery, runtime
isolation, billing and the actual provisioner on an isolated matching host.
The [guest test](../../tests/storage-root/README.md) covers the kernel and
updater. Complete the independent restore qualification for the service
before enabling production placement. Require an out-of-band boot and
recovery path before taking a root filesystem offline. A planned outage
does not protect against metadata damage.

Confirm all writers stopped, the existing loop service, original PV, VG,
LV and filesystem identities, system UUID, node UID, enrollment and
workload ownership. Preserve every original volume and verify normal
business service first. No enrollment command initializes media, enables
superblock features, changes partitions or edits boot configuration.

Use an existing 4 KiB ext4 root with `project` and `quota` enabled and
`rw,prjquota,nodelalloc` enforced. Verify `findmnt`, `tune2fs`, `setquota`, `repquota`,
Python 3, systemd, cgroup v2 and K3s user namespaces. Verify that all
writers and their descendants are confined to `kubepods.slice` and the
updater, K3s supervisor and independent host controls live outside it.
Require exclusive use of project IDs 10000 through 1048575 by this
executor. Reject another quota manager, project ID collision, alternate
writer, noncanonical path or ambiguous device. Check the backing image's
single loop association and verify that all other host write obligations
are bounded. A platform local-path request alone is insufficient proof
of a hard limit.

The `ext4_nodelalloc` capability is mandatory on this profile. In the
isolated Linux 6.12 guest, writing a fifth noncontiguous block charged an
extra extent tree block. With delayed allocation the charge reached
4,198,400 bytes against a 4,194,304-byte ceiling. With `nodelalloc` the
kernel refused the write at 4,190,208 bytes. The
[ext4 metadata path](https://github.com/torvalds/linux/blob/v6.12/fs/ext4/balloc.c#L699-L706)
accounts for metadata even when delayed allocation has reserved the data.
[Allocation at write time](https://www.kernel.org/doc/html/v6.12/admin-guide/ext4.html)
affects the whole mount. Check the original services' write throughput
and latency under the exact target kernel and mount options in isolation.
The updater verifies the mount without remounting it. Keep the pilot
disabled if this host-wide change cannot be accepted or verified.

## Prepare the worker only after approval

Use the new updater only on the selected worker. Prepare an empty
`/var/lib/fugue/pools/shared-v2/volumes` on the actual root mount. All
control directories must be root-owned, without group or world write
access, symlinks or covering mounts. The file
`/etc/fugue/node-storage-v2.json` is root-owned mode 0600. Supply the
approved `runtime_id`, `cluster_id`, `node_name`, `node_uid`, a fresh
`node_epoch` (16–96 letters, digits, underscores or hyphens),
`filesystem_uuid`, `driver_version` (`openebs-4.5.0`) and `inode_limit`.
Record the following attestations only after independent verification.

* `physical_backing_attested`, `directory_driver_verified`
* `user_namespaces_verified`, `exclusive_project_ids_verified`
* `pod_fence_verified`, `boot_guard_verified`

Each attestation must be boolean true. Omit all dedicated LV and account
settings. Set `root_directory` to the following measured properties.

| Property | Source |
| --- | --- |
| `system_uuid_sha256` | Lowercase hexadecimal SHA-256 of the lowercase canonical firmware product UUID, without a newline. Match the live Kubernetes system UUID. |
| `directory_inode` | Inode of the approved `volumes` directory |
| `host_reserve_bytes` | System, image, log, platform and maintenance margin. At least 5 GiB. The effective margin also covers the 10% filesystem watermark. |
| `legacy_image_inode`, `legacy_image_bytes` | Inode and exact logical size of `/var/lib/fugue/lvm-localpv/fugue-vg.img`. Both zero only when the file is absent. |
| `budget_bytes` | Additional delegated ceiling, aligned to 4096 bytes |
| `inode_limit` | Per-project hard limit, identical to the outer value |

At each admission and grant increase, available bytes must cover the
effective host reserve, remaining sparse image growth and unconsumed
delegated bytes. The filesystem already accounts for allocated blocks.
The inode check preserves a separate 10% margin. The updater blocks
legacy image expansion under this profile. Loss of headroom stops new
grants. A valid existing ceiling remains verifiable.

With K3s inactive, register once using `fugue-node-updater storage-register`.
Check the boot dependencies, then verify `fugue-node-storage-guard.service`,
`fugue-node-storage.timer`, system UUID, updater heartbeat and volume
identities. The enrollment stores an empty PV list and empty VG/LV fields.
The database stores SQL NULL for those two identities. No linear LV
capability is advertised.

## Review and launch

1. Choose one Hostpath provisioner. With a compatible existing provisioner,
   render the [V2 example](../../deploy/helm/fugue/examples/node-storage.yaml)
   with `--set-string nodeStorage.rootPilotNodeName="$NODE"`. Otherwise
   use the single-node installation below. Both profiles constrain the
   class to one hostname and omit the reserved class. Verify controller
   identity, claim and consumer admission, Retain, WaitForFirstConsumer,
   `hostUsers: false` and read-only prebinding before granting writes.
   Preserve existing classes and the Kubernetes default.
2. Approve the exact device and follow the [review sequence](node-pools.md)
   from `discovered` through `verifying` to `ready`. Use the measured
   `filesystem_bytes` as `elastic_device_bytes`, `max_volumes=1` and
   `logical_bytes` at or below `budget_bytes`. Require fresh evidence
   after entering verification. A hostname, device path or machine ID
   cannot substitute for the reviewed registration.
3. Review `observe`, then `explicit` in isolation and `default` for the
   approved workspace. Require `contract_eligibility=shared_ceiling`,
   `default_mode=elastic`, `required_node_capabilities=["root_project_v1"]`,
   `root_node_uid`, exactly one `included_tenants` entry and
   `rollout_percent=0`. Keep both `allow_full_reservation` and
   `allow_replacement` false. Review the exact impact and eligibility.
   Confirm with the original digest and revision. No order is created by
   reviewing a policy.
4. Before consuming the slot, run
   `fugue admin storage readiness "$RUNTIME" --node "$NODE" --require-root-pilot "$TENANT" --json`.
   This tests availability for a new pilot claim. The all-workspace
   `--require-elastic-default` check must still fail. An occupied pilot
   has no second slot.
5. Deploy one approved ordinary application within existing entitlement.
   For a 1 GiB budget specify `1Gi` and omit class and reservation. Verify
   `runtime_default`, `fugue-elastic-ext4-v2`, zero reservation, exact node
   UID, one writer, claim, backend and project identities, confirmed grant,
   retained sample after rebuild and billing. A request that exceeds the
   budget must fail without shrinking the requested size or falling back.

## First installation without a shared Hostpath controller

Verify there is no Hostpath controller, class or existing pilot claim.
Prepare an empty, root-owned `/var/lib/fugue/pools/shared-v2/volumes`
on the approved root. Keep placement disabled. Render only the storage
templates using the pinned Helm version from CI.

```sh
helm template fugue deploy/helm/fugue --namespace fugue-system \
  --set nodeStorage.enabled=true,nodeStorage.rootPilotProvisioner=true \
  --set-string nodeStorage.rootPilotNodeName="$NODE" \
  --show-only templates/node-storage.yaml --show-only templates/root-localpv.yaml
```

Review the entire render. Record `version` 1, `node`, `nodeUID`,
`systemUUIDSHA256` (same digest as enrollment) and `manifestSHA256`
(SHA-256 of the exact UTF-8 render including its trailing newline) in
`deploy/environments/production/node-storage/root-pilot.json`.
Only a change to that declaration on main selects the production job.
Use `python3 -B -m scripts.install_root_pilot` for server validation
without installation. CI checks the node, controller, existing objects
and rendered digest. It installs admission before provisioning permissions
and publishes the class after a stable driver rollout.

The standalone OpenEBS process runs on the approved Linux amd64 node
with the prepared directory as its sole host mount. Its service account
cannot create helper Pods or delete PVs. Admission constrains new PVs
to the claim UID, path, worker and Retain policy. The installation
creates no pool or volume. If interrupted, preserve the fences and
inspect the live UIDs before recovery. The installer will refuse to
replace or adopt any existing resource.

## Incident handling

Freeze new allocations and increases. Preserve the latest data, grant
journal and attachment. Never infer writer exit from a lost heartbeat.
The guard checks project inheritance, quota, directory identity and mount
state. During loss of enforcement the fail-safe pauses **all Pod cgroups
on this worker**, including processes holding open files. It never sends
FIFREEZE to the host root filesystem. K3s depends on the guard. The host
management path must remain usable. A watchdog failure also triggers the
local fence. There is no automatic thaw.

Keep the worker isolated during investigation. Reconcile open writers,
kernel quota, grant journal and current controller evidence independently.
Do not allow a second writer, remove an active quota, change media identity
or downgrade the updater while a new volume exists. If the node-wide Pod
pause cannot be accepted, keep production enrollment disabled.
