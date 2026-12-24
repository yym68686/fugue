# Elastic application volumes on an existing worker

Use this profile for an explicitly approved ext4 root directory. The
[dedicated VG procedure](node-pools.md) remains available on separate
workers. Each worker has one enrolled device. The API and updater require
explicit enrollment before using host storage. Existing claims retain
their storage classes and identities.

## Boundaries

* Scope each approval to one managed shared runtime and one Kubernetes
  node UID. The original profile serves one volume in one workspace.
  A [shared profile](#share-the-directory-budget) can serve several
  independent volumes across workspaces. Each has its own project quota,
  PVC, directory and single writer. An internal worker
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

## Retiring a deleted application's root project

Deleting an application preserves its elastic PVC and its storage charge.
Review the retained generation and data retention requirement first.
Use this procedure only for a shared root application whose claim is
still bound. Keep the independently approved plan and receipts.

1. Read the exact tenant capacity and locate the retained application
   binding. Confirm both claim and volume UIDs, the grant revision and
   absence of writers. Active grants, account volumes and database
   ownership are outside this procedure.
2. Run the read-only command below with an explicit tenant ID, PVC and
   the original Kubernetes and worker contexts.

```sh
fugue admin storage volume-retirement plan "$CLAIM" --namespace "$NS" \
  --ssh "$CONTROL" --node-ssh "$WORKER" --capacity-tenant-id "$TENANT_ID" \
  --storage-root /var/lib/fugue/pools/shared-v2/volumes --json > review.json
```

3. Require `can_execute=true` and no blockers. Review the plan's project,
   generation, path and allocated bytes against the approved deletion.
   Only with explicit authorization to destroy the data, run
   `volume-retirement execute` with the same SSH contexts, the saved
   `--plan-file`, exact `--plan-sha256`, `--ack-delete-data` and `--reason`.
   The CLI keeps its receipts outside the guarded volume directory. It
   leaves the project journal intact for future clearance inventories.
   On interruption inspect `volume-retirement status --pv-uid "$PV_UID"`
   using the same namespace and cluster. Resume only the original plan.
4. Require a completed receipt with `verified_pv_absent`, `verified_absent`
   and `quota_cleared`. Wait for a newer complete inventory from the same
   pool. Use the original plan and digest to settle that one generation.

```sh
fugue admin storage volume-retirement settle --namespace "$NS" \
  --ssh "$CONTROL" --plan-file review.json --plan-sha256 "$DIGEST" \
  --ack-release --json
```

5. Check `released`, tenant capacity, remaining grants and default
   readiness. Removing a protected pilot clears its disk usage and
   tenant grant. The enrolled `protected_bytes` remains excluded from
   shared authorization for the life of that enrollment. This operation
   leaves node configuration and all other workloads unchanged.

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
| `budget_bytes` | Aggregate write ceiling including any protected project, aligned to 4096 bytes |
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

## Review and launch a single-volume pilot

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

## Share the directory budget

The optional `root_directory.sharing` object requires updater v73 or later
with `root_shared_v2`. Keep `root_project_v1` as a required capability.
The runtime controls workspace eligibility. The pool controls the
number of volumes and logical limits. The grant ledger and the host
independently bound writes. This arrangement shares space on one host.
It supplies no replication, remote recovery or automatic failover.

| Field | Meaning |
| --- | --- |
| `max_volumes` | Total projects, including the incumbent and retained volumes, from 2 through 64. The host must cover the per-project inode limit for every slot. |
| `volume_limit_bytes` | Maximum logical size per service. The default omitted size is 10 GiB. |
| `protected_project_id` | Existing project whose growth must stay available. On a new empty device set this and `protected_bytes` to zero. |
| `protected_bytes` | The incumbent's full logical limit. It stays protected throughout this enrollment, including stops. No blocks are prewritten. |

The pool counts the larger of the confirmed and pending hard limits for
each unprotected binding until release. Available shared authorization
equals `budget_bytes - protected_bytes - shared_granted_bytes`.
Concurrent assignments and grant increases recheck the pool under the
same database row lock. The node checks its own grant journals and
kernel quota before applying an increase. Readiness checks a full
default order, including the initial directory block. A successful
quote holds no space. The next placement can lose a race for the last
grant. Other constraints include workspace capacity, physical headroom,
slot count and the logical ceiling.

For example, a 2 GiB budget with 1 GiB protected leaves 1 GiB for new
grants. A 256 MiB window and a 4 KiB directory block allow three new
ordinary 10 GiB limits if no writer grows first and four slots are
approved. Each starts with 268,439,552 bytes of authorization. A writer
can hit the kernel hard limit before the next increase. At exhaustion
writes fail with `EDQUOT`. Deleting files frees blocks within that grant.
Stopping a service retains its quota. A service's advertised logical
limit does not guarantee that much writable space.

### Extend an occupied pilot

1. Verify the owner, active cluster attachment, updater, filesystem, node
   UID, existing volume and spare capacity. Upgrade only the authorized
   worker using the released updater. Verify both capabilities and keep
   the enrollment and old grant intact. Plan for the K3s dependency on
   the guard during the switch.
2. Enter `draining` on the pool. Wait for a fresh, complete inventory and
   an acknowledged grant, matching PVC, PV, backend and allocation.
   Pause the inventory timer and let its current cycle finish. Check that
   the original writer remains within the protected share.
3. Submit the revised delegation with its expected revision and new
   owner evidence. Keep the old device fields, add the sorted sharing
   capability and the sharing object, and increase only the budget.
   This one-way extension moves the pool to `verifying`, increments the
   allocation revision and invalidates prior evidence. It retains the
   domain, epoch, sequence and project allocator.
4. Atomically install the approved root settings in the existing
   root-owned 0600 configuration. Run `fugue-node-updater storage-share`
   once. It validates the existing complete journal, project, disk and
   host reserve before replacing the enrollment identity. Verify with
   `fugue-node-updater storage-guard`. Never register again or clear
   journals. On interruption inspect the stored identity first. Resume
   from the matching completed step with admission still closed.
5. Restart `fugue-node-storage-guard.service` and its bound
   `k3s-agent.service` together. Check both services, the Pod cgroup,
   existing writers and node readiness. Inventory and grants require a
   running guard whose PID and device digest match the new enrollment.
   Resume the storage timer. The first scan learns the new allocation
   revision. Require a subsequent complete matching scan and fresh
   headroom before confirming `ready` with the updated device digest.
6. Preview a policy for the same node UID using both required capabilities,
   `shared_ceiling`, no full reservations and no replacements. To open
   all workspaces explicitly omit `included_tenants`, clear exclusions,
   and set `rollout_percent=100` and `stage=default`. Verify the affected
   cohort and ready count, then confirm with the preview digest.
7. Check `fugue admin storage readiness "$RUNTIME" --node "$NODE" --require-elastic-default --json`.
   Test a single-writer internal service by providing a mount only. Omit
   size, class, reservation and storage mode. Verify its default, writer,
   quota and persistence together with the original sample and identities.
   If admission must stop, set `freeze_new_allocations` or drain the pool.
   Existing writers and their grants remain in place. Quarantine if
   enforcement is uncertain and follow the incident procedure.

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
