# Persistent volume limits and reservations

This page describes the tenant pilot (V1). See [node storage pools](node-pools.md)
for V2, including its separate devices, runtime rollout and write limits.
Both layouts can coexist. Keep both Helm overlays off, leave the runtime
policy disabled and grant no new enrollment for a read-only rollout.
Existing claims keep their layout. Installation does not migrate data or
change prices.

## Application contract

`storage_size` is the limit L. `storage_reservation` is a Kubernetes byte
quantity R. Prefer strings for interoperability. A missing R preserves an
existing contract. New unpinned independent application volumes use the
tenant's default only after explicit enrollment. An explicit zero requests
enforced elastic storage. An unavailable class or missing evidence blocks an
explicit request. Never reinterpret an old claim as verified protection.

| Request | Enforcement | Shared capacity |
| --- | --- | --- |
| R = 0 | ext4 project block and inode hard limits | Unused blocks can serve other projects in the same tenant pool. A write can hit ENOSPC below L. |
| R = L | A separate, fully allocated linear LV | The VG cannot lend its extents to other volumes. Filesystem metadata and reserved blocks reduce usable file bytes. |
| 0 < R < L | Unsupported by this pilot | No allocation or billing change. |
| Unenrolled or existing legacy volume | Existing class and PVC lifecycle | The API reports legacy status without estimating physical protection from a PVC request. |

Use a positive limit in multiples of 1 KiB. Null, negative, fractional-byte
and overflowing quantities are invalid. There is no live shrink. Examples
for an enrolled tenant with an eligible shared managed runtime follow.

```yaml
persistent_storage:
  mode: movable_rwo
  storage_size: "50Gi"
  storage_reservation: "0"
  mounts:
    - kind: directory
      path: /data
```

New deploys can use `--storage-reservation 0` or
`--service-storage-reservation worker=0` with storage size and mounts.
Use `fugue app storage capacity plan APP` to read
`GET /v1/apps/{id}/storage/capacity`. The response separates desired, pending,
verified, and available capacity. Missing measurements are unknown.
A project's `df` may describe the parent. Use project usage and the reported
shared available bytes. Thick volume usage may be absent while unmounted.
An app without persistent storage has no capacity resource.

### Reviewed replacement

Only already enrolled, single-writer, stopped movable RWO applications on
the same node are eligible. Stop the writer through the ordinary application
lifecycle and independently confirm backups and a maintenance window.
Do not use this path for cross-node migration, replicated storage, managed
databases, shared project RWX or automatic failover. Workload identities
cannot authorize a capacity action.

```sh
fugue app storage capacity plan APP --size 50Gi --reservation 50Gi
```

Inspect `plan.executable`, blockers, target, peak additional requirements,
retention and the risk of running out of shared space. Capture a new plan
after any change. Only after approving the specific plan, submit the same
quantities with its spec hash, binding revision and digest.

```sh
fugue app storage capacity apply APP --size 50Gi --reservation 50Gi \
  --expect "$SPEC_SHA256" --revision "$BINDING_REVISION" \
  --plan-digest "$PLAN_DIGEST" --idempotency-key "$REQUEST_ID" \
  --allow-downtime --allow-replacement --wait
```

Direct clients send POST to the same path with quoted `If-Match`, a stable
`Idempotency-Key` and the [typed request](../../openapi/openapi.yaml).
Repeat the same key and payload after a client timeout. A different request
needs a new review and key. The receipt identifies a journaled operation.
Verify its result and read the binding again before resuming the app.

The controller uses a read-only first consumer and checks the node UID,
PVC UID, PV UID, placement, actual backend identity and current evidence.
A copy needs both volumes at once. It reads a quiescent source, requires an
empty destination, synchronizes and compares SHA-256 digests of the two
archive streams. Check ownership, ACLs, xattrs and UID mapping compatibility
before approving a workload. Unsupported metadata or unmappable owners can
prevent a copy. The app stays stopped at cutover. An interrupted or
unverified destination must not be published. Never overwrite a partial
copy or roll back to the old generation after new writes.

## Operator runbook

### Separate the budgets

* Tenant committed capacity includes the elastic device E once and every
  unreleased full reservation once, alongside pre-existing legacy charges.
  It includes retained and preparing generations. A 60 GiB pool can host
  two 50 GiB limits if the logical cap permits it. Their total guarantee
  is zero. An additional 20 GiB reserved LV brings this commitment to
  80 GiB. Existing managed hourly rates and purchase contracts stay intact.
* Apply a logical cap and a volume-count cap within the tenant. Close new
  elastic admission when free blocks or free inodes reach the 10% watermark.
  Neither the logical limit nor free space in another tenant subsidizes a
  reserved volume.
* Use the enrolled VG's free extents after the platform safety margin
  (larger of 5 GiB and 10%) and unreflected physical holds. Round up to
  extent boundaries. Recheck before provisioning. Once the LV is verified,
  its use is in the observed VG free value and its hold stops reducing free
  space. Other linear LVs on the VG remain accounted for physically.
  Namespace ResourceQuota can independently refuse a PVC at its requested L.

### Prepare a separate test node

1. Use one dedicated tenant, node, updater and accounting domain. Verify the
   physical backing including any host or provider layer. Do not attest
   overcommitted disks, loops, thin pools or snapshots. Record node, VG, PV,
   elastic LV and filesystem UUIDs. Use a dedicated linear ext4 LV with
   `project` and `quota` features, mounted read-write with `prjquota` at
   `/var/lib/fugue/pools/elastic`, with `volumes` on that same mount.
   Require the mount before kubelet and provisioning. Fence the node on
   mount loss. Never use the underlying root filesystem as a fallback.
2. Check [Pod user namespace support](https://kubernetes.io/docs/concepts/workloads/pods/user-namespaces/)
   including idmapped mounts, rootfs, runtime and CSI support. Elastic
   consumers use `hostUsers: false` and verify the UID map at startup.
   A container with host UID 0 can change a project identity even when
   ordinary writes obey quotas. Do not grant tenants privileged containers,
   direct access to the parent or arbitrary PVC/Pod creation.
3. Review the [optional Helm overlay](../../deploy/helm/fugue/examples/storage-capacity-pilot.yaml)
   against the pinned OpenEBS chart. Use the enrolled VG name. Both new
   classes use WaitForFirstConsumer and Retain. Keep them non-default.
   Validate the actual driver in staging. Compare the old StorageClasses
   with rendered output before enabling the overlay.

### Verify inventory and opt in deliberately

Use a root-owned local JSON file on the eligible node. This example uses
placeholders. Replace them with measured identities, and set
`physical_backing_attested` to true only after the independent backing check.

```json
{
  "node_uid": "<node-uid>",
  "vg_name": "fugue-vg",
  "vg_uuid": "<vg-uuid>",
  "approved_pv_uuids": ["<lvm-pv-uuid>"],
  "physical_backing_attested": false,
  "elastic_lv_uuid": "<lv-uuid>",
  "filesystem_uuid": "<ext4-uuid>",
  "elastic_bytes": 64424509440,
  "inode_limit": 100000
}
```

Run `python3 scripts/storage_capacity_observer.py --policy /etc/fugue/pool.json`
locally as a host administrator. The default mode only reads. It needs Linux,
Python 3, LVM2, util-linux, quota tools and e2fsprogs. Check the complete
report including device size, free blocks, inodes, linear LV allocation and
project uniqueness. Verify that provisioning uses `pvc-<PVC UID>` identities.
Do not reuse the local file as a public API payload.

For an approved staging enrollment an administrator uses
`PUT /v1/admin/storage/capacity-pools/{tenant_id}`. The initial revision is
zero. Enrollment immediately spends E even with all rollout flags off.
Use the tenant's active node updater on the same runtime and node.

```json
{
  "tenant_id": "<tenant>", "runtime_id": "<runtime>", "updater_id": "<updater>",
  "node_name": "<node>", "node_uid": "<node-uid>",
  "filesystem_uuid": "<ext4-uuid>", "vg_uuid": "<vg-uuid>",
  "elastic_bytes": 64424509440, "logical_bytes": 193273528320,
  "max_volumes": 32, "inode_limit": 100000,
  "revision": 0, "enabled": false, "default_elastic": false, "allow_replacement": false
}
```

* Integrate the observer into the enrolled node's trusted update process.
  Provision `FUGUE_API_BASE` (HTTPS) and `FUGUE_NODE_UPDATER_TOKEN` to that
  process only. `--submit` sends a sample to
  `POST /v1/node-updater/storage-capacity`. `--apply-inodes` additionally
  sets an absent hard inode limit on a new project with a single inode and
  verifies that block limits did not change. The observer is a separate
  opt-in host tool. Deployment alone starts no node agent or timer.
* Send complete inventories well inside the 30-second freshness window
  (for example every 10 seconds). Synchronize clocks. Use the administrator
  GET on the same pool path to compare timestamps, policy and inventory.
  A missing mount, stale sample, wrong identity, duplicate project, missing
  quota or unexpected backing is a stop condition. Investigate on the
  node before retrying. Never synthesize measurements.
* PUT the full returned policy with its current revision to change flags.
  Set `enabled` first for explicit requests. Verify writes, independent
  hard limits, parent ENOSPC, unmounted usage, restart and UID checks.
  Enable `allow_replacement` only after a stopped copy and recovery drill.
  `default_elastic` admits new eligible unpinned volumes. A closed pilot
  preserves existing access and settlement. Updating enrollment identity
  or reallocating an enrolled pool is outside this API.

### Retention and rollback

Disable the three flags before rolling back admission. Keep the schema,
observer, controller and readers that understand enrolled claims. Reconcile
pending holds and compare generation, claim names, UIDs and backend identity.
Block a replacement writer if the former writer cannot be fenced. Preserve
both generations for investigation after an interrupted copy. Keep the
verified target authoritative after any new writes.

Deletion, cancellation and cutover retain old or uncertain allocations.
The API never deletes their data. After the approved retention period,
verify backups, fence all writers and provisioning attempts and have the
operator retire the exact PVC, PV, device or project and any residual quotas.
Wait for a fresh complete inventory proving absence. Send
`POST /v1/admin/storage/capacity-pools/{tenant_id}/release` with the retained
`volume_id`, `generation`, `claim_name`, all recorded `pvc_uid`, `pv_uid`,
`backend_id` and `project_id` values, `cleanup_verified: true` and a durable
`evidence_reference`. Check the pool again. A matching replay cannot return
capacity twice. Record actual parent free space separately from logical
limits, including retained copies and any other consumers.
