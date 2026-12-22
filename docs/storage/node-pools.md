# Managed node storage pools

For a single quota shared across applications, see [workspace application storage](account-capacity.md). The per-volume grants below apply to layout 2.

A shared managed runtime can select new independent volumes by policy. A
dedicated worker contributes one registered VG and one shared ext4 LV.
The [single-node directory pilot](root-directory-pilot.md) has its own
enrollment and host protection steps for an existing ext4 root filesystem.
Use one profile per worker.
An owner may explicitly delegate one eligible device on an internal shared
worker. See [delegation, readiness and legacy adoption](legacy-adoption.md). Each elastic
volume has its own PVC, project ID and grant. A fully reserved volume uses a
separate linear LV in the same VG. Both classes use WaitForFirstConsumer
and Retain. The [tenant pilot](capacity.md) keeps its own classes and equipment.

**Release baseline.** Deploy schema, controller and API via the component
intents in main. Compare actual source and image revisions, readiness and
served OpenAPI before updating clients. Keep `nodeStorage.enabled` false
and `stage=disabled` for a read-only release. A missing runtime policy
reads as disabled at revision zero. GET requests never create a pool.

```sh
fugue admin storage readiness runtime_managed_shared --json
fugue admin storage readiness runtime_managed_shared --node "$NODE" --json
fugue admin storage readiness runtime_managed_shared --node "$NODE" --require-elastic-default --json
fugue api request GET /v1/admin/storage/node-pools --json
fugue api request GET /v1/admin/storage/policies/runtime_managed_shared --json
fugue api request GET "/v1/admin/storage/tenants/$TENANT/capacity" --json
fugue app storage capacity plan "$APP" --json
```

Use platform administration for runtime, pool and tenant reads. The pool list accepts
`runtime_id`, `node_uid`, `state`, `cursor` and `limit` (1–100). All V2 admin
mutations additionally require explicit `storage.configure`. The [OpenAPI
contract](../../openapi/openapi.yaml) defines request fields and responses.

**Read a volume.** Omit the reservation to keep the current contract on
update or use the selected default on creation. A fixed legacy class stays
fixed. Explicit zero requests elastic capacity. Explicit full reservation
requires `runtime.reserve` for a new guarantee or increase. Partial
reservations are unsupported. Child workloads cannot buy guarantees. The
V2 limit must be a positive multiple of 4 KiB. Only single-writer independent
`dedicated_pvc` and `movable_rwo` application volumes qualify. Exclude shared
RWX, managed databases, replication, existing workspaces and external claims.

For an import that will start a service, Fugue checks the logical limit,
available write budget and eligible pools before queuing a build. A new
app keeps its claim identity without a grant during the build. An existing
app adding its first volume keeps the intent on the import operation.
Assignment rechecks capacity under lock. If the pool stops admitting new
volumes, restore eligibility before retrying. A stopped app can keep a
zero-replica intent without an initial write grant.

`GET /v1/apps/{id}/storage/capacity?view=allocation` distinguishes the requested
limit L, guaranteed backing R, observed use U, confirmed write limit G and
pending limit. Headroom is max(0, G − U) when fresh. The shared filesystem
can run out of blocks or inodes first. A burst can hit EDQUOT before a new
grant arrives. Raw device free space stays private. An unrestricted tenant
reader with explicit `storage.read` or a platform administrator can also see
the budget. Older clients omit `view`. Unknown usage stays unknown.

**Account for both layouts.** Under the tenant billing lock, debit the V1
pool once, legacy consumption, recovery reserves, outstanding thick reservations
and the larger of each confirmed and requested elastic grant. Include retained
and in-flight generations. Round once at the GiB compatibility boundary. A
storage intent with no grant consumes no grant budget. Pending grants protect
admission. The existing hourly rate starts only on delivery or another already
billable resource. Track VG extents separately under the physical domain lock.
A grant does not preallocate filesystem blocks.

**Prepare an isolated dedicated worker.** Validate the full driver, kernel, application
UID and quota matrix before enabling any production policy.

1. Use a drained platform K3s worker with verified machine and updater
   attachment and a dedicated attested disk or partition. Verify physical
   backing, unique PV, VG, LV and filesystem UUIDs, no clones or other owners,
   linear extents and no thin, snapshot or foreign LVs. Use VG `fugue_shared_v2`
   and leave room outside its elastic LV for future thick volumes. Keep V1
   devices separate. The updater never formats or selects a disk.
2. Verify 4 KiB ext4 project quotas and inheritance with the actual application
   identity, mount `rw,prjquota` at `/var/lib/fugue/pools/shared-v2` and create
   the empty, root-owned `volumes` directory there. Verify mount ordering,
   user namespaces, idmapped mounts, quota enforcement, boot failure and
   recovery, and the host tools (Python 3, util-linux, LVM2, quota, systemd).
3. Obtain updater v69 through the existing managed delivery path. Record the
   approved root-owned configuration in `/etc/fugue/node-storage-v2.json`,
   mode 0600. Fill `runtime_id`, `cluster_id`, `node_name`, `node_uid`,
   `node_epoch` (new 16–96 character registration identifier), `approved_pv_uuids`,
   `vg_name`, `vg_uuid`, `elastic_lv_uuid`, `elastic_bytes`, `filesystem_uuid`,
   `inode_limit` and `driver_version` (`openebs-4.5.0`). Record `dedicated_v2`,
   `physical_backing_attested`, `boot_guard_verified` and `user_namespaces_verified`
   as true only after measuring each property. Never copy the node journal
   to a freshly imaged worker.
4. With `k3s-agent.service` stopped, run `fugue-node-updater storage-register`.
   This installs the guard and timer. Verify `storage-guard` locally and the
   worker's dependency on `fugue-node-storage-guard.service` before resuming.
   Check both the guard and `fugue-node-storage.timer`, the updater heartbeat
   with `storage_grant_v2` and advancing inventory sequence. The only V2
   quota writer is the updater. Keep legacy quota writers off this mount.
5. Validate the [opt-in chart](../../deploy/helm/fugue/examples/node-storage.yaml)
   against the approved cluster and controller service account. Confirm both
   admission policies enforce the claims and consumers. Only the platform
   read-only preparation pod may trigger first binding. Verify selected node,
   PVC and PV UIDs, backend identity and kernel readback before allowing a writer.

**Approve and roll out.** Follow the measured device through
`GET /v1/admin/storage/node-pools/{id}`. Use PUT on that path with
`expected_revision`, `device_digest`, `state`, `limits` and an
`evidence_reference`. Set `elastic_device_bytes` to the measured LV size,
`inode_limit` to the node configuration and conservative `logical_bytes`
and `max_volumes`. The 10,000 volume protocol ceiling is not a sizing target.
Move from `discovered` to `verifying`, wait for a complete scan after the
transition covering the current allocation revision, then request `ready`
with the latest revision. Retain the same approved limits. Entering
`verifying` advances the allocation revision. A scan already in flight,
even from a device with an advanced clock, cannot satisfy this review.
Only failed commands recorded before that review are eligible for retry.

For policy changes, GET the current runtime policy. PUT `policy` with its
current revision and `preview=true`. Review the eligible cohort, affected
tenants, ready devices and resource contract. Submit the identical policy
with `preview=false` and the returned `review_digest`. Refresh the preview
if any input changed. Use `shared_ceiling` only where the contract permits
sharing. For a pilot, pass `included_tenants` with the approved workspace
IDs and set `rollout_percent` to zero. An empty array selects nobody and
exclusions always win. Omit the field for percentage-based rollout including
future tenants. The list grants no capacity and creates no order.

`registered_pools` counts all registered devices in the runtime.
`ready_pools` counts live platform attachments meeting the reviewed layout,
freshness, minimum allocation, inode, pressure and slot checks. The quote
still checks the actual amount. The read-only CLI omits workspace lists.
An unavailable pool blocks expanding eligibility, replacing a pilot with
new members or resuming admission. Freezing and narrowing remain possible.
Check `evaluated_at`, `placement_scope` and `admission_blockers` after
publication. `volume_node` pins a volume, `account_node` pins the workspace
and `legacy` makes no claim about a new layout.
A successful `--require-placement account_node` or `--require-placement
volume_node` checks runtime admission only. It never orders storage or
establishes cross-node support.

For rollout verification use `--node "$NODE" --require-elastic-default` on
each intended placement. It requires an active `shared_ceiling` default
at 100% with no pilot or exclusions, new allocations open, a verified
quota class and a ready pool for the observed node UID. A missing or
blocked device, a preview, `observe` and `explicit` fail the check.
The JSON still contains the node evidence when the check fails.
This verifies selection and local prerequisites. Separately verify the
actual requested limit, `runtime_default` binding, zero reservation, PVC
identity, write grant, restart, billing and restore before expansion.

| Stage | Gate before proceeding |
| --- | --- |
| `disabled` | Compare existing claims and billing against the previous release. |
| `observe` | Inspect `node storage shadow decision` results. Check real workload differences and isolated fault tests. |
| `explicit` | Admit only explicit V2 requests. Verify writer identity, end-to-end grant latency, restart, release and recovery. |
| `default` | Expand the stable percentage only after representative creation, peak write load, restart, retention and billing cycles. |

**Operate and recover.** Watch free blocks and inodes, pressure, unreflected
holds, pending grants, unknown volumes, observed time and published sequence.
Inventory publishes atomically. A missing part, unknown volume, or stale
sample cannot justify releasing capacity. A complete observation is fresh for
30 seconds. At or below 10% free blocks or inodes the pool blocks new elastic
pressure. Recovery requires two scans with at least 15% free on both measures.
A threshold below 20% warns. Compare the trigger, window and measured write
burst over the full reporting and grant interval. Stop expansion on premature
quota failures, unexplained usage, writer conflicts or identity drift.

- To end automatic selection, return to `explicit`. To suspend new allocations
  and replacements, set `freeze_new_allocations`. Preserve installed grants,
  recovery, evidence and the executor for existing generations.
- Drain a worker with `draining`. Use `quarantined` for conflicts, keep
  maximum exposure and recheck media, mount, writer and journal identities.
  A failed command needs explicit re-verification and fresh covering evidence
  before returning to `ready`. Preserve the original command and revision.
  A host fence needs independent operator verification before recovery.
- Stop writers before a reviewed movable-volume replacement. Check the peak
  budget including the retained source. Verify the copied contents, then the
  new binding and a subsequent write. After any new write, preserve the new
  generation. Never switch back to a stale source automatically.
- After independently verified cleanup use
  `POST /v1/admin/storage/volumes/{volume_id}/generations/{generation}/release`.
  Include tenant, domain, epoch, cleanup time and the exact confirmation
  identities. A later inventory must prove removal and cleared quotas for
  assigned projects. Retain evidence and reuse the same body on retry.
- Retire only an empty domain with no holds and fresh evidence. Retired
  identifiers remain reserved. Before handing off the worker stop K3s,
  the storage timer and service, then the guard that holds the ownership
  lock. Preserve the journal. Roll back only to versions that honor all
  V2 bindings and retained generations. Otherwise freeze new allocations
  and fix forward.
