# Adopting a local workspace or PostgreSQL volume

Use the [node pool guide](node-pools.md) and the [API contract](../../openapi/openapi.yaml)
for execution. All endpoints below require platform administration. Mutations
also require explicit `storage.configure` and exclude workload actors. Keep
evidence references opaque. Never include credentials in requests or logs.

## Determine the first safe step

```sh
fugue admin storage readiness "$RUNTIME" --node "$NODE" --json
fugue admin storage adoption-preview "$APP" --json
```

These commands only read state. An absent measurement is unknown. Record the
observation times, immutable node and volume UIDs and original application
intent. A blocked preview is useful while the service is online. Always renew
the quote after stopping the service.

* `GET /v1/admin/storage/elastic-readiness` takes `runtime_id` and `node_name`.
  The legacy VG has its own operations floor. Its returned extents stay inside
  the VG. Host filesystem free space and an existing quota filesystem each
  need their own measurements.
* For Longhorn, inspect CSI registration, the mount node, engine, replica
  count, snapshots and each replica disk. The physical calculation leaves
  available bytes strictly above the configured minimum. The logical
  calculation subtracts scheduled bytes from the overprovisioned capacity
  after reserved space. Neither figure accounts for a specific candidate's
  replica placement, concurrent writes or recovery overhead. A blank CSI
  filesystem could require formatting. This flow never provisions one or
  converts a Longhorn class into a directory pool.
* A target must already have a verified layout 2 quota filesystem, an
  approved class and a fresh, complete inventory. Only the same runtime
  and node UID are supported here. No migration allocates a physical disk,
  partitions a device, formats it, or uses spare legacy VG extents.
* For a host contributed to the internal cluster, record explicit owner
  authorization for the exact device via
  `PUT /v1/admin/storage/delegations/{updater_id}`. The initial expected
  revision is zero. Use the returned revision and identical attachment
  identity when revoking. The owner runtime, machine, key, updater,
  cluster node, target shared runtime and device must agree. This does
  not enroll a private VPS. Never use the owner's email as authority.

## Verify the default independently

Leave the runtime disabled through release. Qualify the device and driver
in isolation. Verify recovery from an independent backup, application UID
access, restart, inode and byte enforcement, pressure handling, cost and
writer isolation before production enrollment. Review `observe` results,
then use a scoped `explicit` trial. Select a reviewed cohort in `default`
only after a real binding, grant readback, restart and bill check. Freeze
new admissions if any condition fails. Keep current writers and bindings.

An omitted class, including a server-supplied movable RWO fallback, can
select an elastic volume at zero reservation. Explicit legacy classes,
existing claims, shared paths, managed databases and redundant writers stay
outside this selection. A queued build checks eligibility without acquiring
capacity. Deployment rechecks the budget and pool under lock. Loss of the
selected capability must block deployment. Never silently switch contracts.

## Review and copy one stopped service

1. Establish an authorized maintenance window, independent recovery point
   and tested restore. Confirm the absence of embedded databases and other
   dependencies. Record the original replica intent. Approve the total cost
   of simultaneous copies, helper resources, traffic and backups. Pause
   external writers, clients, scheduled jobs and restart automation. Stop the
   app through its normal lifecycle and observe zero desired and live replicas.
2. Resolve the bound local ext4 CSI source by application identity. A movable
   claim requires `Retain`. For a dedicated workspace or standalone primary
   with a matching controller identity, approval also permits the exact
   `Delete` to `Retain` transition before copying. Verify its owner, claim, PV, driver, node
   UID, single-writer fence, lack of aliases and absence of Pod and attachment
   references. Unreachable machines cannot provide this proof.
3. Obtain `GET /v1/admin/storage/apps/{id}/adoption` with `target_pool_id`.
   Supply `copy_peak_bytes` only after accounting for blocks, metadata,
   sparse extents and temporary writes. Omission quotes the original limit.
   Require an executable plan and preserve its ETag, digest, source identities
   and peak. A quote grants no write permission.
4. POST to that same path with the quoted `If-Match`, a stable
   `Idempotency-Key`, exact plan digest, pool, peak, maintenance expiry,
   downtime and source retention confirmations. Supply references to reviewed
   recovery, zero cost and writer isolation evidence. These are operator
   attestations. The API cannot independently validate an external restore
   or outside charges. Never submit the request with missing evidence.
5. Follow the existing storage capacity operation. The controller mounts
   the original claim read-only and the empty destination read-write,
   copies the full filesystem tree, syncs it, and compares two fresh archive
   digests. It records the attempt UID, target UIDs, digest and finish time
   before deleting the helper by UID. A restart resumes from the same attempt
   or receipt. A later complete quota observation and renewed fence are
   required for the atomic binding switch.
6. Leave stopped services stopped. For previously running services, restore
   the approved replica intent separately. Verify the live mount, ownership,
   application data, restart, accounting and the new backup target. Cover a
   business cycle and a peak before reviewing release. Keep the old claim
   fenced and retained. No automatic release or timer runs.

## Move a standalone PostgreSQL primary

The consumer must have a single binding and no local workspace of its own.
This flow supports one primary with checksums, one data volume and no
separate WAL or tablespace volumes. Use the exact tenant, project and
service IDs for lifecycle commands. Check active connections and stop all
clients before suspending the database.

Run `fugue admin storage adoption-preview "$APP" --postgres-service-id "$DB" --json`
while the database is running. Record `source.system_identifier` as a string
and compare it with `pg_control_system()`. This first preview is blocked
while the primary is running. CloudNativePG can clear its status identifier
when the last instance shuts down. After suspension and Pod exit, obtain
a new plan with the recorded value and review the result before applying.

```sh
fugue admin storage adoption-preview "$APP" --postgres-service-id "$DB" \
  --postgres-system-id "$SYSTEM_ID" --target-pool-id "$POOL" \
  --copy-peak-bytes "$PEAK" --json
fugue admin storage adoption-apply "$APP" --postgres-service-id "$DB" \
  --postgres-system-id "$SYSTEM_ID" --target-pool-id "$POOL" \
  --copy-peak-bytes "$PEAK" --expect "$SPEC_HASH" --plan-digest "$PLAN" \
  --idempotency-key "$KEY" --maintenance-ends-at "$END" \
  --allow-downtime --retain-source --resume-database \
  --recovery-evidence "$RECOVERY" --isolation-evidence "$ISOLATION" \
  --zero-cost-evidence "$COST" --wait
```

The controller checks the shutdown state, system identifier and page
checksums on the verified offline copy. It fences the old cluster and
checks the new primary's identity and writable mount before switching the
original Service. Verify the endpoint, SQL results and remaining write
capacity before starting the consumer. The database keeps its original
capacity entitlement and receives priority for additional physical grants.

If interrupted, inspect the original operation and both clusters. Reuse
the same request and key to retrieve the operation. Once a new primary
can accept writes, keep the original frozen even if the operation has
not committed. Verify which endpoint is serving, isolate all writers and
retain both copies before recovery. Never run a second copy over a live
target. A retained source only contains data up to the handoff.

## Shared root directory

Only one copy can run in a physical domain at a time. On a shared root
the host budget covers outstanding legacy image growth, so another copy
can start after the previous cutover with the old volume still retained.
After workload acceptance, drain new allocations before submitting
`reconcile-root-storage` with action `archive` and the complete set of
retained handles. Preview the task first. It rejects open or additional
volumes, detaches the exact image, prevents automatic attachment and
verifies immutability. Check a fresh inventory before changing the budget.
The image continues to occupy its allocated blocks. Archiving removes its
future growth from the budget and never deletes data.

For an increase, preview `expand` against the current budget and volume
count limit. Drain admissions, approve the exact revised delegation, apply
the reviewed task while the pool is verifying and check fresh quota,
filesystem and inode observations before reopening. Once the delegation
changes, the previous inventory may be rejected until the node switches.
The updater pauses the timer and takes the inventory writer lock for
the journal and policy transition. A failed, exited inventory unit does
not hold that lock. A live writer prevents the transition. Verify the
guard, the new budget and a subsequent successful inventory before
reopening. Both tasks require
the current node UID, boot ID, pool and epoch. Keep adoption disabled
outside the approved window.

## Measure a separately authorized reclamation

For a separate volume group, keep one adoption outstanding per physical domain through settlement.
The legacy rounded authorization stays held alongside the new grant. This
hold alone creates no extra delivered capacity. The temporary copy peak
protects physical headroom until cutover.

Use `POST /v1/admin/storage/adoptions/{operation_id}/settlement` with the
reviewed plan digest, original PVC and PV UIDs, evidence reference and exact
driver extent size in bytes. No step in this endpoint deletes storage.

1. After business validation and recovery review, record `stage=baseline`
   with a current, complete inventory that contains the original LV.
2. Obtain separate approval for the precise source. Check snapshot and
   restore dependencies, references, writers and the recovery window. Use
   the original driver's approved retirement process. Do not estimate
   returned bytes by subtracting file usage from the PVC request.
3. Submit `stage=observe` twice with distinct later inventory timestamps
   from the same updater, VG and unchanged device size. Both must show
   absence of the source. Correct each delta for unrelated allocations and
   releases since baseline. Require an exact match to the driver receipt.
   Set `confirm_release=true` only on the second sample. Only then release
   the legacy budget hold. Review host, VG and target space independently
   before starting another volume.
