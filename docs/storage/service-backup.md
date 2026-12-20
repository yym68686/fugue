# Service backups and isolated recovery

A workspace pays for application storage, independent commitments and remote backup storage under their existing contracts. The [account capacity](account-capacity.md) view reports the scope and independently committed bytes when available. Keep unknown usage unknown. The backup change does not move volumes, change replicas, enable sharing across nodes or modify prices.

## What a recovery point proves

Read `GET /v1/apps/{id}/backups/status` or `fugue app backup status "$APP" --json`. Each posture row identifies a file or database target. Multiple enabled database policies retain separate rows and separate last results. Target totals are reported once. The ten most recent artifacts are a display sample. Follow the paginated artifacts endpoint for history. Only workspace readers can inspect the repository or workspace-wide backup usage.

| Field | Interpretation |
| --- | --- |
| `status` and `effective_engine` | Policy state and selected operation. A successful logical export can use database CPU. It does not establish a verified volume snapshot. |
| `protection_state` | `disabled`, `waiting`, `blocked`, `unknown`, `stale` or `protected`. The last state requires a matching verified point within the schedule window. Always check `latest_error_code`. |
| `recovery_point_at` and `remote_verified_at` | UTC data time and a separate remote metadata verification time. Legacy records may have only a job completion time. |
| `recovery_logical_bytes` and `recovery_uploaded_bytes` | Decimal strings. A zero increment is zero. An absent upload measurement is unknown. Shared-block charges require repository inventory. Do not sum increments as physical usage. |
| `restore_drill_status` and `drill_artifact_id` | Compare with `recovery_artifact_id` before crediting a drill to a particular point. `remote_block_map_verified` attests to the bytes of a separate copy. It provides no application startup, point-in-time database or service handover guarantee. |

The caller needs `app.read` or `backup.read` for service status, `backup.write` to configure or run backups and `backup.restore` for a recovery drill. Project access is scoped to the authorized project. Recovery does not imply access to the source credentials. Treat private manifests, backend addresses and control-plane receipts as operator data.

## Source selection and compatibility

- A historic persistent-storage policy labeled `logical-pgdump` continues as a legacy file archive. Legacy direct reads have unknown consistency. The worker must have an authorized mount under `FUGUE_BACKUP_PERSISTENT_STORAGE_ROOT` with a whole `{app_id}` path segment or a single-app root explicitly bound by `FUGUE_BACKUP_PERSISTENT_STORAGE_APP_ID`. Verify the mount before upgrade. Account directories, shared quota roots and unproven offline copies are ineligible. An explicit `offline_files` request stays blocked until write fencing and a stable private view exist.
- A service snapshot requires an exclusive Fugue-managed Longhorn RWO claim, a matching bidirectional PV binding, driver volume identity and a platform-managed R2 target. The policy binds the owner and physical generation. Scheduling and dispatch retain the engine and revision. A changed claim, revoked policy, unverified source or unavailable repository blocks the attempt. No automatic fallback or paid wake-up is allowed.
- A managed PostgreSQL snapshot checks one CNPG primary, its owning cluster, claims and actual CSI mapping. Separate WAL, tablespace claims, ambiguous topology or a primary change block certification. Preserve existing logical export and control-plane database policies. Storage snapshots involve work on storage components. The snapshot path does not export data inside the application container.
- New count and day limits are mutually exclusive. With `days`, the two count fields remain zero. With `count`, the day field is cleared. Both keep the latest successful point by default. An omitted mode preserves the legacy combination. Expiring an artifact and reclaiming shared blocks are distinct operations. Keep protected points and active restore dependencies pinned.

## Operator prerequisites

Both service-volume snapshots and isolated execution default off. Keep them off in production until a separate test environment passes the volume, data, isolation, resource and cleanup checks. Use the existing declarative release workflow for the schema, restricted backup functions, worker, controller and API. The worker upgrade accepts a known predecessor or the same installed generation, checks the existing login binding and both writer owners, and changes the function sets in one transaction. A predecessor mismatch needs a new observation before any roll forward. Never recreate the login or reset a marker to force a match.

1. In the lab only, set `FUGUE_BACKUP_LONGHORN_ENABLED=true` and `FUGUE_BACKUP_SERVICE_SNAPSHOTS=true` on the API and the selected executor. Match `FUGUE_BACKUP_LONGHORN_NAMESPACE` and `FUGUE_BACKUP_LONGHORN_TARGET_NAME` to an approved, dedicated test repository. Keep the worker's restricted identity and existing lease. The API needs read access to the source evidence. The backup writer needs the existing snapshot and backup permissions. Give no backup worker permissions to switch workloads.
2. Provide a separate drill cluster with its own storage budget, encryption and repository access. Configure the same Longhorn target name in `longhorn-system`. Qualify the repository permissions below with the exact engine before admitting work. Pre-create a dedicated namespace labeled `fugue.pro/isolated-restore=true`. Its only NetworkPolicy must deny ingress and egress for all Pods. Verify CNI enforcement separately. Disable injection and deny all other writers in that namespace.
3. Set controller-only `FUGUE_BACKUP_DRILL_API` to the isolated HTTPS API, `FUGUE_BACKUP_DRILL_CA_FILE` and `FUGUE_BACKUP_DRILL_TOKEN_FILE` to its mounted credentials, `FUGUE_BACKUP_DRILL_NAMESPACE` and `FUGUE_BACKUP_DRILL_NAMESPACE_UID` to the verified namespace, and `FUGUE_BACKUP_DRILL_IMAGE` to a matching digest-pinned controller image. Restrict the independent identity to reading the namespace and policies and reading, creating and retiring its drill volumes, PVs, PVCs and Jobs. Never point this client at a production API. Confirm support for CSI raw block read-only access before admission.
4. Enable `FUGUE_BACKUP_ISOLATED_RESTORE=true` with a positive `FUGUE_BACKUP_DRILL_BUDGET_BYTES` on the controller and API only after readiness is verified. The transaction reserves logical copy bytes. Operators must allow for replica, snapshot, IO and filesystem overhead separately. A configured budget alone proves no physical capacity or isolation.
5. To stop admission, disable the API switches first. Drain accepted work, observe cleanup and keep reader credentials and the working controller available until all in-flight references clear. Disabling the controller switch defers ready jobs and continues reconciling running jobs. An ambiguous remote response, changed UID or lost lease requires reconciliation of that same run. Never manually clear a pin, overwrite a volume, delete shared blocks or downgrade past a format still in use.

### Repository permissions during a drill

Keep the catalog reader, block verifier and storage engine separate. The reader
fetches the manifest and backup configuration. The verifier only reads the
restored block device. Neither needs permission to change backup data.

Longhorn [acquires a restore lock](https://github.com/longhorn/backupstore/blob/e5f4ddc47e4d/deltablock.go#L749-L765)
before reading the volume. Its [lock lifecycle](https://github.com/longhorn/backupstore/blob/e5f4ddc47e4d/lock.go#L86-L207)
requires listing, creating, refreshing and removing lock objects. A completely
read-only repository can pass metadata verification and still fail to restore.
In a disposable test target, keep data blocks, backup configurations and
manifests read-only during recovery. Allow the engine to maintain only the
authorized volume's `locks/*.lck` entries. Confirm both an exact restored
image and zero remaining drill locks. If those permissions cannot be scoped,
use a separately authorized isolated repository copy or leave admission closed.
Never grant the verifier deletion privileges or remove a live lock by hand.

Record the manager image, default engine digest and each tested volume's
engine identity separately. The default can change while existing volumes
continue on an earlier engine. Verify a retained incremental point after
retiring earlier points with the matching engine. Count completed backup
identities and verified manifests. The engine may write an in-progress
configuration and a final configuration to the same key.

## Isolated operator exercise

Use a disposable service and independently approved repository. Confirm the cost of scheduled and manual backups before enabling them.

```sh
fugue app backup enable "$APP" --name daily-files --target persistent-storage \
  --backend "$BACKEND" --protection-requirement online_snapshot \
  --schedule '0 2 * * *' --retain-days 7
fugue app backup run "$APP" --policy "$POLICY" --idempotency-key "$REQUEST" --json
fugue backup policy retention-preview "$POLICY" --retain-days 3 --json
```

`POST /v1/backups/policies/{id}/retention-preview` takes the requested retention unit. A change that makes existing points immediately eligible requires the returned `retention_digest` on the reviewed policy update. The CLI accepts `--retention-digest`. The response gives a total and up to 25 newly affected IDs. Re-preview after a conflict. A review never alters a point. Only verified cleanup can change remote storage accounting.

```sh
fugue backup restore plan "$ARTIFACT" --mode clone --execution-version 2 --json
# Inspect executable, blockers, identity, mode, temporary space and the expiry.
fugue backup restore run "$PLAN" --execution-version 2 \
  --plan-digest "$DIGEST" --idempotency-key "$DRILL_REQUEST" --json
fugue backup restore show "$RUN" --json
```

A preview lasts 15 minutes. It creates no volume, reserve or cleanup pin. Only an authorized version 2 clone submission starts work. Repeat a lost submission with the same key. Read `GET /v1/backups/restore-runs/{id}` for the accepted ID. The controller verifies remote documents, restores to a new volume, waits for a detached ready result, runs a network-isolated read-only block verifier and removes only matching resources in reverse order. Completion requires cleanup. The source service and its active binding remain unchanged. Recovery needs an authoritative artifact record. Keep the control-plane backup and a verified recovery catalog independently available. A lost catalog cannot be rebuilt safely from an untrusted object name.

Legacy plans and runs remain records. The new protocol blocks replacement, directory recovery and database startup. A database drill requires a separate, compatible PostgreSQL environment and checks of system identifier, WAL replay and application markers. A service traffic switch requires prior writer exclusion, a fresh protective point, a retained old generation and an independently reviewed cutover.

## Recovery when the original API is unavailable

Retain a protected copy of the recovery catalog independently from the object
repository. A separately restored, trusted control-plane database backup can
supply the following entry. Check current authorization, retention and repository
identity separately. An old entry cannot grant access after a transfer or deletion.
Run the query against that isolated copy only. Save the single JSON value as
`catalog-entry.json` with restricted access. Keep backend credentials and key
version references separately in the operator vault.

```sql
BEGIN READ ONLY;
SELECT json_build_object(
  'id', id, 'tenant_id', tenant_id, 'project_id', project_id, 'app_id', app_id,
  'backend_id', backend_id, 'manifest_object_key', manifest_object_key,
  'manifest_digest', manifest_digest
)
FROM fugue_backup_artifacts
WHERE id = :'artifact_id' AND status = 'active' AND deleted_at IS NULL
  AND manifest_json->'metadata'->>'source_scope' = 'service_volume'
  AND manifest_json->'metadata'->>'manifest_version' = '2';
COMMIT;
```

Download the exact manifest and Longhorn backup configuration from the approved
repository without reformatting. Build the verifier before going offline.

```sh
go build -o verify-service-recovery ./scripts/verify-service-recovery
./verify-service-recovery catalog-entry.json manifest.json backup.cfg
./verify-service-recovery catalog-entry.json manifest.json backup.cfg isolated.img
```

The first command after the build reconstructs the minimum index for one point
and leaves `restored_image_verified` false. Use Longhorn in the isolated cluster
to restore a new volume from the verified manifest. Supply a complete read-only
raw image of that volume to the second command. It checks every block including
sparse regions. Missing or changed bytes stop verification. Keep the output
private. The verifier never accesses a cluster, contacts a repository, mounts
a filesystem, writes a database row or starts a service. Without an independent
catalog digest, stop before using any tenant identity or recovery URI.

## Local proof and release qualification

```sh
go test ./internal/backupworker ./internal/backuprestore
# Optional local image must contain sh, mke2fs, debugfs, e2fsck and coreutils.
FUGUE_TEST_E2FSPROGS_IMAGE="$(docker image inspect --format '{{.Id}}' "$LOCAL_IMAGE")" \
  go test -count=1 -v ./internal/backupworker -run '^TestServiceVolumeExt4Rehearsal$'
# Uses a local postgres:17 image and temporary, network-disabled containers.
bash scripts/rehearse_service_backup_postgres.sh
```

The ext4 test uses real filesystem images and simulated Longhorn and HTTP object storage. The PostgreSQL test captures a stopped crash image and checks a new instance. Neither qualifies online CSI snapshots, remote durability, key rotation, storage performance or recovery after loss of the control plane. Qualify the actual engine and a fresh cluster with independent credentials, a representative load and two live writers on separate volumes before opening admission. Retain evidence of data time, later writes, unrelated service identity, consumed bytes, faults, cleanup and unchanged customer allocation.
