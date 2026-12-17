# Transfer project ownership

Only a platform administrator can preview or submit a transfer. Both the CLI and
the API check this permission. Select the source with `--tenant-id`, `--tenant`
or `--account`. The CLI resolves `--to-account` using the admin workspace
directory and checks the returned email and workspace ID.

Run the preview first and review every application, service, source workspace,
destination workspace and blocker. This command returns IDs without disclosing
configuration values.

```sh
fugue admin project transfer sample --tenant source --to-account owner@example.com --dry-run --json
```

A transfer interrupts the workloads. The destination receives project data,
application configuration, current source archives, managed images, runtime
credentials and service bindings. Review the application's external accounts,
secrets and any URLs that embed a namespace before proceeding. The transfer
keeps application and service IDs. Internal hostnames change with the namespace.

```sh
fugue admin project transfer sample --tenant source --to-account owner@example.com --confirm --plan-digest "$REVIEWED_DIGEST"
fugue project overview sample --account owner@example.com --json
```

The CLI checks the source and target again, submits the reviewed digest, waits
for the transfer and checks the destination deployments. With `--wait=false`,
use the returned operation ID to track progress. A client timeout leaves the
server operation in progress. Inspect the current owner and operation before
deciding what to do next.

## Scope and recovery

This operation handles managed applications without attached application
volumes, public endpoints or workspace-specific integrations. PostgreSQL
must be an active, bound, single-instance managed service on supported storage.
The preflight lists dependencies that need separate handling. Live placement,
workload identity, database isolation and storage are verified by the controller.

A transfer keeps each PostgreSQL disk on its original node. It does not
allocate a second volume or change the storage pool, database size, placement
or replica count. The destination claim names the original volume explicitly.
Before interrupting workloads the controller validates placement, ownership,
storage identity and permission to protect the existing disk. A failed legacy
copy can supply a pending claim only if its journal and UID match, the claim
is unused and no disk was ever allocated to it.

After draining applications, the controller hibernates the primary, waits for
shutdown, suspends reconciliation and checks that no pod or job uses the
claim. It changes the volume reclaim policy to `Retain` and verifies it by
reading back the volume. Only then can it release the old claim and replace
the reserved claim reference with the exact destination UID. The disk is
never offered to unrelated claims. The controller verifies the volume and
PostgreSQL system ID before enabling database access in the new workspace.

The previous workspace owns the project until a single transaction changes
ownership, records audit events and queues destination deployments. A
pre-commit failure restores the original binding and database before resuming
applications. If the writer, disk or tenant cannot be verified, the operation
reports the failure and leaves the volume protected for investigation. Keep
the original disk and the operation record intact. A second operation must
not overwrite a bound volume or an incomplete handoff.

After commit, the new workspace is the only owner. The controller restores
the disk's original reclaim policy and retires the old empty database cluster.
A deployment failure at this point must be resolved in the new workspace.
There is no second database copy. Historical billing, audit events and backup
artifacts remain with their originating workspace.

The endpoint is `POST /v1/admin/projects/{id}/transfer`. The request always
includes `source_tenant_id` and `target_tenant_id`. Omit `confirm` for preview.
Submission requires `confirm: true` and the exact `plan_digest` returned by
the preview. The server rechecks the plan at admission and at cutover.
