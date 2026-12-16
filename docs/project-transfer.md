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

Before stopping workloads, the controller checks the destination storage class
and node. For LocalPV it checks the project's combined allocation against the
latest pool inventory and reserve. It then provisions every destination volume
and mounts it read-only to verify that it is empty. The operation cannot grow
the host pool or change placement. A shortage leaves the source serving.

The controller records the live PostgreSQL system identifier before stopping
the writer. CloudNativePG may clear that field while fencing. The controller
waits for a confirmed shutdown and checks the stopped database files and
restored primary against the recorded identity while destination access is
disabled. Ownership and destination deployments commit together. Each deployment
starts from zero replicas and retains the original requested count.

An interrupted controller can resume its recorded copy. A failed pre-commit
transfer keeps the source owner. Recovery releases only the matching database
fence and restores only deployments paused by that operation, subject to the
workspace's access and billing controls. A new reviewed transfer can supersede
a failed plan for the same resources if copying never began and the destination
is empty. A legacy copy attempt may be replaced only when its recorded claim
is still pending, unbound, unselected and unused. A bound volume from a failed
copy stays isolated for investigation.

A post-commit deployment failure belongs to the destination workspace. Check
its operation, database status and application logs there. Do not start the
old workload or resume the old database. The old database stays fenced and
retained for recovery. Historical billing, audit events and backup artifacts
remain with their originating workspace.

The endpoint is `POST /v1/admin/projects/{id}/transfer`. The request always
includes `source_tenant_id` and `target_tenant_id`. Omit `confirm` for preview.
Submission requires `confirm: true` and the exact `plan_digest` returned by
the preview. The server rechecks the plan at admission and at cutover.
