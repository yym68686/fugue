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

The controller stops the original application pods, fences database writes,
copies and verifies the primary volume, then confirms the destination system
identifier while workspace access is disabled. Ownership and queued destination
deployments commit together. An interrupted controller can use its recorded copy
state to resume. A failed pre-commit transfer keeps the source owner. Recovery
only releases a fence when the source and the executing attempt still match.
Keep failed target volumes isolated for investigation.

A post-commit deployment failure belongs to the destination workspace. Check
its operation, database status and application logs there. Do not start the
old workload or resume the old database. The old database stays fenced and
retained for recovery. Historical billing, audit events and backup artifacts
remain with their originating workspace.

The endpoint is `POST /v1/admin/projects/{id}/transfer`. The request always
includes `source_tenant_id` and `target_tenant_id`. Omit `confirm` for preview.
Submission requires `confirm: true` and the exact `plan_digest` returned by
the preview. The server rechecks the plan at admission and at cutover.
