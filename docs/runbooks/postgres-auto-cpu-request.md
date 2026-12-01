# Automatic PostgreSQL CPU request adjustment

Fugue enables automatic CPU request adjustment for managed PostgreSQL by
default. The database uses its own policy regardless of the application's
right-sizing setting. The controller uses the CPU P75 over seven days, with
at least 12 valid CPU samples and a latest sample no older than 15 minutes.
It rounds up to 5m with a 1m floor, caps the target at the live CPU limit if
present, and adjusts in either direction for changes of at least 5m and 5%.
A completed operation has a one-hour cooldown. After a failure, the controller
waits six hours before scheduling an equivalent class of operation.

App-owned databases and standalone databases exclusively bound to one app
use the same policy. The current lifecycle operation requires an app
association and a healthy, single-instance PostgreSQL primary. Suspended
databases and workloads on billing hold wait. Lifecycle locking continues to
serialize adjustments with manual operations, backups, imports, and restores.

Only the live CPU request changes. The executor checks that the Pod and
database process still match the recommendation, verifies the Pod's effective
request and QoS class, and uses the Kubernetes Pod `/resize` subresource.
It checks SQL connectivity and actual resource convergence before saving
the verified runtime target. A pending mutation retains its operation claim
across controller handoff. The policy preserves the bootstrap template, live
CPU limit, and live memory resources and provides no restart fallback.

The platform switch is
`controller.managedPostgresInPlaceResize.autoCPURequestResizeEnabled` in
Helm or `FUGUE_MANAGED_POSTGRES_AUTO_CPU_REQUEST_RESIZE_ENABLED` in the
controller environment. Setting it to `false` stops fresh automatic CPU
request changes. Existing recovery and manual operation policy still apply.
Release production settings through the declarative controller workflow.

Observe `fugue_managed_postgres_auto_cpu_request_resize_enabled` and look
for system operations with actor prefix `fugue-controller/postgres-cpu-request/`.
Verify a completed `database_resize`, then compare the Pod's desired and
actual requests, UID, start time, and restart count with the recorded evidence.
