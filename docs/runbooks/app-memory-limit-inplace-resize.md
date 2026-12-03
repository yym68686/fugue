# Automatic application memory limit increases

Applications on Fugue-managed runtimes default to automatic sizing. The
application OOM sweep checks approximately once a minute. After a recent
`OOMKilled` termination, it can request an increase for the recovered main
container of the current serving workload. Candidate, retired, init, and sidecar
events do not authorize growth. The OOM fingerprint is deduplicated in the
operation store. Recommend-only and disabled sizing modes are respected.

The target is the larger of 1.5× the current limit and current limit plus
128 MiB, rounded up to 16 MiB, capped at 16 GiB. The requested limit across the
serving cohort must fit the tenant memory cap. The controller requires
`pods/resize` access, a stable and proven Pod cohort, no restart requirement or
QoS class change, and fresh node memory headroom with a reserve. A limit is not
a reservation. Requests, CPU, replicas, placement, images, routing and billing
rules are unchanged. Ineligible workloads, including Guaranteed Pods for which
a limit-only change would change QoS, do not roll out as a fallback.

The controller journals before patching. It waits for kubelet-reported resource
convergence and checks Pod UID, container ID/start time, restart count and
readiness. An unverified or partial operation fails without undoing an accepted
increase, shrinking a limit, or changing the release. A normally created
replacement starts from the immutable template; the controller reconciles it
to the last fully verified target when safe. The next normal release includes
that target. The operation does not undo the original OOM, promise an adjustment
within 100 ms, or replace capacity planning for traffic bursts.

To diagnose, look for `app-memory-limit-resize` and
`app_memory_limit_resize_{preflight,applying,verified,aborted}` evidence. Compare
the original identities and requests with the current Pod spec and actual
container resource status. Check pending resize conditions, node pressure and
readiness. A PATCH receipt alone is not proof of success. Set
`FUGUE_APP_MEMORY_LIMIT_RESIZE_ENABLED=false` on the API and Controller to stop
new increases; already journaled mutations and restoration of established
limits are still reconciled. Database OOM recovery is unchanged.
