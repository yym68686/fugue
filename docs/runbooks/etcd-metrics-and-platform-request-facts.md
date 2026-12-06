# etcd metrics and platform request ownership

## etcd observation

The existing `fugue-kubernetes-nodes` job uses the kubelet's default node proxy
`/metrics` endpoint. It does not contain the embedded etcd storage families.
The etcd member serves them on port 2381. The legacy `fugue-etcd` job used
`/api/v1/nodes/<node>:2381/proxy/metrics`, so an API interruption also
interrupted the evidence used to diagnose it.

Production policy selects the private mTLS relay and the independently hosted
Prometheus Agent's `fugue-etcd-direct-canary` job. The name is retained to
preserve continuity with comparison samples. The configuration lane retires
the old job only after every labelled etcd member has fresh direct samples
and the direct label sets cover all fresh legacy etcd series. It verifies
the loaded configuration after reload. Kubelet and cAdvisor jobs are unchanged.

## Platform request facts

The original platform request rejection was a separate exporter bug. Platform
API/mesh routes legitimately have no tenant application. The old completeness
check required an app ID unconditionally and moved these requests into
`app_events` as `request_fact_incomplete`, hiding them from ordinary
`request_facts` queries. This did not itself generate the HTTP 503 responses.

Commits `0c73aaa2191db51393ca2749ad02f9c5785ad27a` and
`31cd09f78be9e55dd00b8363de41b737720d4f15` already fixed ownership validation:
explicit `platform-route`/`control-plane-*` routes may have empty app/tenant
IDs, provided tenant/project are absent and route, edge, host, request/trace,
path and status evidence is complete. Tenant requests still require an app.
Do not fabricate an app ID or relax tenant attribution to repair platform data.

On 2026-09-22 at approximately 04:02 UTC, a bounded read-only ClickHouse check
of the preceding 24 hours found 72,524 platform requests with empty app and
tenant IDs in `request_facts`, including 23 HTTP 503 and 4 HTTP 502 responses.
There were zero new `request_fact_incomplete` events. The deployed telemetry
configuration revision was `13ba31279722d558bc3c879a5b59f88df70f93c2`, which
contains both ownership fixes. The current ownership regression test and
replay of the previously captured original edge events both passed.
No further exporter change or historical backfill is needed to fix ingestion.

## Independent configuration deployment

Edit `deploy/environments/production/observability/scrape-policy.json` and push
to main. The `observability_configuration` Actions lane validates with the
running Prometheus `promtool`, patches only the ConfigMap using a resource
version precondition, waits for projection, and sends SIGHUP. It does not
replace the Prometheus Pod or TSDB and does not depend on a component build.
Superseded configuration runs do not overwrite newer intent.

`additionalScrapeConfigs` uses Prometheus's native job schema. The reconciler
owns a marked block and refuses name collisions with other jobs. Removing a
job from this list removes it from the block at the next configuration rollout.
For a separate Helm installation, use the existing
`observability.metrics.extraScrapeConfigs` value to supply the same job.

`verificationQueries` are PromQL filter predicates: each must return a nonempty
vector to pass (do not use a `bool` comparison). Rollout verification requires
a successful new reload, all etcd targets up, and fresh backend commit, WAL
fsync, database size and leader metrics. Missing metrics fail verification.

Useful queries:

```promql
up{job="fugue-etcd-direct-canary",transport="direct_mtls"}
time() - timestamp(etcd_disk_backend_commit_duration_seconds_count{job="fugue-etcd-direct-canary",transport="direct_mtls"})
histogram_quantile(0.99, sum by (node, le) (rate(etcd_disk_backend_commit_duration_seconds_bucket{job="fugue-etcd-direct-canary",transport="direct_mtls"}[5m])))
histogram_quantile(0.99, sum by (node, le) (rate(etcd_disk_wal_fsync_duration_seconds_bucket{job="fugue-etcd-direct-canary",transport="direct_mtls"}[5m])))
increase(etcd_server_slow_apply_total{job="fugue-etcd-direct-canary",transport="direct_mtls"}[5m])
```

To restore the legacy fallback, revert only the cutover policy change and
push to main. This restores the old job and verification predicates without
uninstalling the relay or leaving an observation gap during rollback. Check
the active target and fresh samples before diagnosing further. Other scrape
jobs and recorded historical time series should remain intact.

## Correlate a control-plane incident

Use the `control-plane-latency` diagnostic to align read/write pressure,
per-flow-schema queuing, per-member direct WAL fsync/backend commit and
direct host CPU/memory/I/O stall data. A flow schema is an API priority and
fairness classification, not an authenticated caller identity. Use
`kubernetes-audit-requests` for caller attribution only over the operations
and time windows shown by its live policy and coverage. In particular, a
policy that records writes and Leases does not measure non-Lease LIST/WATCH
or the number of still-open streams by caller. Do not treat zero audited
events as evidence that those requests never occurred.

These diagnostics query the private Prometheus receiver. A failed incident
query does not invalidate samples already shipped by the independent
scrapers; inspect the receiver directly through the private network.
