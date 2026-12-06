# Fugue Telemetry Agent

This document captures the first implementation slices for Fugue Observability.
The agent is intentionally safe-by-default until the Prometheus, Loki, and
ClickHouse backends are deployed behind explicit configuration.

## Boundaries

- Observability is disabled by default.
- Missing or unhealthy observability exporters must not block app requests,
  app lifecycle operations, or control-plane startup.
- Fugue Observability stores diagnostic copies only. App product data,
  user-visible request logs, billing state, and business audit data remain
  owned by the app's own data layer.
- The default diagnostic retention window is 24 hours.
- Backend DSNs, tokens, credentials, raw request bodies, cookies, and
  authorization headers must not be returned by status APIs or metrics.

## Configuration

The shared configuration is read from environment variables:

```text
FUGUE_OBSERVABILITY_ENABLED=false
FUGUE_OBSERVABILITY_RETENTION=24h
FUGUE_OBSERVABILITY_METRICS_REMOTE_WRITE_URL=
FUGUE_OBSERVABILITY_METRICS_QUERY_URL=
FUGUE_OBSERVABILITY_LOKI_URL=
FUGUE_OBSERVABILITY_CLICKHOUSE_DSN=
FUGUE_OBSERVABILITY_OTLP_ENDPOINT=
FUGUE_OBSERVABILITY_EXPORT_TIMEOUT=5s
FUGUE_OBSERVABILITY_QUEUE_SIZE=4096
FUGUE_OBSERVABILITY_SAMPLE_RATE=1
FUGUE_OBSERVABILITY_RUNTIME_LOG_PATHS=
FUGUE_OBSERVABILITY_PROMETHEUS_SCRAPE_URLS=
FUGUE_OBSERVABILITY_SCRAPE_INTERVAL=30s
FUGUE_OBSERVABILITY_BATCH_SIZE=128
FUGUE_OBSERVABILITY_MAX_PAYLOAD_BYTES=1048576
FUGUE_OBSERVABILITY_CLICKHOUSE_QUERY_MAX_PAYLOAD_BYTES=16777216
FUGUE_OBSERVABILITY_MEMORY_LIMIT_BYTES=67108864
FUGUE_OBSERVABILITY_RETRY_MAX_ATTEMPTS=3
FUGUE_OBSERVABILITY_TENANT_ID=
FUGUE_OBSERVABILITY_PROJECT_ID=
FUGUE_OBSERVABILITY_APP_ID=
FUGUE_OBSERVABILITY_RUNTIME_ID=
FUGUE_OBSERVABILITY_COMPONENT=telemetry-agent
```

The telemetry agent also reads:

```text
FUGUE_TELEMETRY_AGENT_BIND_ADDR=:7834
```

In Kubernetes, exporter endpoints and DSNs should be injected through an
existing Secret referenced by Helm `observability.exporterSecret`, not stored in
plain values files. The chart maps these optional secret keys into:

```text
FUGUE_OBSERVABILITY_METRICS_REMOTE_WRITE_URL
FUGUE_OBSERVABILITY_METRICS_QUERY_URL
FUGUE_OBSERVABILITY_LOKI_URL
FUGUE_OBSERVABILITY_CLICKHOUSE_DSN
FUGUE_OBSERVABILITY_OTLP_ENDPOINT
```

The chart also includes a default-disabled Prometheus trial deployment under
`observability.metrics`. When explicitly enabled, it stores data in an
`emptyDir` and uses the same 24 hour diagnostic-retention default. It is meant
for platform-internal trials before a production multi-tenant metrics backend
is selected.

The chart includes a default-disabled Loki trial deployment under
`observability.logs` with filesystem storage and the same 24 hour diagnostic
retention default. It is also intended for internal trials before production
multi-tenant log storage is enabled.

The chart includes a default-disabled ClickHouse trial deployment under
`observability.analytics` with `emptyDir` storage. It is only a platform
internal analytics trial path; it is not a business database and does not
replace app-owned product logs or billing data.
When enabled, the trial deployment initializes these diagnostic tables:
`request_facts`, `request_spans`, `app_events`, and `diagnosis_windows_1m`,
each with a 1 day TTL in the trial schema.

## Current Runtime Contract

`fugue-telemetry-agent` currently exposes:

```text
GET /healthz
GET /readyz
GET /metrics
POST /v1/logs
POST /v1/metrics
POST /v1/traces
```

`/readyz` reports observability as:

- `skipped` when disabled.
- `degraded` when enabled but no exporters are configured.
- `degraded` when configured exporter endpoints are syntactically invalid.
- `ok` when at least one implemented exporter is configured and configuration
  validates. The current implemented exporters are `metrics`, `logs`, and
  `analytics`; OTLP outbound forwarding remains pending.

The control-plane API mirrors the same non-critical observability status in
its `/readyz` checks. A degraded observability status does not make the API
return HTTP 503; only critical store readiness failures do that.

The control-plane API also exposes the first disabled-safe app observability
query contract:

```text
GET /v1/apps/{id}/observability/metrics/summary
GET /v1/apps/{id}/observability/logs/query
GET /v1/apps/{id}/observability/requests
GET /v1/apps/{id}/observability/traces/{trace_id}
GET /v1/apps/{id}/observability/diagnosis
```

Request queries and streams accept an exact `path` filter. The returned
request summary keeps the deployment route prefix in `route` and exposes the
redacted request path separately in `path`; query strings and fragments are
never accepted or returned through that field.

These endpoints enforce app authorization, parse bounded query windows, and
return source availability metadata. The logs endpoint can query a
Loki-compatible backend, and the requests/traces endpoints can query
ClickHouse `request_facts` and `request_spans`. Metrics summary can query a
Prometheus-compatible `/api/v1/query` backend. Automated diagnosis can query
ClickHouse `diagnosis_windows_1m`; when no diagnosis row exists for the window,
it returns an explicit unavailable diagnosis instead of inventing a bottleneck.

## Pipeline Contract

The first pipeline implementation is a guarded local pipeline:

The production log-receiver standby check is deliberately not a handoff.
It runs the exact incumbent image on the declared receiver node, using the
reserved identity and a dedicated subdirectory of the retained volume. It
mounts an empty CRI root, has no Service or reachable Loki endpoint, and exits
after the check. CI verifies the receiver Lease's UID and resource version
remain unchanged, the incumbent keeps its Lease, and the standby does not
discover Pods, read logs, acquire its spool or commit a checkpoint. A pass
does not prove that the receiver can deliver logs after authorization.

- Runtime log input tails configured file paths only. It starts at end of file
  so enabling it does not ingest old logs by surprise.
- Prometheus input scrapes configured HTTP(S) URLs and records sample counts.
- OTLP HTTP input accepts `/v1/logs`, `/v1/metrics`, and `/v1/traces`. It does
  not persist raw payload bodies in the skeleton path.
- The identity processor injects configured tenant/project/app/runtime/component
  attributes.
- The redaction processor drops secret fields and masks common secret
  assignments in log text.
- The memory limiter and bounded queue drop telemetry instead of blocking.
- The batch/retry exporter uses a no-op exporter when no implemented backend is
  configured.
- The Prometheus remote-write exporter pushes metric events to a configured
  remote-write endpoint with snappy-compressed protobuf payloads and metric
  label allowlist filtering.
- The Loki exporter pushes log events to `/loki/api/v1/push` and only uses the
  low-cardinality label allowlist.
- The ClickHouse exporter writes only structured diagnostic events: request
  summaries to `request_facts`, span events to `request_spans`, and explicit
  platform/app events to `app_events`. Plain stdout/stderr is not copied into
  ClickHouse.
- One shared cursor collector reads Kubernetes logs, including structured
  request facts and edge diagnostic events. Priority metrics classify those
  events and sources; they do not represent a separate collection pass or a
  guarantee that every source is read every poll.
- Discovery lists the full namespace/label-matched inventory in pages of 500.
  Containers without a reported running or terminated process are rechecked
  next poll without consuming the pod budget. Started init containers on Pending
  pods and previous terminated processes during CrashLoopBackOff remain eligible.
- `FUGUE_OBSERVABILITY_KUBERNETES_LOG_MAX_PODS` (default 500) bounds distinct
  eligible pods scheduled per cycle, not the inventory. The standalone agent
  caps this budget at 500 and logs any configuration clamp. Stable source
  identities rotate across the full pool, including when pods are replaced.
  Completed terminated processes stop consuming collection turns.
- Discovery, reads and catch-up share one poll-interval deadline and at most
  eight read workers. Each read also has an independent I/O timeout of at most
  five seconds (one third of the poll interval when shorter), so an unresponsive
  kubelet opens its existing node circuit before the whole cycle expires.
  Existing queue byte/slot limits, line budgets and node
  backoff remain in effect. Cycle expiration preserves cursors and does not
  count as a failed node. A new source's five-minute initial lookback is fixed
  when discovered, including when its first turn is deferred.
- Coverage metrics use the `fugue_telemetry_pipeline_kubernetes_log_` prefix:
  `pods` counts the complete matched inventory, `unstarted_pods` counts pods
  without started sources, and `eligible_pods` / `eligible_targets` count sources
  still requiring collection at cycle start. `selected_pods` / `selected_targets`
  show scheduled first turns; `reads` counts actual stream-open attempts including
  catch-up. `deferred_targets` exposes budget/deadline deferrals, while
  `node_backoff_targets` and `backoff_skips_total` expose circuit skips.
  `max_wait_seconds` measures the oldest eligible source's wait since discovery
  or its last attempted read, including backoff; `pod_budget` reports the
  effective budget. These gauges reset on empty inventory. If discovery fails,
  `discovery_complete` becomes zero and inventory gauges retain the last complete
  observation. `/readyz` remains a configuration check, not a coverage guarantee.
- Priority truncations count reads deferred by source, cycle or queue limits.
  Unread records retain their cursors; exporter failures and runtime retention
  loss remain separate failure modes. This change restores future collection
  and does not reconstruct historical intervals omitted before deployment.

When observability is disabled, ingestion endpoints return accepted responses
but do not export data. This keeps app-side telemetry exporters from turning
observability outages or disabled mode into request-path failures.

## Next Implementation Steps

- Enable and verify the internal Loki trial instance.
- Enable and verify the internal ClickHouse trial instance.
- Add edge request facts and operation/deploy/runtime event producers.
- Build first-pass diagnosis window aggregation and rule producers.
- Add request summary streaming and alerting surfaces.

### Oversized Loki entries

The exporter bounds each serialized log entry to 256 KiB, matching Loki's default
line limit. Ordinary entries keep their existing representation. Oversized
messages or attributes are preserved as UTF-8 JSON fragments in separate entries
with the original stream labels and timestamp. This prevents one oversized entry
from rejecting an export batch without raising the server's limit or truncating
the event.

Fragment bodies use `source=telemetry_chunk` and these attributes:

- `log_chunk_encoding=loki-line-json-v1`
- `log_chunk_sha256`: SHA-256 of the complete original serialized log entry
- `log_chunk_index`: zero-based fragment index
- `log_chunk_count`: expected number of fragments

To reconstruct an entry, group by stream, timestamp and hash, order by index,
concatenate the `message` strings, verify the SHA-256, then decode the resulting
JSON using the ordinary log-entry schema. Chunk identifiers are body fields,
never stream labels. Existing log viewers show the fragments individually;
ordinary entries and other exporter outputs are unchanged. This prevents future
size rejections; it does not replay batches rejected before the fix.

### Route-intent observation evidence

The API business-route projection emits `edge_route_intent_observation` into
`app_events` when the facts for an app route change. Each event carries the
source intent generation, per-route intent generation, observation timestamps,
and `material_json`: the cached ManagedApp/Deployment generations, replica and
endpoint facts, image evidence digests, freshness and invariant violations used
by that projection. Raw environment values and image references are excluded.

These observations describe projection inputs and output status. They are not
Edge Control decisions or proof that a source intent was activated. The event
does not change route hashes, status gates, freshness, or serving LKG. It also
covers read-only migration previews; `source_stage=business_route_projection`
keeps that scope explicit. Verified-artifact serving paths do not consult or
emit a new business projection.

Repeated polls with unchanged facts are suppressed by the existing bounded
observation cache. Cache-expiry bookkeeping and refreshed image-location times
alone do not create new events; the original timestamps remain in the event body.
For an incident, query `app_events` by app, event type and time, then parse
`attributes_json.material_json`. Missing historical rows remain missing; this
instrumentation does not reconstruct past Kubernetes state or authorize weaker
serving checks.

## Unavailable Kubernetes log nodes

An inclusive container-log read must still contain the last admitted timestamp
and its recorded occurrences. If that boundary disappears, the collector reads
retained CRI files through the existing authenticated `nodes/proxy` log handler.
The Pod UID and container restart number select the directory; other restart
files and external or traversing links are rejected. Two directory observations
bracket opening the current file, so a concurrent rotation retries before the
cursor advances. Compressed and plain retained files use the same source order.

Restored checkpoints and interrupted retained-file replays start directly with
that retained-file protocol. They do not first open an unused ordinary Pod log
response: failure or latency of that discarded request must not gate recovery
or consume its read budget. The same inventory checks, inclusive boundary,
admission limits, deadline and node/source backoff still apply.

Ordinary pod-log responses also require a line terminator for timestamped
records. A successful non-following kubelet read can end halfway through an
in-progress CRI write. Its trailing fragment is not admitted or made a boundary
witness; the collector retains the inclusive position and retries with existing
source backoff. Source diagnostics report `scan_error` / `record_incomplete`,
not a cursor gap or a node-wide transport outage. Complete preceding records are
preserved. Untimestamped kubelet unavailable messages and actual transport errors
retain their existing diagnostic paths. Existing historical gaps and exported
fragments are not erased or retroactively declared recovered.

Recovery retains the existing admission, line and cycle budgets and poll
deadline. It resumes across budget stops, reconstructs partial CRI records, and
preserves equal-timestamp occurrence counts. A boundary contains only records
at its timestamp; interleaved earlier stdout/stderr records admitted in the same
read do not become missing-boundary evidence. A replay reads at most 16 files and
64 MiB of decoded data, with bounded directory and record buffers. A failed read
keeps the cursor and backs off. If retention has already removed the boundary,
the remaining records are collected with an explicit `rotation_gap` outcome;
missing history is not declared recovered. Initial lookback and exporter
delivery guarantees remain unchanged.

`fugue_telemetry_pipeline_kubernetes_log_rotation_replays_total` counts recovery
passes, including passes resumed after a budget stop. Source diagnostics include
`rotation_files` and `rotation_bytes`; inspect those with cursor gaps and read
errors. The service account needs read access to `nodes/proxy`, and the kubelet
log handler must expose retained container logs.

The owner-only source snapshot's `last_error_read` also reports fixed-size
timing metadata. `start_offset_ms` is the stream's entry relative to the first
stream in that source read; `deadline_remaining_ms` is its inherited remaining
budget at entry (`-1` means no deadline, `0` means expired or below 1 ms).
Connection-ready, request-written and first-response-byte times are relative to
that stream's entry; use the corresponding booleans to distinguish an absent
milestone from one reached in less than 1 ms. Retries reset these milestones.
`body_read_ms` sums time inside the failing stream's `Read` calls, not decoding
or admission. `chain_streams`, `chain_open_ms`, `chain_body_read_ms` and
`chain_body_bytes` include all streams in the same source read, including
recovered opens and bodies consumed after a later inventory request. These
caller-observed timings do not identify server CPU, lock or network root cause.
For production collector log streams, `http_exchange` describes the last
client transport call in the selected stream: bounded call count, HTTP status
where available, and the API response's canonical Audit-ID when exactly one
valid value is present. A gap receipt includes this projection only when the
same source turn observed a read error. No request header is added or changed;
no URL, other header, credential, file name or log body is retained. The
transport can replay a GET, and the last exchange is not a complete request
history. An ID does not establish that an audit event was retained, that the
kubelet saw the request, or which hop generated a 404. Join only to separately
verified server records and preserve unknown coverage where no match exists.
Read errors and gap receipts include the collector's listed Kubernetes target
state (`last_error_target` or `target`). It distinguishes a running container,
a known termination and a Kubernetes `ContainerStatusUnknown` termination
without exposing container IDs, arbitrary status reasons or exit messages.
On a backoff gap the target describes that turn, not the earlier read error.
An absent ID or finish timestamp is not proof that the log was drained,
permanently lost, or never written.
Read deadlines, cursors, queue admission and backoff behavior are unchanged.

A log transport failure opens a circuit shared by all sources on that
physical node. Initially in-flight reads are bounded by collector concurrency;
subsequent cycles skip the node until one half-open probe is due. Retries grow
from the normal poll interval (at least 15 seconds) to a five-minute ceiling,
with jitter. A late success from an earlier request cannot reset a newer failure.
A successful HTTP header does not close the
probe: it remains leased through body scanning and retained-file recovery.
Transport errors at any read stage open the same node circuit exactly once;
parent-cycle cancellation remains a scheduling deferral, not a node failure.
Container-specific errors, authentication failures and API throttling use
source-local backoff instead of suppressing other containers on the node.

Backoff preserves inclusive cursors and unread timestamps. Successful recovery
resumes ordinary fair collection; retention loss remains an explicit cursor-gap
counter. This mechanism does not alter serving membership or DNS intent.
Observe `fugue_telemetry_pipeline_kubernetes_log_backoff_nodes`,
`fugue_telemetry_pipeline_kubernetes_log_backoff_skips_total`, actual read errors,
and backlog age together. Skipped sources do not count as attempted reads in
source diagnostics; `next_attempt` and `node_backoff` expose the wait explicitly.
When a skipped turn reports a retention gap, its bounded gap receipt includes
`node_backoff_trigger`: the active node retry epoch, the opening read's time,
source fingerprint, stage, error class and available HTTP exchange metadata.
It distinguishes an in-flight half-open probe from a timed wait. The opening
read belongs to this node's circuit; it may be for a different source, and does
not establish why logs became unavailable or how many records were lost.
The skipped source's prior error remains separate context; no HTTP request was
issued by the skipped turn.

Cursor collection also reserves queue bytes as well as slots before opening
sources. Each ordinary cursor admission leaves one eighth of ordinary byte and
slot capacity for live inputs, in addition to the existing critical-event reserve.
This headroom is enforced during open streams, not only at cycle start.
If concurrent ingestion fills the cursor budget, the unread record retains its
inclusive cursor and is deferred until the next poll, including during catch-up.
`fugue_telemetry_pipeline_kubernetes_log_admission_deferred_total` records these
replayable capacity deferrals; they do not emit per-record loss warnings or
increment dropped-event counters. Live inputs without a source cursor retain
normal loss reporting. Export failures and retention gaps remain separate signals.

## Kubernetes log checkpoints

The standalone collector stores inclusive source positions in a Kubernetes Lease.
Set `FUGUE_TELEMETRY_LOG_CHECKPOINT_NAMESPACE` and
`FUGUE_TELEMETRY_LOG_CHECKPOINT_NAME` together; the shipped Deployment supplies
both. The service account needs Lease get/create/update access. Other embedded
pipelines keep their existing in-memory collection unless explicitly configured.
The Lease is created by the collector and must not be periodically reapplied or
deleted by deployment tooling. Its holder and positions share one
resourceVersion-fenced update. A rolling successor waits for release or expiry;
a fenced predecessor stops collecting. An unavailable or malformed checkpoint
stops source reads and reports `checkpoint.state=unavailable` in the existing
owner-only log-sources snapshot, rather than resetting to a newer lookback.

Positions remain behind every queued or failed export until all configured
exporters acknowledge it. A restart replays the inclusive boundary and retained
CRI files: delivery can be duplicated, and recovery still depends on source
discovery and finite runtime retention. Neither an admitted record nor a saved
cursor is proof that historical logs remain recoverable. First enablement has
the existing five-minute initial lookback; upgrading from a version without
checkpoints cannot recover that process's in-memory positions.

The checkpoint contains hashed source identities, timestamps and hashed boundary
witnesses, never log text or attributes. It is limited to 2,048 exact source
positions and 240 KiB. When necessary, old positions are conservatively compacted
into a shared inclusive replay floor, at or before every removed unread frontier,
and a fixed 8 KiB membership filter. The filter has no false negatives for
compacted identities; false positives cause extra replay. Its bits are not
cleared, so long-running churn can saturate it and increase replay work, but
cannot advance an unread frontier. Exact positions take precedence over it.
Such replay lacks an exact witness and is explicitly marked
`checkpoint_replayed_unproven`; it is not reported as proven complete recovery.
The snapshot exposes exact source count, serialized bytes, membership bits set
(out of 65,536), replay floor, last save and unproven replay count.
Acknowledged completed sources may retire after their inactive cache TTL;
undiscovered unread sources do not silently expire with that TTL.
