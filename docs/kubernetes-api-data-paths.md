# Removing non-control traffic from the Kubernetes API

Keep the Kubernetes API authoritative for workload identity, admission,
scheduling, and storage fencing. Decouple the bytes, not these checks.

## Runtime logs and durable progress

Runtime SSE followers share Pod discovery by authorized namespace and selector,
per API replica. A viewer's cursor, container filters and stream are not
shared. Each source snapshots its resume position before the goroutine starts;
only the request's SSE loop accesses the live cursor map. One-shot snapshots
remain uncached. This does not yet remove log
payloads from the Kubernetes API.

The telemetry binary supports an optional
`FUGUE_TELEMETRY_LOG_CHECKPOINT_DIRECTORY`. Leave it unset for existing
deployments. An opt-in deployment must mount the same dedicated, persistent,
owner-writable volume across restarts and successors. The filesystem must
support local file locking, atomic rename and durable file/directory fsync.
Do not put this directory on a tenant mount, emptyDir, or per-Pod overlay.

On its first successful save, the new collector imports the existing Lease
annotation, writes the inactive disk slot and commits the checksum and slot
through the renewed ownership Lease. A lost CAS preserves the previous slot.
The collector will not initialize from an absent Lease or an absent or
corrupt committed file. The data path is unchanged until node-local
collection is available.

The previous image cannot read an external pointer. For rollback, stop the
disk-backed collector and use the current binary's one-shot
`restore-log-checkpoint-to-lease` command in an approved maintenance Job with
the same directory, Lease settings and service account. The command starts no
collection, rejects a live holder, verifies the checksum and uses the Lease
resource version to restore the exact committed bytes. Do not start an older
image until the command has succeeded. Before enabling this mode in a live
rollout, rehearse this handoff on the actual storage class with a stale
predecessor, unavailable volume and unavailable API. Then compare covered log sources including old container incarnations
and rotations. Only after that should node-local collectors take over
sources one cohort at a time. Each cohort must demonstrate a bounded
local spool, resume from delivered offsets, and distinguish missing logs
from a healthy empty stream.

## Release boundaries for the remaining paths

- **Metrics:** add a separate private authenticated scrape path for the
  control node and etcd. Keep the existing Prometheus targets and alerts
  while comparing both paths for the same nodes. During a 60-second API
  outage, show that local process, CPU pressure, and etcd WAL metrics
  continue while the old proxy scrape fails. Do not expose kubelet or
  provision an etcd write credential to a monitoring client.
- **Filesystem bytes:** use a typed file operation protocol, not arbitrary
  remote commands. Enforce tenant authorization, exact Pod UID and
  container identity, path confinement and expiry at dispatch. When
  the mutation reply is lost, return a non-retryable unknown result.
  Prove replacement and revocation fail closed before selection.
- **PostgreSQL cold copy:** activate a dedicated authenticated source-to-seed
  transfer only after proving the source is stopped and fenced. Bind it to
  the operation, source identity, and destination seed, and compare both
  stream and persisted-file evidence before promotion. A failed or
  unacknowledged copy cannot make a partial seed eligible for use. An API
  interruption must not authorize a writer or cause an automatic rollback
  to an unproven source.

## etcd direct scrape candidate

`cmd/fugue-etcd-metrics-relay` is a host-side candidate with a single
upstream: `http://127.0.0.1:2381/metrics`. It uses neither kubeconfig nor
etcd client credentials. It accepts only `GET /metrics` for etcd and
`GET /host-metrics` for fresh Linux CPU, memory, and I/O pressure. It requires TLS
1.3 with both a dedicated client trust root and the scraper's exact DNS SAN.
It refuses wildcard/public bind addresses and bounds connections, upstream
fetches, response size, and deadlines. It reports a failed scrape rather
than serving stale samples if etcd cannot respond. The host-pressure endpoint
does not query etcd; scrape it as a separate job so that a busy or failed
etcd connection does not hide host stalls. Neither endpoint calls kubelet.

For Kubernetes Secret volumes use `--projected-tls-dir` with the three
files in the same projection. Every scrape authenticates against a single
atomic generation; the relay does not keep old CA state or allow a pooled
TLS connection to carry unlimited scrapes after trust changes. A narrow
read-only image is defined by `Dockerfile.etcd-metrics-relay`. The build
definition does not publish an endpoint or enroll a Prometheus target.

For a test deployment, build `./cmd/fugue-etcd-metrics-relay` and run it as
an unprivileged host service, with explicit `-listen`, `-tls-cert`,
`-tls-key`, `-client-ca`, and `-client-name`. Bind only an independently
routed management address. A Pod-network address is not evidence of an
independent path. Restrict access to the monitoring source at the host firewall.
The serving certificate must match the scrape target. Keep serving and client
keys separate and rotate them before expiry; restarting this candidate does not
require restarting K3s. Do not use an etcd or Kubernetes client signing CA.

Add a separate HTTPS scrape job with explicit targets (no Kube API discovery)
and Prometheus `tls_config.ca_file`, `cert_file`, `key_file` and, if using an
IP target with a DNS certificate, `server_name`. Never disable verification.
Keep sample and response-size limits and run the new job beside `fugue-etcd`.
Check the full expected node count and compare fresh WAL fsync, backend
commit, database size and leader samples for each node. On a disposable
control-plane fixture, block only the scraper's API path for 60 seconds:
the new job must continue to produce fresh samples. Also verify that a bad
target does not interfere with healthy targets and a wrong client identity
is refused. This candidate does not change any production listener, scrape
inventory, or alert, and it does not migrate kubelet/cAdvisor metrics.
