# Removing non-control traffic from the Kubernetes API

Keep the Kubernetes API authoritative for workload identity, admission,
scheduling, and storage fencing. Decouple the bytes, not these checks.

## Runtime logs and durable progress

Runtime SSE followers share Pod discovery by authorized namespace and selector,
per API replica. Authorized followers can reuse one upstream stream when the
application, selector, Pod and container incarnation, tail and resume position
all match and the requested prefix is still buffered. A viewer retains its own
cursor. Slow subscribers drain already queued records before receiving a
warning and resuming; snapshots and incompatible prefixes use a dedicated
upstream. Compare `fugue_runtime_log_follow_total` outcomes for repeated
equivalent requests. This does not remove log payloads from the Kubernetes API.

The telemetry binary supports an optional
`FUGUE_TELEMETRY_LOG_CHECKPOINT_DIRECTORY`. Leave it unset for existing
deployments. An opt-in deployment must mount the same dedicated, persistent,
owner-writable volume across restarts and successors. The filesystem must
support local file locking, atomic rename and durable file/directory fsync.
Do not put this directory on a tenant mount, emptyDir, or per-Pod overlay.
The production Longhorn claim does not convey node placement to the
scheduler. The release declaration therefore selects the verified storage
node and its enrollment label, not the previous collector's node. When
storage membership changes, verify CSI registration, node readiness and
the existing claim's attachment before changing the declared placement.

On its first successful save, the new collector imports the existing Lease
annotation, writes the inactive disk slot and commits the checksum and slot
through the renewed ownership Lease. A lost CAS preserves the previous slot.
The collector will not initialize from an absent Lease or an absent or
corrupt committed file. The data path is unchanged until node-local
collection is available.

Before enabling disk writes, release the same mount with
`FUGUE_TELEMETRY_LOG_CHECKPOINT_WRITE_MODE=lease`. That predecessor continues
writing the legacy Lease format and can also read the mounted disk format.
Rollback to this exact mounted predecessor lets it resume from the committed
disk slot and restore the Lease format through a fenced CAS. Keep the mount
and contents until rollback has verified the legacy payload and a successful
log-collection cycle. In either direction verify the format on the Lease
and that `fugue_telemetry_pipeline_kubernetes_log_checkpoint_last_saved_timestamp_seconds`
advances on the selected Pod together with complete discovery. Incomplete
inventory leaves the last successful timestamp intact, reports
`discovery_unavailable` in the source diagnostic, and does not write cursor
progress. The 60-second ownership Lease is renewed with bounded requests
when it has at most 30 seconds remaining, independently of discovery,
source reads and the poll interval. Renewal alone does not write progress.
When renewal can no longer be proved before expiry, the collector cancels
source work and closes the journal before the next collection attempt.
An unchanged disk pointer skips an otherwise redundant Lease update only after verifying
the committed bytes, the live revision and ownership, and enough remaining
Lease lifetime for the next heartbeat and its request budget. Watch
`fugue_telemetry_pipeline_kubernetes_log_checkpoint_unchanged_disk_saves_total`
and the last successful save together. HTTP readiness only proves it can receive
telemetry, not that it has acquired the collector Lease. An image without the mount cannot read an external
pointer. For recovery to such an image, stop the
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

An isolated Linux collector can use `FUGUE_TELEMETRY_LOG_NODE_NAME` (from
its node assignment) and `FUGUE_TELEMETRY_LOG_NODE_ROOT` (the dedicated,
read-only CRI log mount). After the receiver acquires its checkpoint Lease
and verifies its exact cohort and predecessor, one node-filtered Pod
list/watch per explicitly authorized namespace supplies multiple cycles.
Use exact namespace names with namespaced RoleBindings; the receiver
rejects prefixes or a cluster-wide Pod watch. Standby and fenced receivers
do not keep watches open. A broken watch invalidates the combined inventory;
the collector waits for complete paginated lists and active watches in
every scope before advancing cursors. This still requires namespaced Pod
`list` and `watch` and keeps Kubernetes as the identity authority. It never
falls back to a Pod log stream or node proxy. Do not delegate an entire node
if its old collection scope contains namespaces outside the receiver's list.
The hybrid collector still lists synchronously: the legacy Pod log API is
addressed by name, not UID. The local reader checks retained
rotations when the cursor cannot be proved using the current file.
Leave this off for the existing cluster collector. Before selection, give
the node cohort an independently fenced checkpoint seeded at the legacy
frontier, add durable buffering beyond CRI retention, and verify downstream
receipts. A separate Lease initialized to an empty frontier is not a handoff.

The seed format preserves the whole bounded predecessor checkpoint, including
unknown source keys and the compacted replay floor and membership filter. It
does not filter by a current Pod snapshot. A candidate seed is bound to the
exact explicitly released Lease UID, resource version and disk digest, and
to one declared node name and UID. It is only a transfer of cursor evidence:
the receiver must separately prove the live node incarnation, exclusive
source ownership, and checkpoint activation. A valid seed alone may not
start collection or withdraw the incumbent.

The maintenance command `stage-log-checkpoint-cohort-seed LEASE_UID
RESOURCE_VERSION POINTER NODE_NAME NODE_UID` writes one private seed slot
per exact handoff identity without overwriting an existing seed on the retained
checkpoint volume. The predecessor retains at most 32 slots, and an existing
slot can only be reused for an exact readback. It must use the
incumbent's checkpoint directory and Lease identity. It rejects an active,
merely expired, or changed predecessor and never claims the Lease. Do not
stop production collection to stage seeds until a fenced receiver and
rollback are ready.

`prepare-log-checkpoint-receiver RECEIVER_LEASE RECEIVER_DIRECTORY
RECEIVER_LEASE_UID LEASE_UID RESOURCE_VERSION POINTER NODE_NAME NODE_UID`
rechecks the released predecessor and the live Node UID, then commits the
exact cursor bytes to the separately mounted receiver volume. The reserved
Lease must be explicitly unowned and contain no other progress. The
staged pointer is not the normal checkpoint pointer, so collection stays
disabled even if a collector is started before activation.
This alone does not authorize activation.

If the two claims cannot mount on the same node, the inert preparation can
instead use `import-log-checkpoint-receiver RECEIVER_LEASE RECEIVER_DIRECTORY
SEED_DIRECTORY RECEIVER_LEASE_UID LEASE_UID RESOURCE_VERSION POINTER NODE_NAME
NODE_UID`. Transfer only the exact named seed into a private directory using
the approved release job. Do not print it, store it in a Lease, or publish it
as an artifact. The importer checks the canonical bytes against the released
predecessor Lease's digest and the live node UID. It grants no read authority.
With the predecessor explicitly released, `withdraw-log-checkpoint-source
RECEIVER_LEASE RECEIVER_LEASE_UID LEASE_UID RESOURCE_VERSION POINTER NODE_NAME
NODE_UID` uses only the predecessor volume. It requires the exact durable
receiver receipt before fencing the old selection. Then
`grant-log-checkpoint-receiver RECEIVER_LEASE RECEIVER_DIRECTORY
RECEIVER_LEASE_UID LEASE_UID RESOURCE_VERSION POINTER NODE_NAME NODE_UID`
uses only the receiver volume and requires the live predecessor exclusion.
If the outcome is unknown, an exact retry verifies the committed grant
even if the receiver has since advanced its checkpoint. If the receiver
was never granted authority, `cancel-withdrawn-log-checkpoint-source`
takes the same arguments as withdrawal and needs only the predecessor
volume. It cancels the receiver reservation before restoring old selection.
The maintenance binary can transfer an exact staged capsule with
`serve-log-checkpoint-capsule DIRECTORY PRIVATE_ADDRESS TLS_DIRECTORY
LOCAL_DNS_SAN PEER_DNS_SAN LEASE_UID RESOURCE_VERSION POINTER NODE_NAME
NODE_UID` and the matching `fetch-log-checkpoint-capsule` command. Use
dedicated short-lived credentials, separate leaf keys, TLS 1.3, an explicit
private address and a private receiver directory. The courier has no Lease
permissions; the importer still proves the exact live state. Its server
is bounded to one capsule and a two-minute lifetime. Do not enable the new
reader until the release jobs and both directions have been rehearsed on
separate nodes.

`log-courier-probe.json` verifies the two declared production nodes and the
incumbent image digest, runs both directions with distinct per-direction
mTLS identities, and compares exact synthetic capsule bytes on the receiving
Pod. It uses a temporary namespace with four tokenless, bounded Pods, no
Service, and no host or persistent volume. Its receipt proves only that the
private data path works in both directions. It does not read a live cursor,
check an ownership transition, or select a receiver.

`activate-log-checkpoint-receiver` takes the same arguments as preparation.
It requires the stopped, explicitly released predecessor at the exact
seeded revision and an explicitly unowned prepared receiver. It first CAS
commits a v2 predecessor checkpoint excluding the node name, then CAS
commits a v2 receiver checkpoint scoped to the same node UID and Lease
incarnations. A failed second CAS leaves the cohort withdrawn, not dual
owned; the exact same operation can resume it. If the receiver never
gained ownership, `cancel-prepared-log-checkpoint-receiver` with the same
arguments first permanently retires the reservation, then restores the
predecessor's selection without rewinding unrelated sources. Both
collectors must be stopped for cancellation, and a retry must use the same
identities. The receiver checks both
the current node UID and the exclusion again before opening log files.
The dedicated node-only collector also refuses legacy or incumbent
checkpoints, even if it has been configured to mount one by mistake.
Requires a node-only collector with durable spool writes enabled, separate
retained volumes, and narrow read access to the node and predecessor Lease.
The legacy payload limit is unchanged; the disk-only v2 format leaves
additional bounded room for ownership metadata.

For an explicit namespace receiver, pass the same final argument
`--namespaces=fg-example,fugue-system` to every applicable stage, courier,
import, withdrawal, grant, cancellation and handback command. The list must
be exact, sorted, distinct and bounded to 32 namespaces. This selects the
disk-only v3 authority format. The predecessor excludes only the exact
namespace names on the bound node; new and unrelated namespaces remain on
the incumbent. The receiver rejects both narrower and broader configuration
and any additional label selector. A v2 whole-node grant is not valid for an
explicit receiver. Have the v3 reader enabled on both sides and retain a
v3-capable recovery image before allowing a v3 handoff. Check namespace-local
LIST/WATCH grants, delivery receipts and fallback coverage before granting.

Do not invoke activation until the declarative rollout can preserve the
retained buffers, recover a failed second CAS and verify delivered coverage
on the selected node. A v1 telemetry image cannot read v2 and must not be
used as a rollback after activation. Do not clear the exclusion to roll
back: the receiver may already have advanced the cursor. Any return of the
cohort to the predecessor needs a fenced transfer of that latest progress.

The production `observability_configuration` lane can stage an unselected
receiver volume from `log-receiver-storage.json`. The lane verifies the exact
node UID, a non-default local StorageClass with the `Retain` policy, a
token-free mount probe, and the resulting volume's claim UID and node
affinity. It does not create a receiver Lease, a collector, or read logs.
The volume is not replicated across nodes and the local-path provisioner
does not enforce the declared PVC capacity as a filesystem quota. Leave
the journal's own byte cap enforced. A node outage therefore cannot be
recovered by substituting an empty claim. The isolated
`scripts/rehearse_log_checkpoint_retained_storage.sh` exercises node
placement, readback after Pod replacement, and volume retention after
test claim deletion without using production credentials.

A dedicated collector reports standby for the exact empty, explicitly
unowned receiver Lease reserved by the release lane. It does not renew
that Lease, open the log journal, list Pods, or read logs. An unmarked
or malformed Lease still reports an error rather than looking healthy.

Run a declared `log-receiver-baseline.json` before any grant for the
isolated canary namespace. It emits 16 synthetic Pod-UID-bound records
on the declared node and verifies delivery from the current collector
through Loki. It does not start a receiver or alter either Lease. Use
a fresh declared run number for a new cohort of markers. A passed
baseline proves delivery on the incumbent path only; the post-grant
check must separately verify receiver journal and backend receipts.

If `probeCRI: true` is declared, the lane then runs a tokenless, read-only
probe of the synthetic container's exact CRI directory, derived from its
Pod UID after the Job has stopped. The probe has no network access and
cannot see the node's other log directories. This independently checks that
the scoped host mount can read the same 16 records; it does not activate
the dedicated receiver or establish delivery coverage after a handoff.

Before withdrawing a cohort, the hybrid incumbent can also be rolled to
drain-only with its original claim, directory and log scope. This stops new
Kubernetes and CRI reads while the retained journal empties. Confirm acquired
ownership and zero pending batches before taking the explicit release and
staging a seed. A predecessor with a journal uses
`stage-drained-log-checkpoint-cohort-seed` with the same binding arguments and
the original journal directory and byte limit. It checks the retained
journal under its exclusive lock and rejects a missing, busy, or nonempty
journal; it does not trust an idle gauge alone. Do not leave the incumbent in
drain-only to claim availability
of its other cohorts; restart normal collection after the withdrawal or
resume it on a verified pre-grant cancellation.

For a handback after a grant, first roll the receiver to
`FUGUE_TELEMETRY_LOG_SPOOL_DRAIN_ONLY=true` with
`FUGUE_TELEMETRY_LOG_SPOOL_WRITE=false`. Its Lease remains renewed and the
original journal drains, but discovery and new payload reads stop. Do not
infer delivery until its acquired-spool gauge is one, pending batches are
zero and exporter receipt counters confirm the drain. An absent journal
is an error, never an empty replacement. Shut the collector down and
confirm an explicitly released Lease before the maintenance handback.
The rollback path is
`retire-log-checkpoint-receiver PREDECESSOR_LEASE RECEIVER_LEASE_UID
RECEIVER_RELEASED_RESOURCE_VERSION RECEIVER_POINTER NODE_NAME NODE_UID`
on the receiver's original volume, then
`restore-log-checkpoint-cohort RECEIVER_LEASE SEED_DIRECTORY
RECEIVER_LEASE_UID RECEIVER_RELEASED_RESOURCE_VERSION RECEIVER_POINTER
NODE_NAME NODE_UID` on the predecessor volume. The first job must use the
same journal mount and bound as the receiver. It takes the journal lock,
rejects a missing or nonempty journal, saves the final capsule privately
and retires the exact receiver Lease before the predecessor can resume.
Keep the receiver and predecessor stopped at their respective CAS stages.
An interrupted predecessor CAS leaves the cohort excluded until the same
retirement capsule is imported. Neither command authorizes a different
node incarnation or Lease. The restore preserves the other cohorts and
merges cursor state conservatively: where the source identity cannot be
attributed and the frontiers disagree, it replays from the earlier
inclusive position and exposes any unproved retention interval. It is not
an exactly-once transfer. Do not switch to an image unable to read v2.

For a single-node canary on the incumbent collector's host,
`FUGUE_TELEMETRY_LOG_OTHER_NODES_VIA_API=true` retains the full inventory,
ownership Lease and checkpoint volume. Only payloads for the exact mounted
node switch to the local CRI reader; other nodes keep the legacy route.
A failed local read never falls back through the API. Verify legacy/current
and rotated records, exporter receipts, and the unchanged remote sources
before advancing. This mode does not isolate metadata discovery or provide
durable buffering beyond CRI retention.

A collector can mount the durable buffer in a private subdirectory of its
retained checkpoint claim with `FUGUE_TELEMETRY_LOG_SPOOL_DIRECTORY` and an
explicit byte limit `FUGUE_TELEMETRY_LOG_SPOOL_MAX_BYTES`. Roll out with
`FUGUE_TELEMETRY_LOG_SPOOL_WRITE=false` first: it validates and can drain
the buffer but doesn't route new records to it. Only the collector holding
the checkpoint Lease opens the single-writer journal. Before selecting
writes, confirm the spool-acquired metric and current checkpoint saves.
Allow capacity for claim metadata and checkpoint slots beyond the byte cap.

With writes selected, local plain and structured log events that fit a
batch may advance their source checkpoint after their sanitized event is
committed to the retained journal. A separate worker drains confirmed
batches in FIFO order. Loss of a backend acknowledgement can replay the
batch; full storage leaves the source position replayable. Non-log events
and oversized records retain the previous end-to-end cursor path. Disable
writes to drain on rollback; keep the claim mounted and do not return to an
image without a spool reader until the pending batch count is zero.
This mode is for the single-node cohort, not a full-cluster handoff.
`fugue_telemetry_pipeline_node_log_spool_persisted_lines_total` counts
newly journaled records; `fugue_telemetry_pipeline_node_log_spool_confirmed_lines_total`
counts backend-confirmed records after durable removal. Confirmed records can
come from a predecessor's journal; compare counter increases and pending bytes
rather than equating the two counters after a rollout.
The old collector releases the journal lock when it observes a changed
ownership Lease or renewal has expired while it cannot prove ownership.
Pending records stay on disk for its successor. An export already started by
the predecessor can still be replayed, but its late acknowledgement cannot
remove a batch from the successor's journal.

The cursor gap counter counts a continuous retention overrun once per
source until collection catches up. The source diagnostic keeps the first
unproven timestamp and extends the interval while the retention floor moves.
This does not recover records outside retention or change the checkpoint
format. A restarted collector can report an unresolved interval again.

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

The Linux `fugue-node-file` entrypoint is a read-only release prerequisite.
It binds to a private address and verifies the API peer's exact mTLS SAN,
an expiring operation-specific grant, and an exact live enrollment ConfigMap
UID. It checks the current CSI attachment and container before pinning a
mount and rechecks them around the pin. The endpoint supports single-level
listing and bounded reads only. The API issues grants only when the
platform supplies an explicit read projection. Building either artifact
does not configure the projection or deploy the node service. Do not select
the data path for production applications until a synthetic
ReadWriteOncePod volume proves the actual data path, policy withdrawal and
container replacement with only exact-name Kubernetes GET authorization.
Mutations additionally require a staging directory inaccessible to the
workload on the same filesystem; the read resolver grants no such capability.

The declarative PostgreSQL synthetic check uses an explicit run and two
internal Node UIDs. It runs the identical direct sender and receiver used
by the Controller against a stopped, synthetic PostgreSQL directory. It
creates no CNPG cluster or Service, and shares no tenant volumes, runtime or
credentials. It checks the stream receipt, persisted files, database system
identity and 1,000 committed rows reopened from a new 512 MiB local CSI
claim, then verifies cleanup of the exact test namespace and provisioned
volume. This tests the live inter-node and storage data path, not the
application cutover or fencing of an existing tenant cluster.

When a push declares both a cold-copy check and a Controller release, the
Controller waits for that production synthetic check to pass before rollout.
The sender can wait briefly for the source-to-receiver TCP path to converge
after the local readiness probe succeeds. It retries only socket connection
failures, before TLS, the one-time credential, or archive bytes; a failed or
ambiguous transfer itself is never replayed by the sender. Cleanup also checks
reclamation of the bound test volume when the transfer fails.

### Direct etcd and control-node pressure metrics

`Dockerfile.etcd-metrics-relay` builds a read-only relay for the existing
loopback etcd metrics listener. It uses neither kubeconfig nor etcd
credentials. The relay serves only `GET /metrics` (etcd) and
`GET /host-metrics` (Linux pressure), on an explicit private address with
TLS 1.3 and an exact authenticated scraper DNS SAN. Keep the two scrape
jobs separate: a hung etcd request must not hide host pressure.

`--projected-tls-dir` reads the cert, key, and client CA from a single
atomic Secret generation. Expired or revoked credentials must not be
accepted after rotation. Keep the scraper and serving keys separate and
do not reuse Kubernetes or etcd client CAs. Do not expose a public listener.

`scripts/rehearse_etcd_direct_scrape.sh` accepts only a labelled, isolated,
port-unpublished K3s Docker fixture. It checks both paths against the real
embedded etcd and blocks the fixture scraper's API access for 60 seconds.
Before production selection, provision a management route and dedicated
credentials, add independent static scrape targets, and compare fresh
WAL fsync, backend commit, leader, and pressure samples to the existing
monitoring. Verify each enrolled node and keep existing proxy scrapes
until comparison succeeds. The relay alone does not migrate kubelet or
cAdvisor or change production Prometheus configuration.

The separate `deploy/helm/fugue-direct-observation` chart is disabled by
default and does not install or replace the existing Prometheus workload.
Its relay binds a single private IP on the declared etcd node. A Prometheus
Agent on a different node uses static targets, two independent scrape jobs,
and mTLS; it has no API credential or public listener. It forwards only
the allowlisted etcd/pressure metrics and scrape health to the existing
private remote-write receiver. Distinct job labels keep legacy targets
and alerts unchanged while comparing coverage. The Agent's bounded local
WAL is temporary and is not evidence of durable remote-write delivery.

For rollout, bind the node identities and private route, verified image
digests, the live receiver ClusterIP, and separately projected leaf keys
before enabling the chart in the production release path. Verify that the
receiver is private and that it holds fresh samples from both canary jobs
while the old targets stay active. The relay and scraper need coordinated
trust rotation with an overlap window; do not reuse the API's trust roots.
An API outage is not the same as a failure of the inter-node network or
the remote-write receiver. The latter remains a separate availability
dependency even after direct scrape is enabled.

### Control-node kubelet and cAdvisor comparison

An opt-in relay can also read the local kubelet's two fixed metrics endpoints
over loopback HTTPS, verifying the serving CA and loopback IP SAN. It projects
a dedicated short-lived ServiceAccount credential whose only grant is
`get` on the declared node's `nodes/metrics` subresource. The scraper
receives neither the credential nor a kubelet endpoint. Payloads travel over
the existing private mTLS route; each new scrape has its own bound and job
label, and neither uses `nodes/proxy` or falls back to it. The existing
kubelet and cAdvisor jobs remain in use until coverage is verified.

For managed Edge nodes, a worker comparison must explicitly declare the Edge
group, workload class, and owning tenant as well as the node identity. The
verifier requires an owned, ready Edge in that declared group without an
internal placement label and with exactly the matching blocking tenant taint.
Only the relay tolerates that exact taint and selects the same tenant label;
the verifier rechecks both node identities after receiving fresh samples.
The relay still binds only the node's private CNI bridge, and the scraper
remains on the internal pool. No Edge placement or public listener changes
are part of the comparison.

Kubelet authentication and authorization are still Kubernetes webhooks,
with bounded local positive caches. The disposable
`scripts/rehearse_kubelet_direct_metrics.sh token` fixture distinguishes warm
scrapes from cold and expired authorization under an API partition. This is
not an offline guarantee across arbitrary partition timing, token rotations,
or kubelet restarts. The independent etcd and host-pressure jobs do not
require those authorization webhooks.

A worker-only comparison can set `fullWorkerKubeletMetrics` on its scraper
to remove the kubelet metric-name filter, leaving cAdvisor filtering,
network confinement, and scrape limits intact. It must deliver a fresh
previously filtered metric before the comparison is accepted. That receipt
does not establish full label-set parity, authorize retiring any proxy
target, or apply to K3s server nodes, where the default sample budget is
insufficient for the aggregated control-plane families.

The declarative Prometheus policy can retire cAdvisor proxy scrapes for an
explicit node-name/UID cohort without touching the kubelet job or other
nodes. The preflight requires a fresh authenticated direct scrape and compares
the full recent series label sets, ignoring only job and transport labels.
For a newly selected node it also requires at least nine direct observations
in the last ten minutes, with no recorded failures. A single successful
scrape is not evidence of a stable replacement.
The postcheck inspects actual active proxy targets and direct samples, not Pod
readiness or cached time series alone. A failed verification restores the
previous ConfigMap only if its UID, contents and resource version allow an
exact rollback. To reverse an accepted cutover, remove the node from
`cadvisorDirectNodes` and push the policy to `main`; verify the proxy target
reappears. Consumers filtering the old cAdvisor job must include the direct
job as well. Do not use this policy to retire the kubelet proxy: K3s can
expose API Server, scheduler and controller metrics on that legacy endpoint
which are outside the direct kubelet allowlist.
