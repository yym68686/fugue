# Domain ownership and verification rollout

The deployment stays a modular monolith by default. A Go package boundary does
not authorize another writer, add a release lane, or prove fault isolation.

## Ownership

| Domain | Command ownership | Persistence boundary | Verification |
| --- | --- | --- | --- |
| Cluster node inventory | The API-private inventory module owns the snapshot, freshness limits, coalesced refresh, background warmer lifecycle, and tenant shared-pool projection. HTTP assembles the Kubernetes fetch and reconciliation adapters. | Background refresh publishes only after machine and node policy reconciliation. The cache detaches nested observation data both at publication and at read, so neither a producer nor a consumer can mutate a cached snapshot. The tenant projection takes only display fields. Machine and node policy commands own their writes. | Domain tests cover stale reads, publication ordering, detached snapshots, cancellation, and the shared projection. API tests cover nested observations, Kubernetes fetching and reconciliation against PostgreSQL. |
| Cluster node scheduling policy | The API-private policy module owns the runtime and machine label and taint patches, placement during kubelet outages, and drift decisions. The machine policy and join labels come from the shared node placement rules. | The policy module receives only observed labels, conditions and taints. HTTP authorizes commands and applies the returned patch through the Kubernetes client. | Domain tests cover disk pressure, dedicated taints, retained data-plane placement, removed roles and unmanaged labels. API tests exercise the HTTP and live-patch adapters. |
| Application observability diagnosis | The API-private diagnosis module owns the interpretation of aggregate, request, span, peer and recent event evidence, including precedence and confidence. HTTP authorizes the read, supplies the query transport and selects the aggregate or fallback view. | The diagnosis consumes query results without a database or writer. It cannot change workloads, traffic or telemetry retention. | Domain tests verify edge errors, peer and span precedence, streaming vs. buffered responses, and deployment evidence. HTTP tests verify the response contract and the aggregate-to-fallback path. |
| Managed shared runtime locations | The API-private module owns full inventory selection and deduplication. The Controller-private placement module resolves PostgreSQL placement and can request a write for one observed location. | The private runtime repository owns writes to runtime rows and access grants. It retains the base-row lock for both location commands. Only a full inventory can mark a referenced location offline or delete an unreferenced location and its grants. | Independent tests cover default selection, placement and concurrent retries. PostgreSQL verifies that observing one location preserves all other targets and that a full inventory can retire missing targets. The source guard checks write SQL and callers of both commands. |
| Billing workload holds | The Controller-private sweep owns tenant enrollment, read-only preview, settlement order and reconciliation deadlines. The API requests resume with the authorized actor. Controller supplies observed nodes and quiescence. | The private PostgreSQL repository owns pause creation, reconciliation and resume. Each command locks the billing ledger before the hold episode and checks its evidence in the same transaction as the write. Resume checks balance, verified shutdown and caller scope. | Domain tests cover enrollment, preview-only tenants, ambiguous observations and existing holds. A source test checks episode write ownership. PostgreSQL verifies rollback on observation failure and rejects stale reconciliation after resume. |
| Application hostname and DNS | The API-private DNS domain evaluates current external and hosted records, owns DNS relationship updates, and refreshes pending verification. HTTP keeps authorization, error mapping, and audit. | The private hostname repository owns claim and release SQL, holds the app row during tenant and route ownership checks, and uses the existing application deletion transaction for claim and certificate cleanup. | Domain tests exercise matching DNS evidence, tenant zone boundaries, refresh timing, and transaction rollback. PostgreSQL tests exercise verified claims, route conflicts, certificate cleanup, and the API contract. |
| Application origin proxy | The API-private proxy owns route and service host caches, request identity, upstream transport and retry, and proxy observations. API supplies managed status and route admission. | The proxy resolves routes through a read-only callback. The key map, refresh slots, and locks belong to the response cache package. | Domain tests exercise successful WebSocket upgrades, tracing, connection reuse, safe retry, route cache keys, and DNS fallback. API tests cover custom domain routing and real application state. |
| Managed application observation | The API-private observation domain owns the app and inventory caches, freshness and publication gates, refresh coalescing, and list backoff. API supplies reads and publishes observations. | Cache writes copy the incoming data. Snapshot lookups detach returned evidence and managed objects. Cluster-identified observation and inventory-only reads have distinct refresh paths. | Domain tests cover detached state, monotonic sequencing, publication and backoff. API tests cover Kubernetes pagination, incomplete evidence, singleflight and durable-state fallback. |
| Project routes | The route domain compiles route tables and matches requests. The API-private editor plans and checks changes to a project's host routes. | The private repository owns the route table SQL. Host edits lock the project and compare the previous plan before committing the replacement. | Domain tests cover hostname, method and path matching. PostgreSQL tests verify that concurrent plans serialize and stale plans cannot overwrite current routes. |
| API key administration | The API-private module owns administrative commands and public metadata. Controller receives an active platform administrator check for migration. | The private repository owns key persistence and status transitions. Workspace authentication uses the repository in the same transaction as the workspace authorization check. Public metadata excludes the stored hash. | Domain and PostgreSQL tests exercise credential creation, disabling, scoped migration authority, and the restriction on direct table access. |
| Hosted DNS capture | The hosted paths domain owns coalescing, backoff, and snapshots of the cursor and discovery hints. API supplies the selected read and write capabilities. | Discovery snapshots preserve predecessor and signature checks and return detached data. Existing Store adapters retain the capture writes. | Domain tests cover cancellation, coalescing, stale lineage and detached snapshots. API tests cover the hosted DNS consumer contracts. |
| PostgreSQL startup | The startup domain owns the timeout, advisory lock, transaction, and transient retry. Store orders the repairs. The app status, runtime metadata, and managed PostgreSQL packages own their respective startup SQL. | Each repair uses the transaction supplied by startup. A transient failure rolls back the full attempt before retrying. | Independent tests cover failed imports, runtime metadata and rollback, managed database names, and whole-transaction retry. The disposable PostgreSQL gate also exercises the assembled Store startup. |
| Backup inventory and usage | The backup domain owns inventory scheduling, pagination, physical reconciliation, directly owned object keys, and the tenant usage cache and locks. API authorizes reads and supplies the inventory read port. The worker binary builds without the API, Controller, or Store root package. The CLI depends only on the wire contract. | The dedicated worker login commits the cursor and pages under the worker fence. The shared Store supplies API checkpoint reads. The generic checkpoint writer cannot change an inventory checkpoint or its owner. | Domain tests cover old checkpoint resumption, page integrity, object ownership, tenant cache isolation, and the worker build boundary. PostgreSQL tests verify that both checkpoint formats preserve the cursor when the owner changes and that an open page blocks an owner transfer. |
| Backup execution | The engine owns schedule decisions, target resolution, claims and heartbeats through its ports, uploads, and cleanup sequencing. The application database domain supplies pure managed PostgreSQL spec selection and defaults. | The restricted PostgreSQL repository owns execution, cleanup and maintenance. Backup row decoding, manifest preparation and the session lock have shared implementations with the legacy writers. The entrypoint composes the existing query diagnostics and control-plane export checks. | The engine, row and schedule tests run without the Store root. A dependency guard rejects an engine dependency on persistence implementations. Disposable PostgreSQL verifies the real login, effective privileges, lease checks, workspace snapshots and maintenance session fences. |
| Application image tracking | HTTP handles authorization, status translation, sanitization and audit. The image-tracking domain handles interactive commands, diagnosis and the Controller's leader-scoped polling, retry and metrics. The Controller still executes queued operations. | Store assembles the private PostgreSQL tracking repository. Configuration upsert/check retention keep their original SQL transactions; successful deployment joins the caller's existing transaction and deletions use foreign-key cascades. Evidence consumers receive a read-only view. | The image-tracking domain and repository run without importing the three composition roots. Root contract tests still exercise HTTP, authorization, leadership, and existing storage wiring. |
| Application operations | The queue owns lane selection, claim order, dependency checks, retry delays, deletion precedence and the local claim/recovery reservation. Controller opens its existing leader scope and runs the operation. The operation view owns tenant/project read policy and projections; HTTP still owns request and response contracts. | Store exposes a separate read-only view and a queue transition port. The first-execution projection reads only its original release-step snapshot. Store applies queue writes through PostgreSQL transactions; the local reservation and response timestamps are not Store fences. | Queue and operation view logic runs without API, Controller or Store; queue integration tests also run against the real Store port. Root contract tests still exercise HTTP authorization, cancellation and stale execution behavior. |
| Registry maintenance import guard | The maintenance command reads only the import queue. The zero-count gate does not decode operation payloads; the diagnostic JSON path shares the queue row codec and its legacy payload normalization. | A bounded read-only transaction replaces full Store startup. The chart treats a failed read or malformed count as a reason to skip cleanup. The CronJob database credential is unchanged; this is not a production credential cutover. | PostgreSQL tests cover transaction mode, import states, legacy JSON and malformed payloads. Chart tests execute the rendered shell gate; both Controller image architectures verify source ownership without linking the Store root. |
| Application mail | The mail domain owns the provider protocol, DNS observations, reconciliation scheduling, lease decisions and process-local metrics. API authorizes user intent and receives the intent port. Controller starts the scheduler in its existing leader scope with the executor port. | The private PostgreSQL repository owns policy, bindings, generations and provider DNS. The current reconciliation lease authorizes provider observation writes. The route reader uses the existing repeatable-read transaction. | Domain tests run independently of API, Controller and root Store. The source guard checks SQL write ownership and executor acquisition. Disposable PostgreSQL covers binding CAS, old-writer fences, generation enqueue, lease recovery and DNS replay. API and Store keep the HTTP and route snapshot contract tests. |
| Node host policy (installer side) | The host policy module owns the Journald and ZRAM shell fragments; API embeds them in the existing updater and join contracts. | Host-side staging, verification and rollback remain in the original shell transaction. No Controller desired-state or Store mutation was moved by this extraction. | Shell behavior is verified from the host policy package; a small API contract test proves the installer renders the exact payload. |
| LocalPV boot unit | The LocalPV host module owns the renderer and reconciliation fragment used by the standalone preparation script and the node updater. API retains the HTTP and assembled updater contracts. | Host image, loop device and unit changes still use the existing ordering and unit lock. The relocation does not change the generated updater or advance the node updater version. | Renderer and installer tests run outside API. API retains an embedding contract; prepush reruns host checks uncached for external script and Python inputs. Runtime renderer changes still require a node updater version bump. |
| LocalPV inventory | The inventory domain owns report eligibility and ordering, preparation of authenticated reports and the evidence-based retirement verdict. Controller leads scheduling; API retains authentication and the Kubernetes observation adapter. | The authenticated API command can replace one inventory snapshot through the private PostgreSQL repository. The repository owns normalization, the existing row lock and the snapshot transaction. Other production consumers read through a filtered query. Store exposes only report and protocol-upgrade tasks for the automatic actor; both keep the existing task insertion and deduplication. | Domain tests cover capability filtering, retry ordering, cancellation and decommission rules. Repository tests use disposable PostgreSQL to verify replacement, unknown bindings and filter order. A source guard restricts acquisition of the write commands and access to the snapshot table; API and Controller keep their integration tests. |
| Managed PostgreSQL image migration | API authorizes, previews and submits the command; the image migration module owns the stated plan, durable witness, execution order, and settlement decision. Controller binds the module to one already claimed operation and provides Kubernetes and SQL observations and guarded mutations. | Store keeps admission, binding locks and the PostgreSQL completion transaction. Completion uses the domain's evidence check to update the backing service. | Domain tests verify loss of the PATCH response and operation ownership without importing Controller or Store. API, Controller and Store retain their HTTP, live-platform and transaction contract tests. |
| Managed PostgreSQL transition evidence | Controller schedules the operation and opens the existing Kubernetes and operation adapters. Its private SQL witness module owns replication LSN comparison, endpoint and write-mode validation, and primary continuity evidence. | The witness uses bounded read-only observations. Controller retains the existing operation writes, cutover ordering and rollback guards. | The module verifies the SQL session evidence and connection target independently. Controller integration tests cover primary endpoint propagation, resize and replica retirement. |
| Registry-backed image storage billing | One domain owns registry measurement, deduplication and the API's per-tenant refresh scheduling. API and Controller keep their respective triggers and provide registry adapters. | The Store port is bound to one tenant, exposes the two inventory reads, and commits only measured image storage through the existing accrual transaction. It cannot change balances, caps, or operations. | Domain tests exercise measurement, failure handling and coalescing. An HTTP contract covers scheduled storage updates and Store tests cover ledger accrual. |
| Application release retirement | The retirement domain owns bounded per-app scheduling, cursor and retry state. Controller owns the leader lifecycle, verifies live traffic, runtime and workload evidence, and invokes guarded writes. | A tenant/app-scoped port serves the retirement projection and guarded writes. Store revalidates the same snapshots and keeps the retirement and historical binding changes in the existing transaction. | Domain tests independently verify fairness, exclusion, retry isolation and worker cancellation. A source audit limits acquisition of the write port to the Controller adapters. Controller and Store verify runtime evidence, tenant/app scope and concurrent transitions. |
| Application image registry and usage snapshots | The image domain owns registry transport, manifest traversal, blob accounting, distributed measurement and reference indexes, inspection cache and visibility-scoped snapshot refresh. HTTP authorizes and supplies read adapters. Controller maintenance verifies the current reference before deletion. | Registry deletion requires the observed digest. HTTP invalidates its observation after deletion or a confirmed absence. Usage snapshots detach their values and discard stale background observations. | Domain tests exercise registry behavior, scope, generation coherence and measurement conflicts. API tests cover first load, stale responses and tenant-specific observations. |
| Node image-cache inventory and prune evidence | The inventory domain binds each report to the authenticated updater and determines snapshot completeness and usable evidence. HTTP authenticates the updater and interactive commands; Controller coordinates scheduled pruning. | The private repository owns node locks, batched manifest replacement, complete-snapshot absence marking and prune-plan projection. Node task history remains owned by the task store. | Domain tests cover report identity, chunk compatibility and incomplete graph evidence. PostgreSQL tests cover duplicate manifests and rollback after a later batch fails. A source guard restricts use of the writer methods, the private repository and its tables. |
| Public Front and client probe admission | The observation domains own per-edge request spacing, per-observer probe cooldown, and the proof requirements for choosing probe targets. API owns authentication, route and Kubernetes I/O, and the wire response. | The domain budgets own their local locks and reservation maps. They do not change the route, persist evidence, or add a new writer. | Independent tests cover contention, capacity, release of expired entries, cancellation, and foreign or unavailable proof. API retains its authorization and delivery contracts. |
| Edge route observation state | The API-private route observation package owns decision/intent deduplication and the fixed-label heartbeat, inventory fallback and publication timeout counters. API records diagnostics at the existing authenticated and publication boundaries. | Only diagnostic commands and metric rendering are exported; the package cannot change route intent, serving state or LKG. Its locks, bounded cache and counters are private. | Independent tests pin cache identity, capacity, concurrent deduplication and the metric series; API tests retain fail-closed authority selection and persistence for degraded routes. |
| Edge rollout publication evidence | The Controller-private evidence module owns the required membership set, publication ordering, traffic proof and polling. Controller decides whether to proceed, hold or retire a release. | Evidence receives read-only node, membership and traffic ports. The Controller supplies the existing read limiter and retains guarded release/retirement writes; a pending publication is not proof of readiness. | Domain tests pin expiry, publication catch-up, a changed inventory, a pending publication and cancellation. Controller tests retain the retirement read limit and verify the actual PostgreSQL projection. |
| Signed DNS policy observation | The API-private monitor owns the polling loop, strict policy evaluation, counters and reporting state. API supplies the current verified policy read and existing lock adapter. | The monitor receives a policy reader and a callback-scoped advisory lock. It has no artifact publisher or routing writer. | Domain tests exercise lock contention, malformed policy, cancellation and metrics. API tests retain signed LKG and no-publication evidence. The historical publisher's metrics and locks belong to the migration fixture. |
| Managed rollout capacity admission | The Controller-private capacity module serializes local access for equivalent scheduling constraints. Controller coordinates admission, handoff and worker lifecycle. | A local slot hands off only after Controller confirms the new cohort is present in fresh Kubernetes inventory. No Store or release state is written by the slot. | Domain tests verify canonical slot identity, contention, cancellation and idempotent release. Controller integration covers capacity accounting and terminating Pods. |
| Release Pod drain observation | The Controller-private module owns the transport, receipt validation, diagnostic history and its lock. Controller supplies the verified Pod identity and decides whether rollout can proceed. | The module performs a read-only GET and validates the Pod, application ports and nonce. The administrator-local observation snapshot copies its history. | Independent tests cover request failure redaction, bounded retention, proxy fallback and invalid receipts. Controller integration tests cover safe rollout and retirement decisions. |
| Kubernetes workload client sessions | The Controller-private module owns its namespaced client cache and publication lock. Controller supplies client construction and selects the namespace. Leader election and cluster-wide runtime status retain their separately constructed clients. | No database writes or Kubernetes permissions are changed. One cached client per namespace is reused; a failed or slower construction does not replace it. | Domain tests cover namespace separation, retry after construction failure and concurrent cache publication. Controller retains API transport and workload integration tests. |
| Application operation worker lifecycle | The Controller-private module owns lane wakeups, bounded or unbounded dispatch, and cancellation and joining of operations and their post-operation maintenance. Controller chooses the lane sizes and supplies the claim and execution ports. | The worker manager has no Store. Existing queue claim and guarded execution ports remain the only writers; shutdown waits for operations already claimed during cancellation. | Domain tests cover coalescing, canceled claims and shutdown during an in-progress claim. Controller integration tests retain durable requeue and maintenance shutdown assertions. |
| Edge activation and readiness | The private activation domain owns activation and remediation rules, health observation and control patch semantics. The PostgreSQL repository owns the advisory locks and bounded cache of digest-verified node bodies. | Activation, remediation, heartbeat and instance control projection use the existing transactions. Route-policy clear obtains locked evidence inside its policy CAS, and the backup source retains its repeatable-read verification. | Independent tests verify exact identity, remediation fences, write ownership, body integrity and cache limits. Store integration tests cover concurrent replica writes, phase changes, rollback and consistent snapshots. |
| Storage audit status | The Store-private cache owns the last verified worker sample and refresh state. Store schedules the refresh and assembles the storage diagnostics. | The cache reads only the existing redacted PostgreSQL view and returns a detached copy of the observation. The storage audit Worker retains all writes. | Domain tests verify the view, snapshot isolation and last-good retention across errors. Store tests verify that the diagnostic reads only the Worker projection. |
| Storage policy activation | The Store-private policy module owns configuration parsing, activation state and its lock. It applies database-pool settings when a new base policy is valid. | Transactions consume typed settings and cannot edit the policy. Missing or invalid activation disables its writer and leaves existing formats readable. The base policy retains its last valid value. | Independent tests cover reload, strict parsing, independent activation, and block profiles. Store tests exercise these policies with the existing PostgreSQL transactions and old readers. |
| Builder admission | The domain owns build input identity, bounded memory history, permanent-failure reuse, OOM evidence and admission decisions. Controller supplies app-scoped evidence and coordinates build placement and source-sync status. | Only the Controller composition adapter acquires the builder checkpoint writer. The generic writer rejects the three historical namespaces, and there is no public generic page writer. The scoped adapter uses the original keys, PostgreSQL transaction and replica lock. | Domain tests run without API, Controller or Store. Store verifies namespace isolation; Controller integration verifies restart, concurrency, contention and old evidence replay. |
| Runtime OOM right-sizing | The domain owns the periodic pass, workload-event interpretation, local claims, tenant commitment projection and growth decisions. API adapts the namespace-scoped Kubernetes observer and assembles the command; Controller continues executing ordinary deploy operations. | The scoped admission command fixes the operation kind and system actor, and keeps the existing app-row lock and durable per-tenant event index. The generic operation writer cannot impersonate the OOM actor. | Domain tests cover event identity, growth, retry and claim expiry. API contracts exercise observer lifecycle, cap checks and durable cross-replica deduplication. |

The API-private producer observer owns process identity, bounded manager and
worker lifetimes, input counters and synchronized snapshots. API still
assembles the private Unix provider, joins background work and attaches the
existing enrollment observation. The independent observer tests cover
cancellation, overflow and detached snapshots; API tests cover real capture,
enrollment and leader coordination.

The Controller-private leadership status owns the lease and active-loop
snapshot. Controller supplies lease changes and loop entry and exit; metrics
and the migration ledger read the same synchronized state. The independent
test covers the transition back to standby and retention of the last start.

The API-private node installer package owns the updater script, embedded K3s
upgrade and LocalPV helpers, and their host execution tests. API supplies the
public origin and the shared discovery and resource-policy libraries. The
template and moved executable inputs retain their original bytes, and API
tests cover delivery and integration with the join installer.

The API-private node diagnosis package owns bounded host evidence collection
and interpretation. API authorizes each read, selects the Kubernetes janitor
and supplies the execution port. Independent tests exercise the same host
scripts and parsers. The API-private runtime preview package owns compaction
of exported evidence. Its tests pin the bounded representation, the replay
digest and the rejection of malformed evidence. API tests retain the public
response shape and authorization contract.

The API-private volume usage package owns claim classification, host probe
selection and interpretation, and its synchronized policy cache. API adapts
managed Pod observations and Kubernetes transport, then consumes a read-only
per-claim policy. Unclassified volumes fail closed and shared filesystem
statistics cannot become per-claim usage. Domain tests exercise the cache and
measurement rules independently; API tests cover janitor wiring and the usage
overlay.

The database image migration domain owns the SQL cutover observation window
and first recovery evidence. Controller verifies the stable Service identity,
provides a bounded read-only SQL probe, and writes evidence for the already
claimed operation. Stopping the sampler cancels and joins any in-flight
baseline before the one settlement record is written.

The API-private edge credential package owns authorization, group scope and
fixed-label counters. API supplies HTTP credentials and translates storage
errors. The Store-private credential query returns only the bound edge ID and
group. The scoped identity can be read by its consumers only after the
credential resolves. Tests cover scope restrictions and fail-closed lookup,
with PostgreSQL-backed HTTP coverage for edge and DNS requests.

The API-private network witness observer owns slot limits, route rotation,
probe execution and validation against exact route proof. The Store-private
edge network repository owns sample and witness ingestion, passive queries and
client measurement reports. Retention admission joins the original ingestion
transaction. The worker still owns deletion after the durable transfer.
Repository tests cover batch rollback and read limits. A source test limits
access to the write ports and table, and a heartbeat test rejects forged
independent witnesses.

Release traffic planning operates on policy and observed releases. It has no
Store dependency. API supplies those inputs, and Edge compares the same
legacy plan with compiled weights, sticky partitions and an actual proxy
response. The comparison has no indirect dependency on Store or release
commands. Pure tests cover fallback to the stable release when the candidate
cannot serve.

The Store-private edge quality repository owns performance sample access,
rollup snapshots, and the writer lock and watermark transaction. A generic
checkpoint write cannot change the rollup owner. A rollup session cannot
commit aggregates, retention, or watermarks without acquiring the writer
fence in that transaction. Only observation rollups, progress, and retention
are exposed to the worker, which connects under its restricted database role.
The builder depends on the rollup transaction contract. Retention admission
for API sampling stays in the original read-committed transaction. PostgreSQL
tests cover denied writes, weighted percentiles, and rollback when a
watermark write fails.

On November 29, 2026 a local PostgreSQL 14.18 rehearsal ran the Worker
rebuilt from deployed source `fc5cfcf50`, then the scoped candidate `ec81e2e68`,
then the prior binary again. The committed five-minute watermarks advanced
from 18:55 to 19:00 to 19:05 UTC. Disabling the Worker login returned readiness
503 and liveness 200 while the separate application reader and its application
row remained available and unchanged. The prior binary became ready 0.373
seconds after the outage was detected and committed the next window under the
same writer fence. This rehearsal has a disposable database and scope limited
to the rollup task. Production canary, retention and rollback evidence are
tracked separately.

The Store-private application release repository owns release, workload-binding
and traffic-policy SQL. Completed deploys, recovery and retirement pass their
existing transaction into the repository, preserving their lock and commit
boundaries. Stable deploy settlement and storage normalization run in the
repository. API and Controller release commands depend on the release values
and storage outcome contracts. Promotion and abort serialize on the app row.
They read current release and traffic state before committing release changes
and routing weights together. An old abort cannot withdraw a different canary
or mark the current stable release failed. Ordinary traffic edits preserve
metadata for unchanged intent, and automatic deploy events retain their event
time.
Route compilation reads minimal release evidence from the original
repeatable-read snapshot. Interactive release gates select and interpret
request facts in the release domain. API supplies the query transport.
PostgreSQL fixtures verify the projections and the lifecycle fences. A source
test excludes direct table access from other runtime modules.

The Controller-private release Secret module owns protection and restoration
of retained workload inputs. Its workload reader stays tenant scoped and its
Kubernetes port exposes only the reads and creates used in reconciliation.
The module checks the immutable release binding and the fresh workload before
creating a missing Secret. Controller still coordinates the prune pass.

The Store-private artifact content package owns immutable PostgreSQL content,
reference admission, bounded deduplication and its durable cursor, and the
decoded body cache, request sessions and alias hints. Publishing keeps the
artifact row and its immutable body in the original transaction. Compaction
uses the existing PostgreSQL lock and asks Store to verify the current
signature before making a reference. Only fresh bytes or a PostgreSQL digest
matching those bytes can select a cached body. Status, provenance and
authority still come from the original queries. The normal PostgreSQL CI
fixture exercises concurrent reuse, unchanged timestamps, corruption refusal,
and cache behavior across authority changes and deletion.

Application resource sizing owns recommendation sample selection, CPU/memory
policy, recent-target backoff and the periodic scan. The scan filters by
declared policy and runtime under the original PostgreSQL advisory lock. API
provides evidence adapters and issues commands; Controller still executes
them. Store rejects automatic sizing actors at generic enqueue paths and
preserves the existing app-lock and request-resize compare-and-swap contracts
on their dedicated paths. This does not change the production writer.

The Controller and API both evaluate `policy.Snapshot.Evaluate`. The queue
indexes the first pending request, any live worker or Agent and the latest
delete per app. A diagnostic expands individual blockers only when needed.
It evaluates visible work at one instant. A lane position counts eligible
requests in that scope. A retry deadline gives the earliest reconsideration
time. Neither predicts when a worker will start. A stale snapshot yields
`unknown`. Only `Queue.Claim` may choose work. PostgreSQL independently
rechecks the pending identity and wait under the row lock. Queue integration
tests drive the same path, including deletion and dependency failures.

Operation cancellation uses an actor-bound port for HTTP callers and a
deploy-only supersession port for Controller. PostgreSQL rechecks the
actor's tenant and project in the same transaction as cancellation and the
app status update. The cancellation domain verifies which operation states
can transition. The operation view owns audience-specific diagnostic
projections, evidence ranking and historical scheduling reconstruction.
API loads authorized evidence and serves the HTTP contract.

Queue supersession and force deletion compare the active snapshot under the
row lock. Progress, a new wait or an Agent reassignment invalidates that
snapshot. A managed executor can still finish its original attempt after
progress. A later claim, cancellation or terminal state ends that authority.
Test setup must take the claimed operation returned by `queuetest.MustStart`
before preparing a rollout. A pending operation has no execution authority.

The `controller_wait` JSON value is scoped to the operation status.
`operationread` decodes scheduling facts for pending or running work and
the failure code for a failed operation. Only legacy NULL waits use the old
compatibility reader. Historical failures without a code use the ordinary
retry budget and backoff. Changing the displayed failure cannot grant a
billing exception or shorten the delay. The code is internal to the worker
and is excluded from HTTP responses.

Migration admission, cancellation and failure commit the operation, app,
90-day archive and diagnostic copy together. Later runtime observations
still go to the independent archive first. App deletion cannot remove that
history. Cold migration waits for the source probe's explicit temporary exit
while fencing is pending. Only a successful probe with the required database
identity and stopped-writer evidence permits the transfer.

Define interruption semantics in `operationexecution.OnInterruption`. The
Controller uses the same rule for a worker interruption, startup and periodic
observation. API exposes the policy for a running managed attempt. The policy
alone grants no right to write. The Store rechecks the operation, app, tenant,
service and start time, preserving the distinction between retrying an
unacknowledged commit and taking ownership of another attempt.

| Decision | Next evidence or action |
| --- | --- |
| `blocked` | Missing identity or unknown operation requires investigation. |
| `observe` | Check the runtime before replaying a rebased deploy at startup. An uncertain journaled mutation keeps its interlock. |
| `resume` | Reserve the same attempt, recheck ownership and billing, and resume from durable evidence. |
| `requeue` | Return replayable work to the scheduler under the transaction guard. |
| `complete` / `fail` | A successful executor has already finalized its result. A conclusive failure still requires a guarded write. |

A PostgreSQL resize checkpoint binds one resource stage to its original
cluster, Pod and process. After a lost response, only the same database and
the recorded stage with exactly one generation advance prove acceptance.
An accepted stage waits for convergence before planning remaining steps.
The release reader obtains promoted traffic and release data in one
repeatable-read transaction. External traffic and old connections still need
independent observations.

Traffic initialization preserves a concurrently created policy. A PATCH
merges the supplied fields into the latest policy under the same app lock
as promotion, then checks release references against the tenant and app.
The promotion audit records both requested and selected weights. Neither
is a measurement of delivered traffic. The Controller renders its canonical
target before opening the baseline transaction. Store checks the running
attempt and recovery hold, then the release repository commits the stable
target, prior rollback targets and route together. A workload-bound stable
keeps its verified endpoint and identity. A failed traffic write rolls back
the release changes.

For an offline Edge change, `scripts/configure_edge_offline.py` invokes the
local Go preview with declarations, observations and a capture time on stdin.
The producer owns recovery digests, reset windows and evidence readiness.
Only publication validates the live configuration and signed parent.
The backup rollout uses separate before and after observations. For a
historical release, `fugue explain COMPONENT --repo OWNER/REPO --run RUN_ID`
reports the first unconfirmed stage. A stable Guardian record or direct
execution receipt can establish rollout. Consumer selection, dispatch or
withdrawal and retained connections require their own evidence.

Workspace backend migration uses a dedicated copy-and-cutover coordinator.
API authorizes the request and supplies object-storage and persistence ports.
The Store's private workspace transfer repository keeps scope, copy coverage,
transfer exclusion and backend compare-and-swap in one transaction. The
public transfer writer cannot complete, checkpoint or refresh a server-owned
migration; cancellation remains an authorized request. The protocol has
independent tests and PostgreSQL tests for atomic cutover and rollback.

Managed PostgreSQL placement has its own policy and unit tests. Store derives
placement and admits a recovery operation while holding the app row lock;
concurrent equivalent requests reuse the operation. API still authorizes and
Controller still coordinates Kubernetes changes. The database import Worker
builds with the connection contract, without the placement or Store packages.

The API capture observer and diagnostic receipt ledger own their private
workers, locks and snapshots. Controller release inventory is a read-only
view; its deployment policy cannot mutate Kubernetes through that view.
Store keeps SSH identity, compiler DNS indexes and foreground quality evidence
in private repositories. Only the scoped observation retention worker can
prune quality evidence after the durable ownership transfer.

Managed SSH coordination receives only its reconciliation and persistence
operations. The SSH domain owns revision, evidence, and retirement transition
rules. The private Store repository locks the app, current intent and control
row, persists immutable artifacts, and joins route publication in the original
transaction. This extraction neither changes the public activation contract nor
promotes another production writer.

The API's dynamic DNS quality domain owns route eligibility for observation,
bounded refresh scheduling, evidence expiry and restoration, and pending
producer plans. Publication receives detached evidence and revalidates it at
the existing publication boundary. Domain tests cover queue fairness and
cancellation, address-family selection, expiry, and caller mutation of evidence
and plans. API integration tests still exercise retained evidence against the
active routing policy and historical source.

These are migrated boundaries, not a claim that the remaining API, Controller
and Store files are composition-only. App release and reconciliation, billing,
edge/DNS publication and operations still include root-owned logic. Migrate
them by writer and transaction, keeping auth, fencing and billing behavior.

## Application lifecycle decisions

Use the operation ID, attempt start, desired revision and current physical
identities to reconstruct a rollout. The relevant transition determines which
owner can advance it.

| Observed condition | Owner and permitted action | What changes the result |
| --- | --- | --- |
| A retry deadline has not arrived, another operation owns the app, or recovery holds the attempt | `operationqueue` checks the turn across all lanes before reading project dependencies. No new attempt is created. | The original deadline, a released reservation or a changed operation snapshot. The store rechecks the write under lock. |
| A scheduled rollout cannot start | The controller tracks the scheduling or volume block by Pod UID and cause. A new Pod, recovery, missing evidence or a clock rewind resets the corresponding observation. | The same current Pod remains blocked for 30 seconds of scheduler evidence or two minutes of fresh attach or mount evidence. This fails the rollout attempt. It never authorizes a migration. |
| Container exit, termination or node loss | The workload controller may restart within the declared lifecycle. A disconnected node leaves execution unknown. | Proven termination and valid storage ownership allow an ordinary replacement within the declared replica count. Migration or failover requires an authorized destination and the applicable fencing evidence. With no safe target, stay blocked. |
| A candidate lacks traffic samples | `releaseflow.EvaluateCanary` owns probes, comparative gates and sample classification. Only a pure deficit may use another configured partial weight. | New samples and a passing final check. A query error, hard regression or failed probe cannot be overridden by a deficit. |
| A promoted version is serving while the predecessor drains | The same operation resumes from its candidate and promotion receipts. Handoff checks remain separate from pre-promotion quality checks. | Fresh serving, route, health, identity and natural drain evidence. Never infer drain from elapsed time or a lost reply. |
| Process interruption | `operationexecution.OnInterruption` distinguishes read-only observation, journal resume, eligible requeue and blocked attempts. | Verify the original identity, current policy and committed effects before continuing. Unknown ownership cannot complete an operation. |

`model.AppStorageOverlap` describes declared storage capability. The renderer
uses it for the same policy the controller checks at admission. The controller
still checks actual claims, node placement, access modes and attachments. A
same-node overlap does not allow an additional running replica beyond the
authorized rollout policy. Neither an attempted operation nor a queue record
establishes billable consumption.

Run the queue, storage and sample checks locally with
`go test ./internal/operationqueue/... ./internal/model ./internal/releaseflow`.
The PostgreSQL suite also covers recovery after promotion and the transition
from an inconclusive partial weight to the final gate.

## Who can decide and what can change the decision

| Decision | Rule owner and writer | Evidence that can advance it | Compatibility and removal |
| --- | --- | --- | --- |
| Fleet upgrade | `scripts.edge_fleet_plan` evaluates a node snapshot. The reconciler alone persists that snapshot with the ConfigMap identity and resource version. The selected writer repeats live checks. | Policy generation and digest, process and node UIDs, selected versions, feature evidence, standby isolation, issuer admission, paths, and the exact preceding release. The independent hosted job verifies public selectors. | Keep group-scoped image compatibility until both the old process and recovery references have gone. Require a versioned wire change before changing v1 observations. |
| Worker activation and drain | Guardian owns the journal, grant and immutable receipt. The serving Front owns connection tracking. The Fleet observer and CLI never authorize a close. | A bound activation, verified cutover, fresh health proof, quiet window and matching receipt. The unselected Front has its own process pin, connection inventory and eviction conditions. | Keep natural retention and old evidence readers while a serving, draining or recoverable process needs them. Remove a reader only after its last supported archive has expired and recovery no longer uses it. |
| Failed placement | Controller records a decision and attaches its ID and outcome to the failure. Store commits the link with the claimed operation. The operation view reconstructs the evidence for that operation and tenant. | Matching app, operation, Controller source, decision ID, outcome, execution window and complete, unique parts. Failure codes and retry delays are independent. | Old records without a link supply context only. Remove the unlinked read path after both live and archived history no longer contain those records. |
| Deployment repair | The Kubernetes adapter decodes Status causes. Controller binds the requested object to a fresh managed Deployment before any repair. | Exact field and reason, selector or mount difference, immutable owner labels, UID and resource version. Preserve the existing selector on a project move. Zero-downtime policy vetoes destructive changes. Recreate uses create-only semantics. | Plain errors stay visible and cannot authorize mutation. A compatibility exception needs a structured server contract and negative tests for foreign, changed and missing objects. |

For a long task, keep a short handoff in the current worktree using
`git rev-parse --git-path progress.md`. Record the outcome to verify, current
base and revision, rule owner, checks and artifact locations, first unmet
condition, inputs that can change it and next action. Keep credentials and
tenant payloads out. Before changing a rule, check the other worktrees, recent
commits and outstanding release for the same owner. Resume from the last
verified evidence. If the inputs are unchanged, wait for the expected event
or deadline. After two failed fixes, review the dependency chain before
another write. A private handoff is never execution authority.

## Shadow Go verification

`make prepush-shadow` reports the proposed Go test/build scope for the working
tree. Use `PREPUSH_BASE_REF=<commit> make prepush-shadow` to replay a committed
diff. It is separate from `make prepush` and cannot authorize a push.

`make prepush-local` runs dependency-scoped checks without a release
receipt. It compares build profiles and runs the selected build before
affected tests for runtime edits. Profile disagreement or unclear ownership
runs the full uncached Go gate. Elapsed time is recorded for both scopes.
The local command waits for the checks, rejects CI use, and fails if the
source changes during verification. Production uses `make prepush`.

Historical hosted replays used fixed budgets to compare schedules. In the
cross-domain replay the selector widened on all profiles, all 20 pairs
reached the comparison deadline, and the separately run full oracle passed.
On Darwin arm64 (Go 1.25.7, `GOFLAGS=-p=2`), the uncached whole-module Go
test command alone passed in 368.92 seconds on the cross-domain fixture at
`5544660e4`. The former six-minute ceiling could fail even before counting
selection and the other checks. The production timeout is unchanged.
Dispatch the manual audit with `shadow_case=cross-domain` and
`shadow_incremental=false` to exercise this actual full fallback budget once.
Its separate witness binds the native and artifact plans and executes the
whole-module build and uncached tests under the replay's fixed budget.
It fails on a narrowed plan, timeout or source drift.

- One package's runtime edit includes its transitive production importers and
  the tests that import any changed or affected package. Test-only changes do
  not rebuild downstream packages.
- Tests that embed a literal, existing fixture can own that input without
  rebuilding downstream packages. The LocalPV Python regression suite declares
  its source this way; unresolved glob, directory, symlink, or deleted inputs
  still widen verification.
- Unknown inputs, missing graph data, deleted/renamed paths whose old owner
  cannot be proven, and multi-package changes select whole-module Go checks.
- Some Go tests read another package's source or execute a repository command
  without importing it. Declare those consumers as test-only edges (for
  example, the Prometheus source audit, OpenAPI generator contract and the SSH
  Kubernetes test that compiles another package's test binary).
  Run these consumers uncached: child-process inputs may not invalidate the
  test result cache. A missing declared consumer or an unowned fixture still
  selects uncached full Go tests. This is not an inventory of every implicit
  dependency. In narrower scopes, the tracked-source business-coupling
  and retired release mode audits also run uncached for both runtime and
  test-only edits. They scan the tracked tree regardless of which packages
  import the changed source. The backup inventory, image-tracking,
  release-retirement, builder admission and runtime OOM composition guards
  also run uncached for non-test Go files under `internal` and `cmd`. Acquiring
  a write port from Store need not import the owning domain's implementation.
- Compare the report to `legacyTestCommands`. A missing package or a
  narrower test selection forces full Go scope and identifies the affected
  packages in `omittedLegacyPackagesBeforeFallback`. A different test filter
  is accepted only if the candidate also runs the package without a filter.
  Use negative contract witnesses to verify detection of real regressions.
- The report describes its current Go environment. Before activation, compare
  target platforms/build tags and fixture/dependency inputs the Go graph does
  not describe. Record paired legacy/candidate runs per representative edit
  class, Go version, platform, cache state and machine. Include timed-out runs
  as failures, run the full test oracle periodically, and require zero known
  missed checks plus P95 ≤ 60 seconds for the agreed local edit classes before
  removing scheduling workarounds. CI continues to run the production gate.

Run `python3 -m scripts.prepush_shadow --base <base> --compare-target linux/amd64`
to compare the native graph with a CGO-disabled component build profile. Repeat
`--compare-target` for each required target, and run separate comparisons with
the actual build tags when they differ. The comparison binds the exact diff,
reports differences in selected packages and falls back to full verification
when profiles disagree or an input cannot be owned in one profile. It does not
execute a cross-platform test or supply release authorization.

On a disposable worktree, apply one representative edit and run
`python3 -m scripts.prepush_replay --case <edit-class> --base HEAD --full-oracle`.
The replay alternates execution order, records 20 measured pairs by default
after one warm-up pair (reported separately), and runs the uncached whole-module
Go test oracle once. The research run uses the same scheduler and non-selection
checks but bypasses Go scope workarounds to measure their proposed replacement.
Its output is deliberately not a prepush receipt. Compare separate edit cases
for domain source, test-only, transitive contracts and broad fallback; retain
failures and retain the separate warm-up times. Warm repeated-diff P95 does not
prove cold or real incremental performance, and an all-green oracle does not
prove that a failing cross-domain contract would be selected.
The report's `warmReplayCriteriaMet` covers only this run on its recorded
host; `activationReadiness` remains `not-evaluated`. Target comparisons,
mutations that fail the intended contracts, and independent cache profiles
remain separate activation evidence.

For incremental timing, use `--incremental --case queue-test --base HEAD` in a
clean disposable checkout. Each policy starts with a separate baseline cache.
Each pair shares an edit that changes a Go test name or a runtime literal, so
the compiler sees a different input and the edit can propagate to importers.
The report records every input hash, the uncached Go oracle, and the native
and Linux artifact target plans for the first sample. The manual daily audit
exposes this profile through `shadow_incremental`. It offers operation queue,
backup usage and execution, retirement, installer policy, LocalPV's embedded
Python test and cross-domain edit cases. `store-runtime-repair` exercises a
domain-owned startup repair separately from the Store assembly. API,
Controller and Store assembly cases measure a single edit in each root
package. The artifact content case measures an edit
in a private domain that Store imports. `volume-usage-runtime` measures a
private API domain whose regular Go test closure excludes Controller and
Store. The `contract-localpv-inventory` audit separately
requires the exact uncached domain guard to reject Controller acquisition of
the API's snapshot writer on native and both artifact profiles.

Candidate samples report `goTestTimings` in selection order. `queueMs` includes
waiting for the shared Go slot; `durationMs` measures the command after it
acquires that slot. A command that never starts before the deadline is distinct
from one that starts and times out. This attributes failures to the normal test
batch, the uncached consumers, or the exact guards without changing either the
tested scope or production receipts.

For runtime edits, `--build-first` tries the selected dependency build before
the selected tests so the two Go processes do not compete to compile the same
changed packages. `--verify-targets` includes native and both Linux artifact
profiles in every measured candidate run. In that mode, a profile mismatch
or incomplete graph executes the uncached whole-module Go checks rather than
a narrower test set. The manual daily audit exposes these switches as
`shadow_build_first` and `shadow_verify_targets`. Neither changes
`make prepush` or emits a production receipt. For a candidate with a resolved
runtime dependency closure, `--primary-tests-first` starts the selected build
after the first affected test batch completes, while the remaining contract
and subprocess suites can continue. The daily audit option is
`shadow_primary_tests_first` and runs the same selected test and build commands.

For a source-owned writer capability or generator with an implicit downstream
consumer, use the manual `contract-backup-checkpoint`,
`contract-builder-checkpoint`, `contract-oom-admission`,
`contract-tracking-scope`, `contract-retirement-scope`, or
`contract-generator-consumer` shadow case. The witness first requires the
exact named consumer test to pass, applies one synthetic source regression,
proves native and Linux artifact-target reports select that consumer uncached
with no legacy omission, then requires the exact test and package to fail with
the expected diagnostic. The temporary edit exists only in the disposable CI
checkout; its evidence never authorizes a production release. A passing suite
without this negative witness is not evidence that the contract edge is
selected.

The `builder-runtime` and `builder-test` incremental cases measure one
changed domain source file and one changed placement test, respectively.
They measure local edits, not the shared checkpoint-contract or release
intent changes. Use the target comparisons inside every timed sample.
The `oom-runtime` and `oom-test` cases similarly measure an edit to the
runtime OOM sweep and an isolated claim-expiry test. They do not measure
edits to the shared operation transaction or an actual OOM-induced deploy.

First measured case: a test-only operation-queue edit on Darwin arm64
(8 logical CPUs, Go 1.25.7, `GOFLAGS=-p=2`), over 20 warm pairs: existing
prepush P95 13.082s, candidate 3.230s, zero timed-out or failed samples.
The uncached whole-module oracle exceeded 600s, so this evidence does not
qualify the candidate for activation. A separate uncached rerun finished with
133 passing test packages. For a queue source edit, the Store's
unnecessary import of the scheduling implementation increased the graph to
17 test packages and 15 build packages. Returning the restricted Store
adapter instead of importing the scheduler reduced both to 3 in the same
edit case. A single runtime-edit scout still exceeded the deadline during
the Controller tests, so neither the old priority rules nor the API warmup
is removed.

A separate test-only installer host-policy edit on the same machine and
toolchain recorded 20 warm pairs: existing P95 18.603s, candidate P95 2.207s,
no failed samples. This replay did not run the full oracle and does not qualify
the candidate for activation.

After the PostgreSQL-only change at `130737ba8`, a local operation-queue
runtime edit on the same host and toolchain recorded 20 warm pairs: existing
P95 23.149s, candidate P95 9.482s, no failed samples, and 137 packages with
executed tests in the passing uncached oracle. Native and both Linux target
graphs agreed. This is evidence for one local edit class, not activation. A
shared operation-read contract edit selected 21 test packages and 18 build
packages; the affected tests exceeded the default deadline without any old
suite omitted. A combined queue and operation-read change selected full scope
on all three profiles. Shared, cross-domain, and unclassified changes must
retain wider verification.

The hosted backup runtime replay at `bc7a9f228` used 20 distinct edits
with separate caches (Linux amd64, 4 logical CPUs, Go 1.25.7, `GOFLAGS=-p=2`).
The build-first candidate recorded P95 50.377s with zero failures; the
legacy gate recorded P95 22.382s. Native and both artifact profiles selected
the same packages, omitted no legacy suite, and the uncached oracle ran
141 packages successfully. This demonstrates the candidate's budget for that
case while exercising more tests, not a speedup over the legacy gate. The
target comparison for this run was outside the candidate timing; use
`--verify-targets` to measure the complete conservative local path.

The follow-up at `4b4f4d739` included the target comparison in every
candidate sample on the same hosted profile: 20 incremental pairs, candidate
P95 43.003s (legacy 18.805s), zero failures, no known omitted legacy suite, and
142 packages in the passing uncached oracle. This validates the scheduling
approach for the backup runtime case, not every local runtime edit or a change
to production authorization.

The [LocalPV Python test replay](https://github.com/yym68686/fugue/actions/runs/46153659237)
at `c5da651b1` compared 20 incremental pairs with the target check inside each
candidate run. The candidate measured P95 3.148s versus 13.959s, with zero
failed samples and a passing uncached oracle across 158 test packages. This
establishes the isolated fixture-edit class only; it does not override failed
runtime samples or authorize removal of the production warmup.

At `0b585cf62`, the same hosted profile ran 20 incremental pairs for four
additional runtime edits. Native and both artifact profiles agreed and the
uncached oracle passed in every case. API assembly measured candidate P95
47.106s with zero candidate failures (one legacy failure), and Controller
assembly measured 17.322s with no failures on either path. All 20 Store
assembly samples hit the budget on both paths. All 20 private artifact
content samples hit the candidate budget, while the legacy runs passed
with P95 20.034s. These timeouts do not qualify either Store case for
activation. The Store full-read regression now advances a test clock through
the same 31-second mocked database delay and separately checks a caller's
earlier deadline. A temporary overlay restoring the old 30-second timeout
confirmed that the full-read assertion fails. Repeat the paired hosted
Store and artifact content runs before changing the production schedule.

The next build-first runs at `f343d5eaf` and the parallel runs at
`054f87f07` each hit the candidate budget in all 20 Store assembly and
all 20 artifact content samples. Native and artifact profile agreement and
the full uncached oracle passed. The parallel logs show that a Store edit
still queued the entire Edge suite through the legacy traffic oracle's
transitive test import. Moving the planner and its tests to the release
traffic module removes that dependency while keeping the live proxy
comparison. Hosted build-first replays at `5396c5c47` confirmed the narrower
graph. Both cases had zero legacy omissions, agreed across the native and
two artifact targets, and passed the uncached oracle across 171 test packages.
The existing rule passed all samples with P95 45.052s for
[Store assembly](https://github.com/yym68686/fugue/actions/runs/46295272446)
and 23.382s for
[artifact content](https://github.com/yym68686/fugue/actions/runs/46295272201).
All 20 candidate samples in each case timed out during affected tests.
The parallel schedule on the same source still timed out in all 20 candidate
samples for [Store assembly](https://github.com/yym68686/fugue/actions/runs/46299781081)
and all 20 for [artifact content](https://github.com/yym68686/fugue/actions/runs/46299781022).
All profiles agreed, with zero legacy omissions and a passing uncached oracle
across 171 packages. The legacy P95 was 40.711s for Store and 23.088s for
artifact content. The production priority and API warmup remain active.

The next build-first comparison at `3dbe92574` used 20 distinct edits and
separate warm caches for each case on four-core Linux amd64 runners with
Go 1.25.7 and `GOFLAGS=-p=2`. The disagreement count and legacy omissions
were both zero across native, Linux amd64, and Linux arm64 selection. The
uncached full oracle passed across 178 packages for both cases. All 20
candidate [artifact content](https://github.com/yym68686/fugue/actions/runs/46304364648)
samples passed with P95 50.373s (legacy 19.803s). All 20 candidate
[Store assembly](https://github.com/yym68686/fugue/actions/runs/46304368651)
samples timed out during affected checks (legacy P95 44.280s). This
comparison establishes the time budget for the artifact-content case.
Store assembly keeps the existing production schedule.

Running affected tests first at `963e2556b` caused all 20 candidate samples
in each case to reach the 55s execution timeout. Artifact content exhausted
its remaining budget in compilation. Store assembly exhausted it earlier in
affected tests, and two of its 20 legacy samples also timed out. Both cases
had zero legacy omissions, agreed across all three target profiles, and
passed the uncached oracle across 178 test packages. The hosted runs retain
the individual timings for [artifact content](https://github.com/yym68686/fugue/actions/runs/46306384471)
and [Store assembly](https://github.com/yym68686/fugue/actions/runs/46306388367).

Tests-first replays with `GOFLAGS=-p=4` at `87ad0c671` on four-core Linux
amd64 passed all 20 candidate [API assembly](https://github.com/yym68686/fugue/actions/runs/46388403418)
edits at P95 42.819s. Every candidate [Store assembly](https://github.com/yym68686/fugue/actions/runs/46388394772)
edit timed out, even though the truncated P95 was only 55.068s. The Store
assembly still reaches the API and Controller suites through real dependencies.
Starting the independent OpenAPI check earlier passed all 20
[API edits](https://github.com/yym68686/fugue/actions/runs/46391204083) at
P95 41.738s with `GOFLAGS=-p=2`. Each replay found no legacy omissions, matched
both Linux artifact targets, and passed the full uncached oracle. They do not
authorize changing production test priority or API warmup.

The [Store assembly replay](https://github.com/yym68686/fugue/actions/runs/46443721893)
at `4986a5cfa` ran 20 incremental pairs with `GOFLAGS=-p=4` and compared both
Linux artifact targets inside each sample. All candidate samples timed out
in affected tests. Legacy passed at P95 39.482s. The three target profiles
agreed, the candidate omitted no legacy suite, and the uncached full oracle
passed across 199 packages. Store assembly still requires the current
production verification schedule.

The [next Store assembly replay](https://github.com/yym68686/fugue/actions/runs/46485370156)
at `252ab8908` used the same four-core Linux amd64 and Go 1.25.7 profile,
with tests first, early OpenAPI verification, and both artifact targets
inside each of the 20 paired samples. All 20 candidate samples and 13
legacy samples timed out. Native and artifact selections agreed, no legacy
suite was omitted, and the full uncached oracle passed across 200 packages.
The timeout samples leave the timing target open. Keep the production
priority and serial API warmup until the affected Store checks qualify.

The [backup inventory replay](https://github.com/yym68686/fugue/actions/runs/46475035194)
at `5f5660056` ran 20 distinct inventory edits with independent warm caches
on four-core Linux amd64 runners with Go 1.25.7 and `GOFLAGS=-p=4`. The
candidate and existing checks passed every sample. Candidate P95 was 43.389s
and existing P95 was 27.239s. Native and both Linux artifact plans agreed,
no legacy suite was omitted, and the uncached module oracle passed with
198 packages executing tests. The backup API contract and the dedicated
worker integration test remain selected. This qualifies the backup edit case
for the timing target. The Store assembly case must still pass separately.

The [volume usage replay](https://github.com/yym68686/fugue/actions/runs/46559038626)
at `90aaa1e35` passed all 20 local edit samples on four-core Linux amd64 with
Go 1.25.7 and `GOFLAGS=-p=4`. Candidate P95 was 46.861s and existing P95
was 22.974s. Native and both artifact profiles agreed, no legacy package was
omitted, and the uncached module oracle passed with 216 packages executing tests.

The [Store assembly replay after storage queue extraction](https://github.com/yym68686/fugue/actions/runs/46554528312)
at `7c5ed0f93` completed the selection comparison on the same runner profile.
Native and both artifact profiles agreed, no legacy package was omitted, and
the uncached module oracle passed with 215 packages executing tests. All 20
candidate samples timed out, along with nine existing-gate samples. The
recorded 55.082s candidate P95 reflects truncated samples. The affected Go
test command exhausted the candidate sample budget on the report's first
sample. The existing prepush priority and serial API warm-up stay in force.

The [Store startup-repair replay](https://github.com/yym68686/fugue/actions/runs/46618961753)
at `0c4d36412` compared 20 incremental pairs after the startup extraction.
Native and both Linux artifact plans agreed, no legacy suite was omitted,
and the uncached oracle passed across 222 packages. All 20 candidate samples
timed out in affected tests; legacy passed all 20 at P95 42.786s. The candidate
still covers 19 directly affected and downstream suites, including API,
Controller, and Store. The timing requirement remains open.

The [Store owner-first replay](https://github.com/yym68686/fugue/actions/runs/46637527560)
at `0d24b3852` compiled the changed package before starting the downstream
checks. All 20 candidate samples still timed out. The existing gate passed
all 20 samples at P95 48.848s. The first candidate built the owner in about
5s, but the downstream test command ran for approximately 49s before the
sample deadline. Compiling the owner alone does not resolve downstream cost.

The [backup execution replay](https://github.com/yym68686/fugue/actions/runs/46656051658)
at `0b94d0d43` ran 20 incremental pairs with the native and both Linux
artifact graphs checked inside each sample. The candidate passed all samples
at P95 38.371s and omitted no legacy suites. The uncached oracle passed across
224 packages. The [private Store runtime repair replay](https://github.com/yym68686/fugue/actions/runs/46656044471)
matched the same profiles and passed the uncached oracle. Two affected-scope
samples still timed out. On one such sample the affected tests completed,
and the selected build timed out after waiting for the full affected suite.
Both experiments used the 4-CPU Linux amd64 runner with Go parallelism 4.

The [API assembly replay](https://github.com/yym68686/fugue/actions/runs/46687050066)
and [Store runtime repair replay](https://github.com/yym68686/fugue/actions/runs/46687038852)
at `94fcf3df0` used the same runner profile. Each ran 20 paired incremental
edits, agreed across the native and both artifact profiles, omitted no
legacy suites, and passed the uncached oracle across 225 packages. The API
candidate passed every sample at P95 38.886s, versus legacy P95 40.811s.
The Store candidate reached the command deadline in 19 samples, giving a
truncated P95 of 55.066s. The primary Store test batch passed in all samples
and took 47–51s. All failed samples ran out of time in the selected build
after that batch. Legacy passed every Store sample at P95 28.502s. The
production priority and API prewarm remain in use.

At `d32e2ca98`, the [Controller assembly replay](https://github.com/yym68686/fugue/actions/runs/46700086343)
passed all 20 candidate samples at P95 28.131s, versus 32.503s for the
existing gate, with Go package parallelism 4. The [Store runtime repair replay](https://github.com/yym68686/fugue/actions/runs/46700084410)
lowered Go package parallelism to 2. All 20 candidate builds timed out and
existing-gate samples passed at P95 26.351s. Both selected the same checks
across the three target profiles and passed the uncached oracle across 225
packages. The `--exports-first` shadow option compiles the selected runtime
archives in one Go process, then runs the same test, vet, and build checks.
It measures whether those checks can reuse the archives while tests and
artifact links run in parallel.

With runtime archives first, the [Store repair](https://github.com/yym68686/fugue/actions/runs/46713175013)
and [Store bootstrap](https://github.com/yym68686/fugue/actions/runs/46713182026)
passed all 20 paired candidate edits at P95 38.694s and 37.867s. The
[Controller assembly](https://github.com/yym68686/fugue/actions/runs/46727440693)
candidate passed all 20 at P95 22.634s. All three compared both artifact
profiles in each sample and passed the uncached 225-package oracle.
The API and Store assembly candidates timed out on all 20 samples while
running the primary Go test batch after the runtime archives were available.
The backup execution candidate also timed out once. Those results keep local
scheduling activation open.

The `--test-exports-first` incremental experiment asks Go for both runtime
and test package exports for the already-selected package set before running
the same test, vet, and build commands. Archive collection is included in
the measured deadline. It does not replace test execution or issue a release
receipt.

At `69f8f71bb` this schedule missed the timing gate in
[API assembly](https://github.com/yym68686/fugue/actions/runs/46785915881)
(17 of 20 candidates timed out),
[Store assembly](https://github.com/yym68686/fugue/actions/runs/46785920271)
(20 of 20) and
[backup execution](https://github.com/yym68686/fugue/actions/runs/46785924760)
(7 of 20). All three omitted no legacy test packages, matched the artifact
target profiles, and passed the full oracle with 226 test packages. A P95
made up of early timeouts does not satisfy the 60-second gate. The process
group cleanup now kills compiler and test subprocesses on timeout so they
cannot continue consuming another sample's resources.

The primary-tests-first comparison at `019f76a60` did not qualify.
Two of 20 [API assembly](https://github.com/yym68686/fugue/actions/runs/46792751250)
candidates failed the timing gate.
All 20 [Store assembly](https://github.com/yym68686/fugue/actions/runs/46792879144)
candidates failed the timing gate. One of 20
[backup execution](https://github.com/yym68686/fugue/actions/runs/46792750019)
candidates timed out even though its P95 was 53.056s. All three retained the legacy
test packages, agreed across the artifact profiles and passed the full test
oracle. Subsequent experiments use the process-cleanup implementation and
include both artifact-target comparisons inside the candidate sample budget.

The three primary-tests-first experiments at `da6db9204` omitted no legacy
test packages, agreed across the native and artifact profiles, and passed
the full oracle (228 test packages each).
[API assembly](https://github.com/yym68686/fugue/actions/runs/46796753376)
passed all 20 candidate samples, with P95 48.219s versus 53.418s for the
legacy schedule (one legacy failure).
[Backup execution](https://github.com/yym68686/fugue/actions/runs/46796753007)
passed all 20 candidates at P95 37.424s versus 19.201s for legacy.
[Store assembly](https://github.com/yym68686/fugue/actions/runs/46796753124)
still timed out on affected tests and did not complete the build in all 20
candidate samples; the legacy schedule passed at P95 40.614s. These are
fixture results, not approval to remove the legacy warmup or priorities.

The [node inventory](https://github.com/yym68686/fugue/actions/runs/46799979736)
and [drain observation](https://github.com/yym68686/fugue/actions/runs/46799984446)
replays at `06e6f5ea4` each passed all 20 paired candidate samples, at P95
37.989s and 24.821s respectively. Both selected the same scope on native and
the Linux artifact profiles, omitted no legacy test package and passed the
uncached 230-package oracle. This qualifies those two local edit cases; it
does not resolve the Store assembly budget.

## Production isolation decision

The read-only Observation Worker recovery witness accepts `convergenceFrom`
and `convergenceSegment` (1 or 2) for an exact settled Pod. Submit the first
12-hour query after hour 12, while Prometheus still retains the beginning of
the window; submit the second after hour 24. Each ready collector must report
every minute for the three scrape endpoints, the committed rollup watermark
and all four retention lanes. The window starts after the verified Pod started
and cannot include missing series, stale progress or a different writer.
Download both artifacts from their successful observation jobs, retaining
their run IDs, then use `python3 -m scripts.verify_observation_worker_recovery
--combine-receipts FIRST SECOND` to require contiguous coverage from the same
release and Pod. This does not change metrics retention or prove a restart or
completed cutover. Gate D still requires independent canary, dependency
timeout, restart and timed rollback receipts.

Observation Worker deployment checks the exact worker registration, database
and retention inputs, deployment action, and the shared workflow gates before
each provisioning call and rollout. An unrelated deployment job or registry
entry can change while the worker builds. Changes to shared gates, prepush,
or the worker's own declaration still stop the old run before mutation.

The declarative registry already defines separate API, Controller, and SSH
Control artifacts. That is evidence of independent packaging, not of Gate B:
API and Controller also share a Kubernetes ServiceAccount, and all three
deployments reference the same PostgreSQL credential. Image tracking also
updates deployed digests in the operation completion transaction. No separate
image-tracking release or production failure injection is justified by this
refactor.

The application operation queue is also not a separate-release candidate.
The Controller reservation covers the interval between a Store claim and
worker registration; the durable lifecycle then meets app configuration,
runtime evidence, and finalization. Splitting queue arbitration from its
executor would introduce another recovery boundary without a measured need.
The observation worker is an existing independent writer. The
[handoff record](api-worker-handoff.md) records the rollup transfer at
`55cfb6371` and continued committed progress across the following API
rollout. The worker replacement observation at `29d824982` also measured the
rollup watermark advancing from 11:20 to 11:25 UTC on November 28, 2026.
Quality evidence and all three sample retention counters advanced with
their database fences still enabled and ownership still assigned to the
worker. The observation matched the live and rollback images. It did not
execute a rollback or cover the Gate D dependency-timeout window.
The [worker recovery run](https://github.com/yym68686/fugue/actions/runs/46139533580)
retains this evidence. The observation image builds against the observation
storage repository and Store contracts. Native, Linux amd64, and Linux
arm64 dependency checks confirm that the control-plane Store implementation
is outside the worker's build graph. Separate-role PostgreSQL tests cover
the rollup writer, sample-retention owner, and signed heartbeat suffix.

The [first convergence segment](https://github.com/yym68686/fugue/actions/runs/46486995402)
recorded 721 consecutive one-minute samples per signal for all eight signals
from 03:11 through 15:11 UTC on November 30, 2026, for revision `6a3f54517`.
The live rollout and last-known-good image matched the expected revisions.
The [second segment](https://github.com/yym68686/fugue/actions/runs/46566667242)
did not pass. On December 1, 2026 at 00:02 UTC, the last-success sample was
398 seconds old, beyond the 360-second limit; the other seven signals
remained healthy and rollup progress recovered at 00:03 UTC. The same Worker
logged a 1,228-row pass lasting 103 seconds. The adjacent passes logged about
nine seconds each.

The observation repository batches up to 128 parameterized upserts per
statement under the original writer fence. Duplicate keys keep their prior
last-write behavior after normalization. A separate-role PostgreSQL test
verifies that a second-batch error rolls back the first batch and retention
without advancing the watermark. The 1,228-row fixture issues ten upsert
statements instead of 1,228. That is a statement count, not an observed
production duration. On disposable loopback PostgreSQL 14.18, the median of
five six-iteration benchmark samples for those writes was 95.3 ms per
transaction before and 34.1 ms after. This excludes aggregation and percentile
queries and rolls back each iteration. The convergence threshold did not
change; start a new 24-hour window on the exact deployed revision before
counting convergence.

The [first segment for revision `005ca649e`](https://github.com/yym68686/fugue/actions/runs/46695741252)
verified 721 consecutive one-minute samples for each of the eight signals
from 04:45 through 16:45 UTC on December 1, 2026. The exact Worker Pod and its
last-known-good rollback `6a3f54517` matched. The second segment ends at
04:45 UTC on December 2, 2026.

The [backup inventory Worker rollout](https://github.com/yym68686/fugue/actions/runs/46492005339)
updated the Worker from `d3db31653` to `a643d84e9`. Both API Pods stayed on
`ee4de04bf`, PostgreSQL primary identity and writer epoch stayed stable,
and the new Worker Pod raised the committed page counter from 2325 to 2326.
The execution receipt retained `d3db31653` as the exact rollback target.
The API's authenticated backup usage endpoint continued reporting a complete
inventory. This receipt records an independent rollout. A timed rollback and
the other Gate D operations still need their own observations.

The [backup execution Worker rollout](https://github.com/yym68686/fugue/actions/runs/46528549941)
updated only the Worker from `7499563a6` to `9180c5c55`. Both API Pods
remained on `50269ec69`, and the PostgreSQL primary and durable writer epoch
were unchanged. The replacement Worker committed a queue scan at
23:14:56 UTC on November 30, 2026, after the previous Pod's scan. The receipt
pins `7499563a6` as the last-known-good image; the workflow did not apply it.
This verifies an independent rollout with progress under the same fence, not
fault isolation, an independent rollback, or completion of Gate D.

The [restricted backup repository rollout](https://github.com/yym68686/fugue/actions/runs/46784081259)
replaced Worker revision `6e98a68c6` with `8475cd7d2` at the exact artifact
digest. Both API Pods stayed on `4c1070576`. The PostgreSQL primary and the
ownership epoch at December 1, 17:56:47 UTC stayed stable. The replacement
committed a queue scan at 01:38:56 UTC and finished a newly created global
retention job at 01:43:56 UTC on December 2. The predecessor remained the
verified last-known-good image.

The [API backup executor retirement](https://github.com/yym68686/fugue/actions/runs/46544064418)
applied `a607e7c28`, but the Actions job lost its Kubernetes connection
while reading Guardian status. Its first attempt retained the pre-rollout
backup evidence. On December 1, 2026 the same continuity verifier joined
that baseline with the immutable API receipt, the Worker rollout receipts,
and the settled live workloads in a read-only replay. Both API Pods were
replaced, the PostgreSQL primary and backup Worker identity and writer epoch
stayed unchanged, and the Worker advanced its durable scan from 00:53:57 to
01:21:57 UTC with API execution explicitly disabled. Guardian reported the
target stable with healthy local, dependency, and route checks. The original
Actions run remains failed. The replay did not apply any rollback or count as
a Gate D canary.

The database import worker received the fenced queue
at `e9a116432` and kept the writer role and its Pod UID during the API
executor retirement at `86b8de81a`. The same worker polled at 18:50:08 UTC
on November 29, 2026, three seconds after both replaced API Pods passed
verification. The [handoff](https://github.com/yym68686/fugue/actions/runs/46291170902)
and [API release](https://github.com/yym68686/fugue/actions/runs/46294155177)
retain the receipts. Independent rollback and the full Gate D observation
remain open for the database import worker.

For a future candidate, record why fault isolation or autonomous release is
needed and the concrete writes it would own, then use the
[migration gates](microservices-migration-acceptance-v1.md). Stop before cutover
if Gate B's credential/transaction isolation or Gate C's recovery proof is
missing. Separate release jobs and ordinary health checks never substitute for
the Gate D canary and rollback witnesses.

### JSON backend inventory

The control-plane API, Controller, and setup command construct the same
PostgreSQL Store using `FUGUE_DATABASE_URL`. `Store.Init` and the schema
bootstrap require that database. On December 2, the live API and Controller
both sourced that variable from a Kubernetes Secret.
`TestStoreStartupRequiresPostgres` independently verifies that initialization,
schema bootstrap and readiness reject a missing database. The production
control-plane Store has no JSON file backend to retire.

The agent's `FUGUE_AGENT_STATE_FILE` stores its enrolled runtime identity and
key on the cell. It is read before enrollment and loaded alongside the
separate cell store. `TestAgentRestartUsesPersistedIdentityWithoutEnrollment`
starts the real agent loop against the existing JSON format and verifies that
heartbeat and polling use the saved key without enrolling. Preserve both
files across restarts and upgrades. A replacement needs its own migration
and rollback evidence.
