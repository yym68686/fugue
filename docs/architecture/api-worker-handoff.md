# API and background execution handoff

The API remains the HTTP authentication, validation, intent submission and
read boundary. An operation accepted through its existing route remains
queryable through that route independently of which process advances it.
Immediate, read-only cluster queries and API-local metrics, caches and
connection preparation are not durable background operations.

## Execution boundaries

| Work | Target executor | Durable state or retry invariant |
| --- | --- | --- |
| Billing query preparation | API database pool | PostgreSQL prepared statements belong to a connection. Preparing the same query in another process does not warm the API. Do not remove the current bounded warmer without measuring a replacement on the API pool. |
| Edge quality rollups | Observation worker | Commit rollups and completed window watermarks together. Retry uncommitted windows on the next pass. |
| Passive ASN, signed heartbeat and observation sample retention | Observation worker | Persist classification and retention cursors with the last usable observation. Preserve signed heartbeat anchors and replay heads. Preserve the quality-evidence capacity guard on insert. |
| DNS serving policy verification | DNS consumer and independent public DNS observation | Verify the actual serving checkpoint and enforce signed selectors at load and query time. The superseded API ranking poll had no persistent state or execution authority. |
| Hosted DNS flattened answers | Hosted DNS worker | Refresh derived records against the observed revision. Preserve user record intent across concurrent edits, retries and worker replacement. Keep policy verification separate from record writes. |
| Resource usage sampling and distributed project-image usage snapshots | Observation worker | Keep usage timestamps, source provenance, and the existing status projections. Rebuild incomplete snapshots without changing the most recent usable result. |
| Bootstrap machine inventory, shared-pool policy drift, legacy node labels and managed-shared location runtimes | Node or application reconciliation according to the resource | Persist per-node or per-runtime decisions. Keep cache refresh read-only. Move incidental mutations from stale GET refresh paths behind the same authority before revoking API credentials. |
| Automatic right-sizing and OOM right-sizing | Controller | Carry app and backing-service identity, resource revision, and deduplication of OOM evidence into the existing durable deploy-operation boundary. Preserve user-controlled policy modes. |
| Console and API metrics snapshots | API-local | Refresh only process-local read caches. Ownership of the source observation belongs to its executor. |
| Storage policy and lifecycle | API-local pool and codec configuration; storage worker for audit and maintenance | Reload the local policy in each consumer; separate the artifact deduplication writes currently bundled in its reload loop. Give maintenance its own bounded work progress. |
| Backup execution, retirement, inventory | Backup execution and inventory workers | Preserve atomic backup claims, coordination leases and artifact identities. Inventory remains separate from execution and does not enqueue replacement backup effects. |
| Database imports and TLS issuance | Import and certificate workers | Preserve the durable jobs and replay rules. Require explicit treatment of ambiguous SQL or CA effects before any retry. |
| App mail and other application-resource reconciliation | Controller | Advance the existing app desired state and report status on persistent app resources. |
| Platform compile/publish and offline Edge recovery | Guardian | Preserve per-authority publication fences, signed inputs, consumer selection, verified LKG, and the explicit offline recovery policy. Move read-only capture separately where needed. |
| Automation shadow | Observation/automation worker | Reports are evidence only; do not inherit actuator credentials. |
| Node participation | Dedicated executor after read-only comparison | Preserve target identity, lease fencing and actual consumer evidence. The API is the periodic writer. The explicit one-shot Actions lane submits a separately declared handoff and must retain the same lease and evidence boundaries. The existing handoff shadow observes facts; it does not compare new and old scheduling decisions. |

Record production ownership against an exact release receipt for each transfer.

### Platform producer compatibility

The API remains the platform producer during the session-fence step. The
existing global and per-policy PostgreSQL elections are unchanged. Automatic
release, rollback, LKG verification, compiler persistence, consumer preparation
and hosted offer/withdrawal use the exact connection owning that election.
An obsolete round cannot continue those effects through another pooled
connection. The offline recovery scheduler has a separate election, linked
to its checkpoint writes; independent capacity reporting keeps its existing
admission protocol. Interactive publication calls do not inherit scheduler
authority.

The release lane and its verified LKG remain the publication cursor. After
session loss a new leader rereads them and continues the exact eligible
release; it does not promote a candidate merely because a prior operation
timed out. Compiler outputs are immutable or replay-checked. Offline recovery
keeps its last persisted attempt; an interrupted probe has no success to
count and can be retried when the existing tick permits it.

This compatibility boundary is not an ownership transfer. Before Guardian
writes, every old API that can bypass the boundary must be excluded from the
rollback floor, and the handoff and its reversal must be enforced by durable
database authority. Guardian must use separately scoped reads and writes
and publication signing, not the API's general database credentials. Monitor
independent API rollouts, producer session loss, and handoff reversal before
removing API execution and access.

The Guardian's `route-recovery-preview` command prepares a narrower
route-only scheduling comparison. It requires a dedicated preview login and
an independently configured verifier public key. It uses a single bounded
read-only, repeatable-read snapshot. The database exposes only the last
attempt of a checkpoint named by the current projection; the command checks
the projection signature and exact active release before using those reads.
Its output identifies that release, snapshot time, checkpoint input digest
and the order of due declarations before the pass budget. It starts no
reconciler, sends no probes and needs no scheduler election, checkpoint
mutation or shared-table privileges. A result with no due declarations does
not prove parity for an actual task.

The independent baseline is `fugue-api route-recovery-baseline`, using the
installed API's database, artifact verification and checkpoint settings. It
starts no server and resolves the active policy and artifacts without reading
the Guardian projection. A declaration-only change to
`deploy/releases/guardian/api-route-recovery-baseline.json` can run this command
against the exact settled API image and publish the active binding and due-work
count. A discovery result does not bridge the comparison time window.
Within 30 seconds, use the baseline's `at` as
`FUGUE_ROUTE_RECOVERY_COMPARE_AT` in the Guardian command. Compare the results
with `python3 -B -m scripts.verify_route_recovery_schedule_comparison api.json guardian.json`.
The snapshots are separate: a changed release, time or checkpoint digest is
not parity evidence. The verifier requires a nonempty due set with identical
ordered decisions. Neither command sends probes or writes checkpoints.

The database preview login is a separate declaration-only release. Provisioning
requires the empty writer standby, binds the login to an immutable Secret on
the declared CNPG cluster, and verifies access to only the two schedule
functions within the recovery schema. It does not install a projection,
expose the node function, or grant a checkpoint or writer capability. A
projection and an isolated comparison runner are separate prerequisites.

The projection installer uses a different declaration-only release and login.
That login has only execution of the projection compare-and-set function, not
the preview, node, authorization or checkpoint functions, or any table grants.
The database refuses installation without a matching, unexpired authorization
for the exact envelope and its still-active source. Provisioning the login does
not authorize or install a projection or change writer ownership.
The one-shot signer (`fugue-api sign-route-recovery-projection RELEASE_ID VERSION FENCE`)
verifies the pinned artifacts and accepts a dedicated Ed25519 seed on private
standard input. The release authority uses
`fugue-api authorize-route-recovery-projection RELEASE_ID VERSION FENCE` with
the envelope on stdin, the verifier public key and a separately configured
`FUGUE_ROUTE_RECOVERY_AUTHORIZATION_DATABASE_URL`. Its declaration-only
database login can read the three pinned signed artifacts via a scoped
function and record the expiring allowance via a second function. It has no
direct table grants, projection installation, or checkpoint functions.
The command independently derives the canonical envelope and authorizes only
the exact bytes and current source for 90 seconds. The installation-only login uses the same envelope with
`fugue-api install-route-recovery-projection` and
`FUGUE_ROUTE_RECOVERY_INSTALL_DATABASE_URL`. An exact retry within the window
is harmless; replacement requires a newer active fence. Do not give the
preview role any signing seed, authorizer or API database credentials.
None of these commands run by default; production invocation needs its own
declarative orchestration and credential bindings.

The schema migrator installs the supporting objects as an empty standby in
one transaction. It never creates a runtime login, grants a privilege,
attaches a trigger to shared metadata or initializes an owner or projection.
Unexpected default grants or an unknown existing schema abort installation.
The previous schema image can run with these additive objects still present.
Only a separately verified ownership transition may attach the legacy-write
trigger or move a checkpoint.

### Passive ASN diagnostic identity standby

The initial `observation-identity` Deployment is an isolated denial target, not
an enrolled production signer. It has no Service, token projection, RBAC grant,
credential mount, enrollment bindings, or database access. Its in-memory
HTTPS leaf is not a Fugue trust root and cannot issue diagnostic certificates.
The existing routing, captures, and persisted writer are unchanged.

The declarative release checks the exact image and Pod ownership, the live
credential-free template and isolation policy, and both HTTPS readiness and
enrollment denial through a tunnel to that Pod. First-release rollback has no
previous signer to restore. Trusted enrollment, consumer wiring, and transfer
of the persisted writer require separate releases and their own evidence.

The enrollment rehearsal uses a disposable Kubernetes API server and genuine
Pod-bound tokens. The issuer fixture has only TokenReview and namespaced Pod
and ReplicaSet reads. It proves that the approved Deployment gets the exact
Pod-scoped server certificate, while wrong audiences, missing Pod bindings,
and unapproved workload or image identities are denied. Both the Pod spec
and the running container must report the same permitted named image digest.
The renewal helper cannot block container startup: it may enroll only after
the container is running, including before readiness. A second workload
obtains its observer certificate through real TokenReview and mutual TLS
admits only the designated GET. The Front certificate cannot be used as an
observer client, and a certificate minted for the original Pod cannot answer
as its replacement. This rehearsal uses synthetic serving payloads and a
local TLS listener; it does not prove the production network policy or
serving workload enrollment.

The observation worker can run a disabled-by-default collection shadow.
Configure its credential directory, separate CA file and watched namespace
using `FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_CREDENTIAL_DIR`,
`FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_CA_FILE` and
`FUGUE_OBSERVATION_PASSIVE_ASN_SHADOW_NAMESPACE`. This path does not extend
the serving API, acquire its scheduler lock, write a Passive ASN checkpoint,
or collect when the committed owner is not the API. It requires the bounded
owner, route inventory, signed client mapping, DNS candidate, sample window
and classification witness database functions, not direct consumer table
access or checkpoint write permission.
The shadow's sample port is restricted even if its caller is replaced: it
requires a read-only repeatable-read transaction, the exact current witness
under API custody, and healthy Edge IDs in the corresponding fresh route
projection. It does not grant the general historical sample reader. Do not
grant the shadow database entry points until the exact worker image and its
rollback floor are verified for the canary.
It reads Service, Pod and EndpointSlice metadata in the declared namespace
and individual Node metadata for DNS, without Pod proxy or Kubernetes write
access. Direct diagnostic connections require mTLS and an EndpointSlice
address for the selected local Pod. Replace or change the selected metadata
during a read and the result is discarded.

`/passive-asn-shadow/metrics` exports aggregate collection and classification
states and timestamps, not samples, endpoints, policies or digests. A stale
projection, empty fleet and incomplete pass are distinct.
A DNS journal read, wire-verified receipt and ASN-verified receipt are
separate counts. The API may commit a bounded classification witness along
with its existing checkpoint. The worker replays the two closed windows from
the API's reference time; only the same serving identities, ordered samples
and mapping (including the parsed bulk RIPE contents when applicable) can
yield a match or a decision mismatch. Missing, capped, stale or changed
inputs do not count as parity. A match with no actual comparison, transport
completeness and classification parity are separate signals. None checks the
retained checkpoint transition, DNS decision parity, or authorizes a writer
transfer. Enabling a production canary still requires Pod-scoped enrollment,
explicit production network policy, and a separate declaration leaving the
API as writer.

For read-only comparison, `scripts/passive_asn_comparison_access.py` builds
the database grant and its exact compensation. The release must verify the
running Worker and rollback floor before granting schema usage and only the
six read functions. The transaction rejects excess rights and leaves the
checkpoint owner unchanged. Compare against the Pods selected by production
Front and public DNS Services, not ready but unselected candidates. A current
usable diagnostic identity is required to read a backend; a comparison
snapshot is neither evidence of continuous certificate renewal nor a
substitute for DNS decision parity.

The production Passive ASN handoff skips the separate full-lifetime
certificate renewal observation. The renewer stays enabled, and the trial
still requires a usable credential on the exact live Worker. Record the
observation as skipped, not as successful renewal or permission to transfer
checkpoint ownership. If the preflight is blocked on serving admission, its
standby receipt records the selected Service, EndpointSlice, Pod, DaemonSet,
and running image when two Kubernetes reads agree. Those identities are
diagnostic inputs for a separate backend release. The blocked preflight still
grants no comparison access.

The checkpoint package owns the persisted-state transition, including retained
comparisons and cohorts, fleet windows and bootstrap history, and DNS proof
inheritance. The API calls it under its existing fenced update. An observation
can now replay the same transition independently of the API, but the package
has no storage authority and this step neither starts a production comparison
nor enables a new writer.

The dormant Observation Worker storage port acquires the scheduler, writer and
checkpoint fences in a single read-committed transaction. It inserts only closed
Front samples, computes the two windows including those inserts, and advances
the compatible checkpoint atomically. A duplicate, stale or denied pass is a
no-op; failure rolls back samples with the checkpoint, so the replacement worker
can retry from committed state. An isolated pass now connects the bounded
inputs and backend readers to this port. It checks ownership before collecting,
keeps the API's exploration holds when Front feedback is missing, and passes
only closed Front samples. Its read-side owner is not a write authorization;
the transaction must still admit the pass. A separate scheduler can run this
pass at the incumbent five-minute cadence and report its local outcome
alongside the durable owner and cursor. A replacement reads the same cursor
before retrying; a failed pass leaves it unchanged and a second process cannot
commit again in the same five-minute bucket. The scheduler is not
wired into the production Worker binary. Its exact staged comparison image,
database grants and writer ownership are unchanged.

Derive that target set independently from the current route and DNS mapping
authorities. `scripts/passive_asn_serving_evidence.py` checks each selected
Service, its local ready EndpointSlice and the owning workload. Before granting
comparison access, check that the current meaningful API reference has a fully
admitted serving fleet. After rollout, the runtime proof brackets the Worker
metrics with independent fleet observations and rejects a smaller comparison
or a changed serving fleet even when the Worker reports a classification match.

Before admitting the staged Worker to the issuer, render a separate immutable
binding with the exact staged digest and the current enrollment-only digest
as its rollback image. Keep the prior binding, backend identities, network
peers and permissions unchanged. The rendering check alone does not verify an
image artifact, roll out the issuer or confer comparison data access.

The separate Worker deployment lane stages the exact comparison pod without
provisioning any capabilities. It verifies the old enrollment-only deployment,
denied permissions and current API ownership before applying its single
release, then verifies continued heartbeat retention. To verify a staged
Worker before granting reads, use
`python3 -m scripts.verify_passive_asn_comparison staged --help`. The check
binds the current Pod to the exact component artifact and the enrollment-only
rollback, then checks effective database and Kubernetes denials and fresh
metrics showing zero backend reads. An explicit current credential observation
does not reopen the skipped continuous renewal window.

Later backend-only issuer releases preserve the exact comparison Worker and
its enrollment-only rollback image, and retain all previously installed
binding maps unchanged. They verify a currently usable credential on the
same live Worker across the issuer release, and still grant no comparison
data access. Do not treat issuer admission as a successful comparison.

Before requesting a trial, `python3 -m scripts.prepare_passive_asn_trial --help`
describes the read-only preflight. Supply the exact issuer OCI receipt and the
comparison Worker's OCI and no-grant stage receipts from their original Actions
runs. The preflight checks the running issuer and its rollback against Git,
the independently discovered serving backends, and the exact staged Worker
with a current usable credential and denied access. It neither grants access
nor starts a comparison; it does not repeat continuous renewal observation.

For an otherwise unisolated DaemonSet, `scripts/passive_asn_backend_policy.py`
plans a diagnostic ingress policy against the current Pod inventory and existing
policies. It preserves the explicitly reviewed public and health ports, adds
TCP 9443 only for the same-namespace observer selector, and rejects an existing
additive ingress policy that could invalidate the plan. The policy does not
replace mutual TLS. `scripts.test_passive_asn_backend_policy_k3s` exercises the
DNS policy with real traffic in an explicitly selected disposable K3s container;
it does not replace the production endpoint and rollback checks.

`scripts/passive_asn_inventory_access.py` plans the corresponding Worker
inventory grants: namespace-local Service, Pod and EndpointSlice lists plus
`get` for the explicitly reviewed DNS Node names. It grants no Pod proxy,
secret reads, wildcard Nodes, watch, or Kubernetes writes. Kubernetes binds
this access by account name, so the release must verify the expected account
UID against the cluster, check effective permissions, and remove the exact
bindings during rollback rather than relying on account replacement.

The bounded comparison helpers in `scripts/passive_asn_comparison_trial.py`
and `scripts/passive_asn_inventory_release.py` stage those grants only after
verifying the denied Worker, then revoke both grants after a match or a
failed comparison. An immutable, cluster-bound singleton journal records the
exact run attempt, database credential incarnation and reviewed inventory
before either grant. Recovery closes the journal with a UID/resource-version
precondition, which prevents the original executor from arming another request.
RBAC names are scoped to the journal UID. Creates have no subjects; only a
separate conditional patch can enable a binding. Compensation removes bindings
first with UID/version preconditions. A late patch cannot change a deleted or
recreated binding, and an unacknowledged create can leave only inert objects
under the closed attempt's names. It cannot affect a later attempt. The
database revokes the six entry points and closes the exact journal UID under
the writer lock in one transaction, even if the original grant did not arrive.
The journal is released only after both revocations are checked. The
production comparison and recovery entry points share the Worker rollout
concurrency group. The journal has no time-based takeover or expiry.
Schema installation grants no role access and does not transfer custody.
Comparison metrics must come from a collection
that started after the current database grant was confirmed, not merely from
a recent result. Give the staged Worker up to 60 seconds to publish that
first pass; reject an unsuccessful fresh pass rather than waiting for a later
match. Verify the same selected Services and Pod identities from the denied
standby check through collection, and recheck the issuer, diagnostic processes
and NetworkPolicies before accepting the match. This checks the comparison
result, not certificate renewal. A matched
classification is not DNS decision parity or proof of ownership transfer.

The production workflow can run the no-grant preflight on a declaration-only
push to `deploy/environments/production/passive-asn-trial/preflight.json`.
Use schema `fugue.passive-asn-trial-preflight/v1`, the exact `issuerRevision`
and its `issuerRun`, and an integer `attempt` (1–100). The job fetches the
original issuer image receipt, Worker image receipt and verified Worker
staging result. It rejects stale input and publishes evidence only after
verifying the current serving fleet, usable credential, and denied shadow
access. A full pass also checks that the durable trial ACL fence is installed,
the worker's database reader has no open attempt, and the cluster has no
outstanding trial journal. The resulting idle-custody observation is not a
lock or proof of recovery. This job cannot grant permission or transfer
custody and does not observe across a certificate lifetime.
If the serving authorities select a Front or DNS backend without unique
diagnostic admission, the preflight still fails. A separate blocked-standby
receipt can verify the unchanged Worker, current usable credential, denied
comparison reads and API custody. It is not a preflight pass or trial grant.

When a selected DNS backend lacks admission, a declaration in
`deploy/environments/production/dns-transport/standby-observation.json`
can collect exact predecessor evidence without changing DNS or granting any
trial access. The DNS transport lane reads the named DaemonSets, their Pods,
Services and EndpointSlices twice. It emits a predecessor only for a stable
unselected workload with pinned process images and matching release metadata.
A Service selection, including a diagnostic-only listener, is not an idle
slot. The receipt does not authorize rollout, publish an ACME challenge or
replace the subsequent exact predecessor and wire checks.
An isolated DNS stage can add the diagnostic sidecar and a distinct optional
signed ACME projection in the same standby rollout. The staging verifier
requires the current public signer and an unused ConfigMap name. Only the DNS
container mounts it; staging does not create the ConfigMap, issue a challenge,
admit the diagnostic identity or change either public Service.

After serving fleet admission is proven, request a single comparison with a
separate declaration-only push to `deploy/environments/production/passive-asn-trial/comparison.json`.
Use the same fields as the preflight with schema `fugue.passive-asn-production-comparison/v1`.
The production job repeats the live preflight immediately before granting reads.
An Actions rerun cannot grant again; a new comparison needs a new declaration.
Success requires both grants to be revoked before publishing the comparison
receipt. An ordinary failure retries cleanup. If the runner is lost, submit
only `deploy/environments/production/passive-asn-trial/recovery.json` with
schema `fugue.passive-asn-production-recovery/v1`, the original `trialRevision`
and `trialRun` (the numeric run ID as a string). Recovery validates the original
production attempt and reconstructs the exact cleanup identity from Git, not
the current fleet or expiring artifacts. It cannot grant access, rotate the
credential, or change the writer. While revocation is unproven, the journal
must not be removed or replaced.

The worker has a dedicated ServiceAccount so the signer can pin a unique
account UID before the enrollment release. Standby gives that account no
RBAC, no projected token and no diagnostic credential or signing material.
The Pod and account both disable the default token mount; publishing the
account is not approval to contact the Kubernetes API or enrollment service.

The first enrollment canary should bind only its exact namespaced workload,
service-account UID, owning workload UID and immutable image. The release
separates issuance from consumer connectivity. The issuer-only atom checks
the real Pod-bound observer using an authenticated Pod tunnel from the
release runner. It must issue a short-lived client leaf and reject the wrong
audience, an unbound token, and unauthenticated or non-enrollment requests.
It does not mount any token on the observer. The first consumer rollout can
run in `enrollment-only` mode. Only the renewer receives the Pod-bound
enrollment token. The worker verifies the local leaf against the separate
read-only public roots, receives no Kubernetes API token, and makes no
shadow database, diagnostic, or RIPE query. Its enrollment metric does not
announce a successful collection. The subsequent comparison atom must
demonstrate an actual diagnostic GET from the approved observer and reject
unadmitted peers, other paths and connections without its identity. Only the
issuer needs the signer key. Verify the isolation of the rollback template
and confirm the committed API owner before and after the canary. Expanding
to serving Front and DNS Pods, comparing observations and transferring the
writer are separate release transitions.

If the enrollment-only rollout reached a Ready Pod but its declarative
release receipt could not prove either convergence or compensation, keep the
existing verified monitor as the rollback floor. An explicit failed-release
successor must prove the original execution and terminal artifact digests,
both running image identities, denied shadow access, and the exact monitor
before replacing the failed Pod. Capture retention progress from the live
Worker, not the older rollback image. Only a new verified release and a
fresh, durable retention pass from its replacement Pod can unblock enrollment.

Issuer key material uses a create-only, generation-specific immutable Secret
bound to the declared cluster and namespace incarnations. The matching
immutable ConfigMap contains only the two public roots. The HTTPS endpoint
and the diagnostic leaves do not share a signer; the HTTPS root private key
is never retained. Retry may finish projecting public trust from an already
created Secret, but must refuse missing keys under an existing trust name or
any divergence. The runner must not place either private key in Git, logs,
release manifests, or uploaded evidence. Rotate trust in a distinct generation
before expiry; old consumer trust must remain usable until migration settles.
An unsuccessful issuer rollout can reapply the exact deny-all predecessor
and remove only the Service and authorization objects created by the forward
atom. A provisioned trust generation can remain for a retry, but the
rollback mounts neither its private material nor an API token. A leaf issued
before rollback expires within ten minutes; this first atom activates no
consumer that would trust that leaf.

`fugue-observation-identity bootstrap-material` prepares time-limited trust
for one exact Kubernetes Service DNS name in a fresh private directory.
The HTTPS endpoint leaf and the diagnostic CA have separate keys and
independent roots; the HTTPS CA's private key is not persisted. This
command never publishes configuration or enrolls a workload. An enrollment
release must never include the generated private files in Git, rendered
release manifests, release artifacts, or logs; only the pinned issuer may
receive those keys from its scoped Secret. Rotate the trust before expiry
under a separately verified overlapping trust transition.

Mount the public diagnostic root read-only from a separate ConfigMap volume
in the worker and the renewal helper. Pass that path to the helper with
`--diagnostic-ca`. The private bundle directory is an
independent volume which only the helper may write, and cannot supply a
replacement trust root. Only the helper needs the separately mounted
enrollment-audience token. The first credential-only Worker release
intentionally keeps the issuer bound to the previous image. It checks the
replacement and both running images, requires a fresh checked-but-unusable
leaf signal, and preserves the old Pod template as rollback. Continuous
observation normally checks leaf usability across its maximum lifetime after
a separate exact image admission. A usable credential does not prove inventory or live workload
reachability, or that either classifier made the same decision.

The binding-only admission uses the verified replacement Worker's immutable
image and the existing workload and ServiceAccount incarnations. It retains
the old immutable binding for rollback and does not change the trust roots,
network policy, Worker Deployment or database grants. Binding verification
checks the exact selected issuer Pod, the previous binding on issuer rollback,
and the unchanged Worker processes. The separate continuous observation is
skipped for the explicit Worker revision, image and Pod UID in
`worker-binding-v2.json`. The binding evidence records the skip, not a renewal
success. Runtime renewal is unchanged; the Worker has no Passive ASN data
authority and the API remains the committed writer.

A subsequent binary-only issuer release must keep the entire active resource
set and its rollback binding unchanged. It checks a currently usable Worker
certificate before and after delivery, not the skipped continuous window.
When both pinned Front processes already mount the same declared node-local
activation directory read-only, a separate probe listener may use a bounded
Job to obtain an independent file snapshot through the terminated Pod status.
The Job has no credential or listener, mounts only the existing file
read-only, and uses the already running immutable image on that node. Both
processes must still agree with the disk evidence; a cached Ready response on
its own is not evidence of durable activation or permission to change the
public listener.

The diagnostic helper may share a Front or DNS server bundle (never the
Worker client key) with a sibling container through a dedicated Pod volume.
This does not admit a Front or DNS workload; backend identity, network
policy and actual read-only comparison require their own releases.

The separate backend admission uses a new immutable ConfigMap. It adds only
the verified Front and DNS Pod identities and their exact issuer ingress
selectors. The current Worker binding, CA, signing keys and issuer RBAC do
not change. The release verifies that the backend processes and private
NetworkPolicies stayed in place, that the current Worker certificate is
usable with collection disabled, and that the issuer can roll back to the
previous binding. Each subsequent batch must preserve the admitted backend
identities and selectors, use a fresh immutable map, and retain every
previous map unchanged. This is not evidence of a diagnostic GET or comparable
production classification. Those checks must use the backends selected by
the actual serving Services, not dormant standbys.

When adding isolated DNS servers, verify their terminal releases and
prove absence from Services, EndpointSlices and host listeners. An existing
Front without diagnostics must still prove its selected endpoint, current
release and single, credential-free process. It cannot match any admitted
identity or selector. Keep this evidence separate and stable across delivery.
Every serving DNS server and a serving Front must already have diagnostic
coverage. A full comparison continues to require every serving backend.

Additional dormant backends can be staged after the first admission without
changing who the issuer trusts. Pin the running issuer revision and image,
the active immutable binding contents, and the existing admission's renewer
image. Refuse to stage a backend already present in the issuer binding.
An unselected Front rollout can require a target-node image check before
replacement. A short-lived Job runs only a fixed no-op from the exact candidate,
helper and rollback images, with no mounts, token or listeners. Keep the
independent serving selection and old-connection checks after image preparation.
A successful image check does not establish Front readiness or diagnostic
admission; a failed check must leave the original Front intact.

Front selector replacement for a node Worker Front with diagnostics must
declare its exact Front and renewer images and the trust projection. Validate
the diagnostic overlay with the same renderer used for dormant staging, then
apply the existing fixed activation and journal mount checks to the remaining
Front. This does not authorize extra writable host state or allow the renewer
to receive the activation mount. Keep the existing live route, connection,
endpoint and rollback checks; diagnostic admission alone does not select a
serving Front.

### Automation Shadow compatibility

The API-owned scheduler saves completed policy windows to PostgreSQL under its
writer fence. A replacement loads that cursor. Admin replay still uses the
existing HTTP and audit contracts. An independent worker uses narrow PostgreSQL
capabilities and read-only request outcomes. Its writes must originate on the
same PostgreSQL session that holds the scheduler lock.

The elected Controller publishes the app revision hash and readiness for
applications with active shadow policies. Changes to the source app row
invalidate the projection in the same transaction. The publisher rebuilds
missing summaries in bounded pages with a committed scan position. A busy app
or invalid record is retried on a later sweep. The worker can read only these
summaries. New worker intents also check that the summarized revision and
readiness still match in the intent transaction.

The worker can take ownership after it can publish the same durable records,
including action decisions and audit events. The separate handoff checks that
both the serving API and its rollback image honor the writer fence. Only one
owner can commit scheduler work, including during an API image rollback.

The Controller also projects the signed restart gate. Its projection expires
within two minutes, or sooner if the backing verified artifact expires. A
change to the backing snapshot or content invalidates the projection on read.
The worker applies its configured kill switches to that projection and never
loads the artifact signing key. It reads the evidence columns of
`request_facts` with a dedicated ClickHouse identity. The credentials and user
name are stable across ClickHouse Pod replacement. A scheduled reconciliation
restores the account on the replacement without changing the analytics
workload or restarting it.

During standby, the worker's readiness checks authenticate to both databases
and validate the projected gate. The shared database owner fence blocks its
writes until the explicit transfer. Successful and failed passes are recorded
separately after the cursor commit so a restart can be compared against durable
progress. A pass interrupted after an intent or held dispatch commit retries
the same key. A previously uncommitted expired intent is skipped and cannot
block later windows.

An isolated API or Automation Shadow worker release can request continuity
evidence by changing `deploy/releases/automation-shadow-worker/continuity-observation.json`
with the matching single-component release intent. This does not transfer
ownership. The release observes the exact predecessor, the unchanged peer,
and the verified rollback. After the predecessor Pods are gone, the scheduler
must commit fresh progress while the database lock is held by the expected
worker Pod. An empty policy inventory proves scheduler continuity only, not
replay of a real policy window.

Production disables the legacy scheduler on both API replicas and keeps the
worker as the writer. The API-only retirement adds
`"apiSchedulerDisabled": true` to its continuity request and checks each new
API Pod's enabled, active and leader metrics. API reads and admin replay are
unchanged. An API-only installation without the worker can still use the
compatible embedded scheduler. To recover production ownership to the API,
first restore and verify scheduler capability on both the serving API and its
recorded rollback template; the handoff refuses to transfer ownership without it.

### Signed heartbeat audit retention

The API continues to authenticate and append component heartbeats. The
Observation Worker owns only retention after the database handoff. Each batch
verifies signatures and the contiguous chain prefix, preserves the replay
head and minimum audit history, and commits the cursor, signed anchor,
deletion and progress together. A busy lock or a failed transaction is retried
without advancing the committed cursor. An invalid signature or gap leaves
the affected events intact and increments the durable integrity metric.

The worker mounts a domain-specific verification key projection and uses its
own restricted database role. An API deployment reconciles the key projection
before rolling the API. The worker reloads the projection on subsequent passes.
Both compatible releases are first observed while the API still owns
retention. A separate declaration pins the serving and rollback artifacts and
checks the live policy, database fence and independent scrape. Ownership
moves once, under the same PostgreSQL advisory lock used by both binaries.
The receipt must show a new committed chain batch under the worker owner.

Retire the API timer only after that receipt. Keep the local storage
diagnostic's `observation_retention` field: the API reads the redacted,
committed Worker progress view on demand with a bounded timeout and reports
an unavailable projection explicitly. The API receives schema usage and
view SELECT only, not the maintenance function privileges. Worker totals
are reported separately from the API's process-local deletion counters.
Observe a fresh Worker commit after both predecessor API Pods have exited.

### Certificate issuance compatibility

The issuer runner uses the existing HTTP-01 and DNS-01 contracts and the
existing durable state. While the API remains the configured executor, the
certificate and DNS proof transactions verify the same writer, policy,
domain and attempt lease before committing. DNS proof cleanup checks the
specific persisted proof version so a delayed attempt cannot delete a newer
proof. Each attempt holds a persisted lease for longer than its bounded CA
and challenge work. The independent issuer must be able to read back a
known order and retain the private key used for its CSR. When the result of
creating a CA order cannot be established, keep that domain on hold until
the order is reconciled. Existing certificates must remain available and
issuance for other domains must continue.

A first standalone release runs in standby using its own PostgreSQL login
and the exact capability installer rehearsed in CI. It can read the active
policy and owner. PostgreSQL refuses its attempt-state, certificate and DNS
proof capabilities until ownership changes. The Pod has no service-account
token and uses its own health and reconciliation metrics. The release
records the settled Pod image and a fresh standby poll. The old API remains
the executor and keeps the persisted order format readable by API rollback.

The transfer is a separate declarative release. It checks the exact running
and recorded rollback worker, the API and its recorded rollback, and the
declared primary. PostgreSQL waits for a free writer lock and refuses the
transfer while a persisted attempt is live or has only just expired. The
transfer atomically protects the owner and private attempt records against
writes using the API's login. The independent worker must then observe the
new owner and start an active pass after the recorded transfer time. The
receipt records these two facts separately because an ACME server or DNS
authority may still be processing an individual order. API policy, challenge
and certificate-serving routes continue to use their existing contracts.

The API cleanup removes the issuance timer and runner from its binary. The
release records the ready issuer Pod and active-pass timestamp, replaces both
API Pods, then observes a later active pass from the same issuer under the
same transfer record. The verified API rollback image retains the database
fence around its legacy issuer. The worker continues to use the persisted
lease and order state when its Pod is replaced.

### Verified external CNAMEs

The optional `verified_external_cname` policy enables HTTP-01 issuance
and renewal for external CNAMEs. The binding must be verified, DNS must be
ready, and its target must match the tenant and application's dedicated
label under the configured `target_base`. Explicit entries take precedence.
Importing a certificate removes the binding from automatic issuance.

The API stores the declaration and the resulting domain list together.
Policy publication includes existing bindings. Subsequent claim, DNS,
import and deletion transactions update membership without advancing the
admin generation. The admin GET returns the declaration for comparison
with Git. The restricted issuer and its database checks use the concrete
list and verify current ownership before publishing a certificate.

Before enabling the policy, verify that port 80 forwards HTTP-01 requests
for hosts awaiting their first certificate. An unknown token should return
404. The issuer checks the actual proof on every configured entry and
every public address resolved for the hostname before contacting the CA
to validate it. Verify the certificate and the application over HTTPS
after the edge has consumed the route.

### Backup inventory compatibility

The API writes a backup-specific copy of each storage credential in the same
transaction as the existing encrypted value. A bounded release backfill adds
copies for existing backends. Each copy binds the backend, tenant, secret ID
and exact original ciphertext revision. The inventory worker only receives
the backup key and its database login. After a legacy rotation its credential
read fails until that version is backfilled, so it never lists with a stale
credential. A rollback-compatible API release must keep the dual write once
the worker owns inventory.

The inventory runner is shared between process entrypoints. The API still
reads the existing checkpoints when answering backup usage requests. It
remains the inventory writer until a worker can list all configured backup
namespaces with equivalent access and continue from the existing checkpoint.
Both live processes and their actual rollback images must pass the same
checkpoint and credential checks. Only the standalone handoff declaration
changes ownership in production. The writer switch takes the exclusive
form of the API page lock, then the worker commits each successful listing
and its progress in the same transaction. A retry checkpoint records the
failure and its next attempt without counting a successful listing. The
worker's next process reads the cursor and retry time from PostgreSQL.

### Backup execution compatibility

Backup submission still creates the same run and serves it through the same
HTTP routes. The executor owns the Kubernetes coordination lease, when
required, and the durable run claim and heartbeat. Each run attempt takes a
shared session lock on `backup-execution/owner/v1` before it can touch the
Kubernetes Lease and holds it through release. A separate per-run lock blocks
stale-run recovery while the attempt can still perform effects, and each
claim gets a distinct token for heartbeat, artifact registration and finish.
Those transactions also check the persistent owner. An absent owner means
the API is the writer. The API's wait option follows an accepted ordinary run
through queueing and execution, and can follow a coordinated run through the
same states once the worker has taken ownership.

The standby worker uses a dedicated database login and can only read the
owner and Kubernetes Lease. The enabled worker adds the scoped cleanup
capabilities, bound backup credentials, and a separate read-only PostgreSQL
login for the control-plane export. While the owner is API, the worker remains
ready and does not scan or execute work. A second enabled rollout establishes
an executable rollback image before transfer.

The handoff takes the owner lock exclusively, drains the legacy cleanup
locks, and verifies that no running claims or Kubernetes backup Lease holders
remain. The Lease read occurs while the database blocks old admission. Both
active and rollback releases must preserve their role in this transition.
Successful worker queue scans commit the Pod UID and database timestamp, so
replacement can be verified by a new scan from a new Pod under the same owner
record. Individual runs retain independent completion, retry and artifact
records. The first worker scan confirms the scheduler's database progress.
Before removing the API execution loop, the release checks that the current
worker completed a recent scheduled or retried application PostgreSQL backup
after transfer and registered an active, non-empty artifact for that run.
This does not perform a restore or trigger new production work. After the API
rollout the same worker must commit a fresh scan independently of the API Pods.

After transfer, backup routes submit the same durable runs and the `wait`
option reads their status until completion or the request deadline. The
production API deployment explicitly sets `FUGUE_EMBEDDED_BACKUP_EXECUTION=false`;
API startup does not consult backup ownership. The standalone default stays
enabled for Helm installations with no worker, and the durable owner still
fences legacy attempts and rollback images. The API keeps the storage-maintenance job
queue until its separate migration. In a worker-owned deployment its
backup-cleanup job reports remaining candidates as the worker processes them.

### Storage maintenance compatibility

`storagemaintenance` owns queue scheduling, workspace retirement execution,
object GC, and idle multipart cleanup. The API retains authorization, preview,
durable job submission, and status reads. Synchronous administrative GC keeps
its existing contract and shares the same reference lock with retirement.

The compatible API still runs the background queue under the legacy
`fugue-storage-maintenance-v1` advisory lock. Under that lock it reads
`storage-maintenance-writer/v1`; missing or `api` retains the current writer,
`worker` suppresses API execution, and invalid or unreadable ownership fails
closed. This release does not write the owner record or start another executor.
A transfer cannot proceed until a scoped worker exists and both the actual API
releases and allowed rollback images enforce this record; a pre-fence rollback
is not eligible. Existing queue leases, retirement cursors, and retry state
remain the recovery source.

The scheduler advances workspace retirement through its locked queue. The
snapshot release and grace checkpoint commit together on the elected
PostgreSQL session, as does the final workspace metadata deletion. Losing
that session prevents the old pass from committing either transition through
the connection pool. A separate reference lock still protects the
shared-reference checks around object deletion. This does not fence a
provider request already in flight, and does not transfer ownership or make
an old API lacking these changes safe to roll back to after a future transfer.

Idle transfer cancellation and plan cleanup also write through that session.
Cancellation only changes an observed, still-idle upload or download; it
leaves the multipart handles in place until provider cleanup succeeds. A
replacement can retry the original abort without issuing a new transfer.

The workspace-maintenance standby schema installs only the transfer-expiry
queue capability. The worker-side queue runner claims and completes a job
on the same session that holds the legacy maintenance lock, with an exact job
version, a session-bound completion token, and a persisted retry deadline. A
lost session cancels the executor's context and prevents completion; the
replacement still waits for the persisted lease. The physical executor is
separate from the queue: preview lists metadata only, while execution can
retry an abort against the original provider target and clear only the exact
persisted cancellation after cleanup. The transfer-expiry adapter uses
separate, ungranted schema routines on that same claimed session. They
expose only candidate versions in preview, and in execute mode serialize
cancellation and plan clearance with foreground reference changes. They
return only the handle data needed for an abort, never backend credentials.
The worker still needs an independent resolver with credentials scoped to
the original physical location: a historical backend ID alone does not prove
the bucket, endpoint or prefix. Unresolved uploads retain their handles.
The schema also reserves an ungranted upload-origin ledger. Its exact plan
version and multipart handle identify one immutable, non-secret commitment
to the physical location. Only a claimed execution session can resolve that
commitment for a still-pending cancellation. It does not backfill legacy
uploads or prove that a newly configured location matches them. The API
records newly opened multipart handles from the actual S3 client's routing
configuration in the same transaction as the plan. This includes handles
opened by an authorization refresh, but never merely resumed or supplied by
a client. Neither credentials nor the commitment enter the HTTP response.
An unrepresentable placement remains unproven without changing the foreground
upload contract. An upload created at the provider before an interrupted
database commit can still require provider lifecycle cleanup; never abort a
handle on the assumption that an ambiguous database commit failed.
No worker login, resolver or production entrypoint is installed. The queue
cannot claim retirement, GC or backup jobs. Only the schema initializer
commands link the installer; schema installation grants no access and changes
no ownership.
Do not set the workspace owner to `worker` until the independent executor can
resume all three workspace job types and physical storage access is verified.

The queue dispatch and Longhorn recovery checks can run outside the API
package. Until ownership is transferred, the compatible API invokes them
through the same queue runner. A separate executor must also distinguish S3
objects from API-local blobs. Before handing it a reclamation job, resolve
the workspace's current and migration-source backends as well as any
retirement inventory. An unresolved backend or a local blob directory the
executor cannot access does not establish that an object is absent.

Backup retention, Longhorn reconciliation, and backup cleanup reports can be
claimed separately from workspace GC, retirement, and transfer expiry. The
API reads `backup-maintenance-writer/v1` under the same legacy lock. With no
record or with `api`, the API still schedules and claims the backup jobs.
With `worker`, it claims only workspace jobs. An invalid backup owner fences
the backup jobs and reports the error independently of workspace work.
Keep the backup owner with the API until both the serving API and its real
rollback image enforce this separate fence and the replacement can run the
three backup operations with scoped access.

The API's queue claims, periodic submissions, result updates, backup retention
transactions, and Longhorn recovery commits use the same PostgreSQL session
that holds the legacy lock. A lost session cannot continue these writes on
another connection. Foreground submission remains independent. The backup
execution worker starts with the maintenance capability installed and the
owner still set to `api`. The next independent worker rollout verifies the
maintenance switch in both the serving template and the actual rollback
template while the API remains the maintenance owner.

The handoff transaction waits for the legacy API maintenance lock and the
worker fences. It changes the owner and inserts a durable retention preview
in the same transaction. The preview checks the worker path without expiring
backups. The independent worker rollout then waits for a global retention job
created and completed after the replacement is ready. An API release can
opt into workspace-only background execution after that witness. The existing
HTTP routes still submit and read backup maintenance jobs. The cleanup rollout
verifies that the same worker creates and completes another retention job
after both API Pods are replaced. The persisted owner remains in force on API
rollback.

### Hosted DNS flattened answers

This handoff only moves the periodic refresh of derived hosted DNS answers.
The API still accepts DNS record intent and reads the stored result. Signed
platform capture and publication are a separate authority path and do not
consume the worker's cache as proof of a fresh observation.

First release the worker in standby. Its restricted database login can call
only the hosted DNS functions, and while the owner is `api` those functions
do not expose the work page or allow its completion. Next release the
compatible API, which checks the owner under a shared transaction lock before
committing a derived answer. It can only update the exact observed record
revision in an active zone; a concurrent intent change wins.

After ownership transfer, the worker reads at most eight records after the
durable cursor, resolves them outside the page transaction, and commits
derived results and the next cursor together. A failed or interrupted page
leaves the old cursor intact. The next worker resumes from that checkpoint.
The separate publication path retains its existing inputs and retry rules.

Do not transfer ownership on either compatibility release. First verify
independent monitoring and confirm that both live images and their actual
rollback targets respect the database owner. An initial worker's empty
rollback and an API rollback that predates the fence are not eligible.

### Storage lifecycle audit worker

The `fugue-storage-audit-worker` candidate requires its own database login.
That login can invoke a fixed sampler and read the redacted progress view;
it cannot read the underlying business tables, fetch archive bodies, edit
the policy, or alter the sample. The function runs as a separate NOLOGIN role
with only the required source metadata columns and write access to its own
progress row. The administrative helper sets a transaction-local no-spill
limit without granting the caller a PostgreSQL setting privilege.

A bounded page, its four private cursors, and its attempt result are committed
together. A failed read retains the last complete sample and cursor; a
changed policy starts a fresh sweep. PostgreSQL enforces the minimum period
and keeps a missed reference unknown; no audit outcome authorizes retirement.
Reinstalling the capability does not enable it or reset its owner. A rollback
must keep the worker owner after activation; the policy can independently
disable sampling without restoring the legacy executor.

The compatibility API used `FUGUE_STORAGE_LIFECYCLE_HANDOFF_ENABLED=true`
after installing the capability with `owner=api`. Its database role received
`USAGE` on `fugue_storage_audit` and `SELECT` on `lifecycle_status_v1` in
that schema. The compatibility API checked ownership
under a shared advisory lock on the same PostgreSQL session as its legacy
read-only scan. The SQL transfer refuses to change ownership while that lock
is held. Once an API process observes `owner=worker`, it does not resume that
scan even if the status view becomes temporarily unavailable. The existing
API-local policy refresh projects the last durable sample into the unchanged
diagnostic response; neither a diagnostic request nor a metrics scrape reads
PostgreSQL. The worker exclusively exports the lifecycle metrics after
activation. The cleanup release removes the API inventory scan and its
startup flag. The API keeps its existing diagnostic response using only the
redacted status view.

The standby installer verifies the CNPG cluster and database identity, binds
a new immutable Secret to a dedicated login, and only grants the API access
to the redacted status view. An installer retry cannot replace an active
owner or a policy with a different digest. Run it only from a declarative
release; it is not an additional production release path.

First release `storage-audit-worker` on its own component lane. It rehearses the
checked-in SQL and the actual worker's restart on the pinned production
PostgreSQL image, installs the standby capability, and retains a read-only
receipt for the exact Ready workload, matching persisted policy and active
Prometheus scrape. The initial receipt must report `owner=api` and zero
committed worker passes. No API rollout is required for this stage.

Then roll out the compatible API with its gate enabled. Do not
activate until the actual deployed API and its immutable rollback target
both obey the gate, the worker's scrape is present under the namespace used
by the existing capacity alerts, and API policy and worker policy digests
match. Transfer is a separate release step. Validate a new durable pass and
the existing thresholds after transfer; do not reset the owner to recover
from a failed check. The standby release does not enable the API flag or
transfer execution. Subsequent worker image releases reuse the installed
credential and SQL capability. The activation verifier checks every live
executor Pod and the immutable release records. An initial worker install can
declare an empty rollback, which means worker removal pauses sampling until
the worker is restored. The durable owner stays with the worker throughout.
After activation the verifier checks a committed sample under the declared
policy and verifies threshold series on the worker scrape. The storage policy
job can pause sampling through its existing policy update path.

The production transfer completed on November 28, 2026 (`6df331068`). The
database recorded a successful pass after transfer, and Prometheus observed
the same standby worker as the active owner. The API cleanup publishes before
and after observations to show that the worker Pod stays up and commits a
new durable pass while both API replicas are replaced.

Before enabling, exercise the SQL, worker restart and a dependency timeout
against a disposable database:

```sh
go build -o /tmp/fugue-storage-audit-worker ./cmd/fugue-storage-audit-worker
python3 -m scripts.rehearse_storage_lifecycle_audit --worker /tmp/fugue-storage-audit-worker
```

The rehearsal locks only the worker's disposable control table after the
worker is ready. The worker stays live but not ready, retains the last
committed page, and leaves the API fixture's business rows readable and
unchanged. Releasing the lock allows one new page to commit under the same
owner and policy. This is not a production canary or rollback witness.

The PostgreSQL billing integration test uses two separate pools against the
same database. Warming the first pool prepares all four statements there and
none on the second pool. Warming the second pool directly prepares those same
four statements without executing billing. Keep the bounded warmer attached
to its API pool; it is connection lifecycle work, not a durable operation.

## First compatibility release: Edge quality rollups

The extraction leaves the deployed API as the writer and keeps its metrics
and persisted window format. It recognizes a persisted dedicated-worker owner
under the same named advisory lock used by the current deployment. No
component in this release changes that owner.

Before setting the owner, verify that every serving API revision and its
permitted rollback target honor the gate, including pods still terminating
after a rollout. The dedicated process must prove its readiness and use the
same fence before acquiring ownership. Do not reset the persisted owner on
API rollback. For future transfers, the owner check and the batch commit
must be fenced in the same PostgreSQL write transaction; the compatibility
read under a pinned session lock alone is not proof of that invariant
across loss of the lock connection. Releasing API compatibility is not
evidence that cross-process handoff or rollback has been exercised.

## Independent rollup worker

The observation worker opens only its own PostgreSQL pool. It must not use
the API bootstrap path, its Kubernetes service account token, or its admin
credentials. Both PostgreSQL writers take the same transaction-scoped
advisory lock on the transaction that commits rollups and watermarks. While
the persisted owner is absent the worker stays passive; a restart or
readiness probe never promotes it.

The next declarative rollout needs a separate database credential for the
worker, a Deployment with token automount disabled, and health/metric
collection. Grants must cover only sample reads, rollup and watermark reads
and writes, and reads from the single-row owner view. The worker must not
be granted direct access to the shared metadata table. Transfer is a
separate, privileged release action and must verify the API rollback floor and the standby worker before
changing the owner. Do not give the worker the credential used to transfer
ownership. A previous worker revision can keep running after worker
rollback if it understands the persisted owner and the same transaction
fence. A rollback must never reset the owner to let an old API run.

The release expects `fugue-observation-worker-database/database-url` in
`fugue-system`. The worker must reject the schema-owner credentials. Do
not work around missing credential provisioning by mounting the API
Secret. Provision a non-owner login through the database operator's
approved release path; verify that its credential can connect and that
it cannot transfer the owner. The observation-worker Actions lane
provisions the immutable credential and a restricted PostgreSQL login
after binding the production declaration to a ready primary and the live
PostgreSQL system ID. It does not transfer ownership.

Scrape the worker's own Pod endpoint independently of API metrics. The
configured target and a fresh rollup error-counter series are prerequisites
for cutover; those facts only prove observability while the worker is passive.
After cutover also require committed watermarks and a worker last-success
timestamp, rather than treating a Ready pod or a successful scrape as proof
of work.

An explicit `writer-handoff.json` change selects the forward-only Actions
step. It verifies the exact settled API and worker workloads, worker metrics
and fresh database watermarks before installing the fence. The transition
takes the existing writer lock and conflicting table locks without waiting;
if either is held, nothing changes and the same admitted release may retry.
It installs database triggers, changes the owner and captures the baseline
watermark in one transaction. The triggers reject actual changes from older
API binaries but still allow no-op startup SQL. A new watermark beyond that
transaction's baseline plus a new worker success sample is the completion
proof. A failed check after commit requires recovery on the worker side, not
resetting the owner to the API.

The 2026-11-27 production handoff (`55cfb6371`) switched the writer to the
independent observation worker. The `a1dc7cd9b` API rollout replaced both API
Pods while the same observation Pod stayed up and committed a new watermark.
The subsequent cleanup removes the API rollup executor and its process-local
writer metrics. API ingestion, quality reads and retired-ranking status remain
unchanged; use the `fugue-observation-worker` scrape job for writer metrics.

## Periodic quality-evidence retention: API compatibility

The API's evidence-admission transaction still enforces the existing expiry
and FIFO capacity rules when accepting a new object. Only the periodic expiry
timer may move. The compatibility build reads the owner while holding the
same transaction lock as evidence admission; an absent checkpoint leaves the
API timer active. Foreground admission identifies its own transaction for a
later database fence. This release does not create a checkpoint, enable an
independent timer, or transfer deletion authority.

Before transfer, verify the compatible API and rollback floor, then establish
the worker's standby capability and durable progress reporting. The cutover
must install a fence and switch the timer owner in one transaction. After
cutover, a pre-compatibility API binary is not a supported rollback: it did
not identify evidence-admission transactions, so the database will reject
its old delete path. A worker rollback may not re-enable the API timer.

The separately deployed standby worker only receives execute access to the
bounded expiry procedure and read access to its durable progress projection.
It cannot read the evidence table or modify the owner. PostgreSQL commits
successful batches with progress; interruptions roll back both and retries
never broaden the expiry predicate. The worker exposes these facts on its
own `/maintenance/metrics` endpoint, separate from the rollup scrape.

Keep the handoff declaration absent until both running images **and both
actual rollback artifacts** contain the compatibility boundary. The handoff
compares the pinned running workloads with the immutable production release
records and fails before changing PostgreSQL if an older rollback target
would remove admission or scheduling support. If an intervening refactor
changes the API sources, the declaration must name separately tested source
floors for the running API and its actual rollback artifact. The worker
must retain its scheduler and bounded database capability in both artifacts.
After commit, verification
requires a durable worker pass newer than the recorded transfer timestamp;
a timeout must not grant ownership back to the API.

The `acf5f7bd9` handoff switched the timer in production without redeploying
either process. The independent collector and the primary database both
reported `owner=worker`; PostgreSQL recorded batches after transfer and kept
the delete fence enabled. A zero deletion count with no eligible evidence
is a successful batch, not a missed poll. This is not yet a post-handoff API
rollout or worker-replacement test.

After every batch, verify the exact rollout and its consumer separately:
carry an in-flight operation across API rollout, restart the selected worker
from persisted state, observe one committed outcome with an old instance
present, and roll back a compatible binary without reopening authority.
Only then delete the retired startup path and unused grants, secrets and
image tools.

## Sample retention: admit before transferring

There are two legacy deletion paths: the observation-retention timer and
age-based deletes performed in sample-ingestion transactions. The
latter currently prunes edge-network samples at one hour and edge-performance
and resource-usage samples at seven days. The next owner must preserve these
effective cutoffs as well as the independent scheduled policy. A transfer
must not give the worker tenant-state rights or the heartbeat audit keyring.

The compatibility API defaults to the old paths when the sample owner is
absent. Each ingestion delete takes a shared transaction lock; ingestion
still succeeds during lock contention. Once the worker owns deletion,
ingestion instead records a monotonic cleanup cutoff in the same transaction.
That demand does not advance while a producer is idle, and its rounding can
retain extra history, never make data expire earlier. The scheduled probe
policy remains independent of these ingestion-triggered cutoffs. The API
timer recognizes the sample owner under its existing session lock and still
handles signed heartbeats. Neither API path can create the owner checkpoint.

The standby capability processes one closed target per transaction and
commits progress with deletion. It cannot read private table contents or
change writer selection through its progress view or bounded procedure. A
full batch is retried sooner to drain backlogs; each target keeps its own
retry time and database advisory lock. The worker independently reports
policy validity, writer, durable pass count, last completion and deleted rows
on `/sample-retention/metrics`. The existing PostgreSQL schema bootstrap still
uses the API's ownership of these tables; revoking permanent DDL/DELETE
capability requires migrating that bootstrap authority, not just disabling
the API timer.

Do not set the checkpoint until a separate release has proved the worker's
readiness, its independent scrape and source floors for all serving and
actual rollback artifacts. The transfer must take both API locks and atomically
attach and enable the database fence with the ownership change. The fence
preserves legitimate tenant cascades and turns a legacy inline delete into a
no-op rather than aborting the associated insert. The worker refuses to
advance without that fence. A temporary lock conflict rolls back the whole
activation. Actions retries that conflict only after checking the exact
serving and rollback artifacts, primary, credential, policy and writer
state again. An ambiguous transport failure is not an automatic write retry.

After the transfer has committed and all three targets have new durable
progress, retire the API's scheduled sample delete. A release replacing the
compatibility API records before and after observations of both API replicas
and checks for a new committed pass on every sample target from the same
independent worker. Sample submissions still retain their foreground cutoff
contract. Signed heartbeat retention keeps the existing API timer and lock
until its key and database capabilities are moved separately.

The heartbeat timer saves its scan position in PostgreSQL after each
attempted chain. A restart resumes from that position. Each deletion still
commits with its original signed boundary in one transaction, so a repeated
visit after a process exit is safe. The legacy lock also protects the
heartbeat-only owner check. An absent owner keeps the API active. An unknown
owner fails closed without advancing either the scan or a signed boundary.

## Application mail: provider boundary before executor handoff

The reusable mail provider protocol and one bounded reconciliation pass
live in `internal/appmail`. The API still owns the existing schedule,
cursor and lock until the production handoff. This preparation does not
change HTTP behavior, grant Controller access, or transfer a write.

The durable schedule records the desired binding generation in the same
transaction as the intent. Bounded seeding covers bindings created before
the schedule existed. The Controller owner gate defaults to closed. A
claim reserves one app with database-clock expiry and an unpredictable
lease ID. A newer generation becomes due immediately without stealing a
live lease; a stale completion cannot publish status for the new intent.
Failures back off with a fixed upper bound, and successful bindings get
periodic refreshes for DNS and provider readiness. Persist outcome codes,
not provider bodies or credentials.

The Controller leader can seed the queue while the API is still the
writer. The seed cursor and that page's work commit together. The leader
checks the enqueue trigger, HTTPS provider configuration and the same
application suffix as the API. At most once per minute in standby it
uses the provider's read-only GET for one existing active binding and
checks the exact identity and generation without persisting the response.
The metrics distinguish local configuration, authenticated connectivity
and write ownership; none exposes binding or provider details. Only the
persisted owner authorizes a claim; standby and startup never set it.

The read-only standby observation pins both deployed revisions, verifies
that every current binding generation has a queue row, and checks an
authenticated provider GET from the Controller leader. It reports the
actual rollback targets and their compatibility separately. A successful
standby observation with an incompatible rollback is not cutover approval.

The handoff must include every binding reconciliation PUT, including the
preflight PUT in credential creation and login requests, not just the
scheduled sweep. Keep binding generation/CAS as the intent boundary and
report the outcome against that exact generation via the existing
`binding`, `reconciled`, `provider` and `error` response fields. A restart
must not lose a pending binding or reapply an older generation. Keep
credential issuance, login updates and credential revocation separate
from background binding retries; a one-time credential result must not
become part of persisted reconciliation status.

There are two distinct fences: the existing PostgreSQL CAS for desired
state and the Mailflare protocol for external effects. A canceled HTTP
request can already have reached Mailflare. Before takeover, prove that
app identity and generation fence delayed and duplicate provider PUTs,
and that both the running API and its actual rollback image refuse new
binding PUTs once Controller owns them. A green Controller readiness
check and the database cursor alone do not prove these properties.

The dedicated main-branch job requires a handoff-only commit and a
rehearsal on the pinned PostgreSQL base image. API and Controller
publication share its non-canceling queue; the running processes do
not share a lifecycle. Admission verifies both settled deployments,
their immutable monitored rollback targets, the current Controller
leader and fresh provider GET, and the declared PostgreSQL primary.
The transaction will refuse to proceed while any compatible API
reconciler is in flight or any current binding lacks a durable job.
After committing, only a fresh success for each still-active binding's
exact generation proves takeover. If confirmation fails, inspect the
database owner and provider result; repair forward. A release rollback
must not reset the database owner or restore a pre-fence image.

## Application database import: API compatibility

The API validates, enqueues and reads imports on the existing routes. The
import worker owns execution after the database handoff. A claim serializes
imports per app and records a durable attempt before resolving credentials or
loading the archive. The execution adapter checks ownership, attempt identity,
and lease freshness before state changes.

An expired preparation attempt returns the existing job to pending. The
runner records the execution phase before launching the PostgreSQL client.
An expired execution attempt or a tool error after this boundary leaves an
unknown outcome: a client may have committed part of the dump. The failed
job and previously queued jobs for that app cannot be retried from history.
Inspect the target database before submitting a new import. A legacy
running job without an attempt is not taken over or replayed automatically.

This release does not create a worker identity or change the production
owner. Before a separate handoff, require a dedicated login with
attempt-scoped claims, archive and connection access; a database-enforced
fence against legacy executor writes; proof that live and rollback images
respect the fence; and evidence that existing imports have drained.
Compatible code using the API schema-owner credential is not that fence.

The independent import-worker bootstrap is a standby release. Its dedicated
database login can call only the versioned import capabilities; these return
no work while the API owns execution. The deployment has no Kubernetes service
account token and uses a bounded scratch volume. The release verifies the
immutable running image, readiness and API ownership independently in the
Pod and database. This bootstrap does not install the write fence or change
the executor. Handoff still requires settled, compatible current and rollback
artifacts and a separate database admission and recovery rehearsal.

The standalone transfer checks the exact worker and its previous image, the
running and rollback schema consumers, and the Controller network rule on
both revisions. It checks active managed database policies and probes the
PostgreSQL endpoint from the verified worker Pod before changing the owner.
For an external ingress policy without the dedicated worker rule, the check
compares the exact worker and every live API Pod using both the existing
service hostname and its ClusterIP. All probes must confirm the same access
or the same lack of response. An ambiguous probe or a difference blocks the
transfer. The ownership change leaves those ingress policies in place.
The transaction refuses an in-flight import. It protects the queue and
metadata ownership while preserving the API's ability to submit and read
jobs. A roll back to the admitted worker image preserves the database owner.
The receipt records the persisted owner separately from the worker's first
confirmed queue poll. A queue poll does not prove a tenant import completed.

API cleanup removes the executor's startup entry point. Release verification
records the worker Pod, transfer epoch, and current queue poll, then confirms
that both API Pods were replaced while the same worker continued polling under
the same ownership. Rolling back the API brings back an executor whose shared
login is fenced at the database. The API still needs the PostgreSQL client
package for backup operations that use `pg_dump`.

The worker replacement verification pauses new claims for a bounded window
using the existing database writer lock. API submissions remain durable and
running attempts can complete or renew during the pause. The release checks
that there are no running attempts and that the pause remains valid before
replacing the worker. The exact replacement must poll under the same owner,
and its recorded rollback must be the exact previous worker. The release
clears its own pause after verification. An abandoned pause expires.
