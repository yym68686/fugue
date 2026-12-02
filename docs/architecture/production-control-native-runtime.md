# Native production release runtime: single Deployment

This is an implementation boundary, not proof of a production cutover. The
legacy workflow and runtime are still needed for resources that have not passed
the independent cutover checks.

## Source validation without the retired tree

The hosted candidate checks run
`go run -mod=readonly ./cmd/fugue-control-migration verify-native-source .`
against an isolated copy of the Git index. A fresh index built from that tree
supports tests that enumerate tracked paths. The tree excludes the old
workflows, local actions, production declarations, release lanes, scripts and
tests selected for retirement. The check verifies the retained source CI
boundary, generated OpenAPI artifacts, all Go packages with the
`fugue_native_control` build tag, and the separate snapshot fixture module.
`make test-native` also runs the static Edge tooling and race tests.
Candidate OCI builds use `stage-native-source . NEW_DIRECTORY` to project the
same indexed sources as their Docker build context without Git metadata. The
CloudNativePG startup entrypoint and its regression test live with the
upstream image sources.
Stage intended local changes before running these checks. Actual production
disconnect, cutover and physical source removal each have separate checks.

## External capacity recovery schedule

The independent observer uses the existing signed-pair claim and report API.
The API acquires the interval from the durable checkpoint, verifies the
report, and updates that checkpoint. The external service has no Kubernetes
or database authority. It starts a bounded Go observer once per interval on
an independently administered Linux host outside the serving cluster.

The Linux candidate bundle contains the observer binary and the paired
systemd service and timer under the same `SHA256SUMS` and source revision.
Verify the approved bundle before installing the binary at
`/usr/local/libexec/fugue-capacity-recovery/fugue-production-control`.
Install the units in `/etc/systemd/system`, write the exact HTTPS API origin
as `FUGUE_CAPACITY_RECOVERY_API_ORIGIN` in
`/etc/fugue/capacity-recovery-observer.env`, and provision the dedicated
non-login system user and group `fugue-capacity-recovery`. Keep the
configuration directory root-owned. Give the service user a mode `0400`
token at `/etc/fugue/capacity-recovery-observer.token`. The observer opens
the private token file directly. Keep the timer disabled until the
authority transfer is verified.

Before enabling the timer, compare the Go and legacy clients against an
isolated API and probe pair. The plan endpoint uses POST and may consume an
interval even if the caller never submits a report, so a live call is
already an active operation. Freeze and drain the Actions observer and any
in-flight old rounds before switching all serving API replicas to
`external-native`. Pin the dedicated platform API key by both ID and hash at
the API; its only scope is `edge.capacity.recovery.observe`. Confirm the
legacy identity receives no plan or report permission on any serving API
replica before starting the service or enabling the timer. Keep the API
checkpoint and scheduling interval as the source for retry and freshness.

Use `observe-capacity-recovery HTTPS_ORIGIN PRIVATE_TOKEN_FILE check-frozen`
against every independently addressed serving replica while both identities
are frozen. After switching to native mode, use `check-denied` with the
previously valid legacy token and `check-admitted` with the new token on
every replica before starting the timer. These commands use one GET with
the same authorizer as claim and report. They neither reserve an interval
nor read or update capacity checkpoints. The ordinary credential usage
timestamp can still advance. An authentication rejection or an unrelated
proxy error is not evidence that the resource-level transition is active.

Use the service journal to match a recorded round ID and report digest
with durable API evidence. A healthy command with no due round does not
demonstrate a successful observation. A rollback to an earlier independently
verified Go observer uses the same API authority. Do not re-enable the
retired Actions observer.

## Global DNS offline policy

The shared journal resource for changes to the global producer is
`producer/global-policy`, not a resource per edge. The producer selection
fence and content digest are distinct from the serving Full release and its
verified LKG. All three must match the observed predecessor.

- `prepare-dns-policy HTTPS_ORIGIN READ_TOKEN_FILE DRAFT_TOKEN_FILE HOLD_CHANGE`
  accepts an exact edge ID, before hold (or null) and after hold (or null).
  It derives and validates the immutable DNS and producer policy artifacts
  with Go's existing typed single-hold validator. It may create or validate
  those drafts; it cannot select or release them. The draft account needs
  only artifact creation/validation, never publication authority. Retrying
  preparation reuses the same immutable generation for the same predecessor
  and change. An unknown or mismatched generation cannot be substituted.
- `shadow-dns-policy HTTPS_ORIGIN READ_TOKEN_FILE NEXT_PRODUCER_ARTIFACT_ID`
  is GET-only. It compares the two runtime summaries against the same
  business revision, active producer, verified Full and unexpired LKG, checks
  the intended membership and existing offline recovery conditions, and
  returns a content-addressed comparison. It does not prove DNS withdrawal,
  consumer convergence, or rollback.
- `draft-dns-policy JOURNAL_CONFIG HTTPS_ORIGIN READ_TOKEN_FILE NEXT_PRODUCER_ARTIFACT_ID REQUEST`
  repeats the comparison and additionally requires a settled journal head
  matching the previous producer fence and digest. The owner can inspect and
  sign the resulting exact intent. The shadow output itself is not approval
  or terminal evidence.
- `draft-dns-policy-rollback JOURNAL_CONFIG HTTPS_ORIGIN READ_TOKEN_FILE DRAFT_TOKEN_FILE ORIGINAL_INTENT_DIGEST REQUEST`
  accepts only the exact currently settled `applied` DNS intent. It constructs
  the inverse one-edge delta, prepares immutable drafts, and runs the same
  read-only shadow before returning a new intent. This is not an automatic
  revert: the inverse requires a fresh independent approval and the ordinary
  native dispatch/serving-settlement path. It refuses a pending, superseded,
  `not_applied`, or mismatched original operation.

These commands use dedicated credentials and an explicit HTTPS origin, do
not follow redirects, and never use a publication endpoint. A signed intent
is not permission to call the existing generic artifact release API. The
journal refuses DNS claims under per-edge identities or any other resource.

The platform-store schema now installs a dormant, one-way selection freeze
at the two tables used by the generic release and rollback transaction.
Mutations to the global producer policy selection take a shared lock on a
single durable gate row; the proposed freeze waits for those transactions
to finish and verifies the exact live selected release, fence and content
digest. Stale transactions cannot advance the selection after the freeze.
Schema reinstallation does not reopen it, and the serving Full/LKG and
unrelated lanes are not frozen by this selection gate. Tests use disposable
PostgreSQL, including an unprivileged writer and the actual Store release and
rollback paths.

The native provider authority is an append-only record, separate from the
freeze. Its creation requires the frozen predecessor to match the enrolled
journal baseline, no existing claim, and an independently provisioned SQL
login, not a group role or the schema owner. For this resource the journal and
provider tables must be in the **same PostgreSQL database**. Do not use two
separate connections to two databases to simulate a transactional fence.

`fugue-production-control observe-dns-cutover JOURNAL_CONFIG` reads the
selected producer, provider freeze, writer enrollment and current grants,
and journal head in one read-only PostgreSQL snapshot. Use its output to
distinguish a selected producer from the last verified serving version. This
command requires a read-only profile with access to both sets of tables.
External permission revocation and request drainage have separate evidence.

`fugue-release-guardian dns-policy-dispatch CONFIG INTENT_DIGEST APPROVAL_DIGEST`
is the native executor. Its independently mounted configuration contains
`journalFile`, `apiOrigin`, `readTokenFile`, and `artifactKeyFile`. The journal
file contains the hostname-verified TLS DSN for the dedicated writer login,
cluster, and owner public keys. The API token is GET-only. The artifact key
file contains `primaryKey`, `primaryKeyId`, optional `previousKey` and
`previousKeyId`, and optional `revokedKeyIds`; the HMAC verifier keys must
not be issued by GitHub or confused with the independent owner key. All
credential files must be private. The process does not start the general API
or legacy Guardian loops and does not have a generic publication route.

The executor repeats the paired DNS shadow against the exact approved change,
prepares the existing compiler admission proof, reserves its single durable
claim, and enters the existing Store publication transaction. In that one
transaction it holds the journal resource lock through commit, verifies
the original Ed25519 approval and pending fence again, resolves the exact
producer/Full/LKG and all signed source references (including the LKG ID),
and inserts a transaction-bound provider receipt. PostgreSQL independently
checks the enrolled writer login and claim and permits only the exact
predecessor supersession, incremented fence, and target selection. A deferred
constraint aborts a receipt without the matching selection. No receipt or
mutation from a different session can be replayed. Legacy generic releases
and rollbacks remain fenced after native authority is active. The Store
still runs all of its ordinary signed reconfiguration and retention checks.

A dispatch reports **policy selection**, not actual DNS serving. An
ambiguous commit or repeated request returns the existing claim and cannot
start another dispatch; the last verified journal head remains unchanged
until an independent observer proves the terminal result. The approved and
fresh shadow digests are recorded in the same provider receipt as the write.
Tests cover actual PostgreSQL triggers and a real signed Store producer
reconfiguration while preserving Full/LKG; their shadow and enrollment
evidence is synthetic. They do not prove production credential revocation,
input immutability, external request drainage or DNS consumer convergence.

The independent bootstrap profiles `dns-checkpoint`, `dns-anchor`, and
`dns-settle` accept `dnsOrigin`, `dnsReadTokenFile`, the corresponding journal
profile, and the observer public key and witness directory. Do not provide a
publication or Kubernetes credential. `dns-checkpoint [INTENT_DIGEST]` is
read-only. It reports the exact producer selection, Full/LKG and immutable DNS
member. It checks the member's SOA serial and primary and its probe record
answers on every declared public listener address over both UDP and TCP. It
rereads the checkpoint after the sweep and rejects a changed checkpoint or a
target selection whose Full still points at its predecessor.

For `dns-anchor` or `dns-settle`, the observer signs the ordinary production
execution witness. Its `observationDigest` identifies a canonical DNS
`ServingEvidence` record with `checkpointDigest` and `listenerCoverageDigest`
from the read-only command, and `authoritativeDnsDigest` from the separately
collected application DNS answer report. The witness also names separate
`authorityDigest` evidence. Mount the witness, observation record, canonical
`listenerCoverage` object, application DNS answer report and authority record
under their content digests. Settlement repeats the listener sweep and requires
an exact match. The signer verifies the affected application answers before
signing. The verifier checks the separate application report's SHA-256 binding.
A baseline witness must also match the exact provider freeze before native
activation. An `applied`
result needs its matching committed provider receipt; `not_applied` requires
the exact unchanged verified predecessor and no receipt. The result check
and insert hold the same journal resource lock as publication, and once the
terminal record commits, no late native write under that claim can commit.

Use `draft-dns-cutover CLUSTER REQUEST PLAN` to create an intent for each
phase. Review the plan, then sign and record it with the standard owner flow.

1. The `freeze` plan binds `origin`, `releaseId`, `version` and
   `checkpointDigest` from `dns-checkpoint`, and `shadowPayload` from the
   `change` object in `shadow-dns-policy`. Run `dns-freeze INTENT_DIGEST
   APPROVAL_DIGEST` using a dedicated bootstrap profile. It rechecks the
   shadow, exact checkpoint and authoritative listeners. The provider fence
   waits for older SQL writers and refuses a changed predecessor.
2. Revoke the old writer credentials at their providers and verify drainage
   outside the runner. A baseline witness names a canonical authority record
   with `freezeIntent`, `credentialRevocationDigest`, and
   `requestDrainageDigest` in that order. Mount both underlying provider
   records by digest. The independent observer signs after the provider
   freeze and runs `dns-anchor` with this witness.
3. The `activate` plan binds a freshly observed checkpoint for the frozen predecessor, the
   `freezeIntent`, the enrolled `baselineEvidence` witness digest, a fresh
   `activationWitness` baseline witness digest for the same closed
   boundary, and the dedicated PostgreSQL `writer` login and `writerOid`.
   Run `dns-activate INTENT_DIGEST APPROVAL_DIGEST` using its own profile.
   Activation requires the exact journal baseline, frozen provider and
   still-isolated writer login. PostgreSQL commits each provider transition
   with its intent and approval in `fugue_control.dns_cutovers`.

Provision freeze and activation credentials separately from the runtime
writer, observer, approver and legacy clients. Both coordinator profiles
need read access to the relevant provider and journal tables and append
access to `dns_cutovers`. The freeze profile needs the scoped gate UPDATE,
and activation needs the scoped authority INSERT. Keep the actual revocation
and drainage procedure with the relevant provider operators. The
bootstrap validates the trusted observer's signature, freeze time and
content bindings. The observer verifies the provider records before signing.
Recovery from an ambiguous or non-converging selected policy still requires
an independently approved recovery path under the existing claim fence.
The database checks role memberships and forbidden grants at enrollment and
again when the writer inserts a receipt. On PostgreSQL installations where
`PUBLIC` can create objects in the provider schema, use a dedicated provider
schema or remove that shared grant before enrollment.
There is no production DNS cutover evidence yet.

## Node participation topology

An owner can migrate the existing participation policy without authorizing a
provider mutation. Run `migrate-journal` with the schema-owner identity, then
`draft-participation CLUSTER REQUEST POLICY` with the legacy policy as the
initial input. Inspect, sign, and record it with the standard approval flow.
`store-participation JOURNAL_CONFIG ACTOR INTENT_DIGEST APPROVAL_DIGEST`
commits only a topology revision and its audit event. It cannot reserve a Node
write. The catalog principal needs SELECT on intents, approvals and
participation topologies, and INSERT only on participation topologies; the
audit event is written by an owner-installed trigger. Readers need only SELECT
on those three tables and schema USAGE.

`read-participation JOURNAL_CONFIG [GENERATION]` authenticates the current or
historical revision. An approved revision remains readable after the signing
window closes. Subsequent drafts must name the exact previous generation and
digest. To restore older policy content, create a new, consecutive revision
based on that content and sign it against the current head; reading history
never changes the head. Do not put policy files or owner signing material back
in the program image. The legacy policy remains in use until shadow parity
and provider-side writer cutover have been demonstrated.

Live Kubernetes diagnostics from the journal require a separately approved
`fugue.automatic-node-participation/v2` revision. In the draft, add
`kubernetes.endpoint` (the exact HTTPS API origin), `kubernetes.ca_digest`
(SHA-256 of the DER bytes of the one trusted CA certificate, with a
`sha256:` prefix), and `kubernetes.namespace_uid` (the enrolled namespace
UID). Obtain these values from a trusted cluster inventory, not from the
context being checked. The client must present that origin and CA,
without a hostname override or proxy, and return the enrolled namespace's
UID before and after observation. Both PostgreSQL and Kubernetes must be
read-only to the observer; add only Namespace GET for the enrolled name
to the permissions below. Changing the approved cluster binding requires
a new owner-approved topology revision. Legacy v1 remains readable and
replayable, but cannot drive live diagnostics.

Before approving an import, run
`shadow-participation-draft SUBMISSION KUBECONFIG CONTEXT` with the exact
v2 submission and a read-only Kubernetes principal. It checks the bound
endpoint, CA and namespace, then runs the Kubernetes portion of the
shadow sweep against the draft's members. The result is tied to the draft
intent digest and marked `participation_topology_draft_shadow` with
`executionEvidence=false`. It reads neither the journal nor any
token-protected endpoint. Ready serving members can still be waiting for
DNS and heartbeat evidence. After approval and catalog activation, use the
approved sweep for the full read-only comparison.

`preview-participation JOURNAL_CONFIG NODE SNAPSHOT` uses the journal's
read-only connection to load the current approved topology. The input JSON
uses schema `fugue.participation-snapshot-replay/v1` with `cluster`, `topology`
(an object with `generation` and `digest` copied from `read-participation`),
`observedAt` (RFC 3339), and `observations` with `node`, `inventory`,
`retained`, `validatedReaderBaseline`, and `transport` (or `null`). The
preview reports the observed
Node UID and resourceVersion plus any proposed hold annotation changes and
the exact prior annotation map. A `review_recovery` result identifies the
point at which legacy recovery begins its Front, Worker, and network checks.
The snapshot comes from the caller. Treat each report with
`kind=untrusted_snapshot_replay` and `executionEvidence=false` as a debugging
record only. Production shadow validation requires independent live
observations and comparison of the recovery and rollback preconditions.

`observe-participation-readers JOURNAL_CONFIG KUBECONFIG CONTEXT NODE` is a
separate diagnostic for those live checks. It takes the reader names from the
approved topology and reads the two reader Deployments, their selected Pods
and owning ReplicaSets over a GET-only, hostname-verified TLS transport. It
checks rollout convergence, capability annotations, exact runtime image
digests and the Guardian's declared group baseline, then repeats the read and
rejects changes to those object versions. Use a Kubernetes principal with
Deployment and ReplicaSet GET and Pod LIST in the topology namespace only.
The context is verified against the approved cluster binding. This report
alone is not independent cutover evidence and cannot authorize a write.

`observe-participation-member JOURNAL_CONFIG KUBECONFIG CONTEXT NODE` verifies
physical Node identity and a bounded group inventory. It checks the exact
version and legacy spec digest of the selected serving Front Service, or checks
the three retained group-owned OnDelete DaemonSets if none matched the bounded
manager-scoped list. It repeats those observations and rejects object drift.
The diagnostic requires Node GET/LIST, Service GET/LIST and DaemonSet GET,
with namespaced reads restricted to the topology namespace. It does not query
DNS, infer traffic withdrawal, approve recovery or authorize a write.

`shadow-participation-kubernetes JOURNAL_CONFIG KUBECONFIG CONTEXT NODE`
runs the native phase preview on observed Kubernetes objects rather than on
a supplied snapshot. It rechecks the approved topology after the reads and
uses the live reader baseline between two checks of member object versions.
If a Ready Node has a serving Service, it reports that DNS and heartbeat
evidence is required, with no proposed action. If stabilization has elapsed,
it still requires Front, Worker and network recovery checks before any
readmission can be considered. It is not a comparison against the legacy
runtime on production and emits no executable intent or cutover evidence.

`shadow-participation-dns JOURNAL_CONFIG KUBECONFIG CONTEXT NODE PRIVATE_TOKEN_FILE`
adds a GET to the exact HTTPS Fugue origin in the approved topology when a
Ready Node has a serving Service. It binds the returned node, group and
public address to that Service and compares two fresh observations around
the Kubernetes reads. A suspension without verified serving exclusion,
unavailable policy, expired heartbeat evidence or a change during the read
fails closed. A matching result is a phase preview only; it is not an
independent readback from the DNS provider and cannot authorize any write.
Stabilization still does not prove Front/Worker or network recovery.

`shadow-participation-sweep JOURNAL_CONFIG KUBECONFIG CONTEXT once|INTERVAL [PRIVATE_TOKEN_DIRECTORY] [--front-pod-cidrs=CIDR[,CIDR...]] [--public-route-probes]`
runs the same native shadow for every member listed in the current approved
topology. Run it locally or supervise it outside GitHub with a read-only
journal login and the observation permissions above. Use `once` for one
report or an interval from `1m` to `1h` for a JSON-lines stream. Sweeps
never overlap in one process. Each member has a bounded read deadline and
a failed read does not stop the remaining members.

If using DNS and heartbeat observations, supply a private directory with
short-lived, node-scoped tokens as `<node>.token` (owner-only regular files).
The sweep reads the current token only when that node needs it. The
separate issuer must refresh the files atomically before expiration. Without
this directory, a Ready serving node reports that DNS and heartbeat evidence
is required. An expired or unavailable configured token fails that member.

Reports identify the topology revision and approval and include exact
owned annotation deltas for manual comparison, with missing annotation keys
representing absence. A failed member makes the report `partial`. A namespace
or topology change invalidates all results from the sweep.

For a member whose stabilization window has elapsed, the sweep also checks
the Guardian's shared mutation fence and Worker mode. In group mode, it
compares two reads of the committed authority, physical Nodes, DaemonSets and
Pods. The report includes the current and recorded previous Worker authority,
the target Pod pair, and a Ready unheld peer whose Worker matches the committed
source and runtime image digest, if one exists. The recovery check additionally
requires ConfigMap GET for the exact group authority, shared journals and
Worker mode marker. In node-local mode, when the serving Service is present,
grant exact-name ConfigMap GET for the Worker index, its referenced sealed
archive and terminal result, and the member's journal projection. The sweep
matches the two reads to the same physical Node and Service, verifies the
indexed activation, and checks that the projection is empty and the shared
mutation fence is vacant. A missing index or member entry leaves the result
waiting for evidence. A matching result names the last finalized handoff,
including which Worker it selected or restored. It proves neither live Pods
nor active serving, and it does not authorize recovery.

Run the sweep from a trusted observer on the private cluster network to add
live Front selection checks. Pass the actual Front Pod CIDRs in
`--front-pod-cidrs` and restrict the observer's private network egress to the
Front health endpoints. It reads `/healthz?activation=durable` directly on the
enrolled Pods' named TCP health ports, using neither Kubernetes proxy nor
credentials on those requests. It checks the live activation generation, slot, bundle,
Worker source and image against the committed group authority. It also
compares the address selected by the Front with the same-node Worker's
declared Caddy HTTPS host listener. The report distinguishes a mismatch
from an unavailable health response or unbound workload.

A Front with durable readback support also reports the group, activation
timestamp, and digest of the exact file bytes if a fresh file read matches the
selected record. Cached selection after a disk failure can still be healthy
but has no matching disk receipt. An older Front can report its live selection
without a disk observation. The sweep requires both reads of any disk evidence
to agree before retaining it. Ordinary health and readiness probes keep their
existing response shape.

With the same Front Pod CIDR configuration, node-local mode also checks the
current Service selector and exact Ready EndpointSlice target, rejects any
other Service in the topology namespace claiming the public listener, then confirms
the sealed handoff's Worker is still the process on its recorded host
listener. It checks both declared and running Worker digests, the shared
host activation mount, and the live Front's selected listener. The digest
and timestamp from the Front's disk read must match the exact activation
in the immutable terminal result. The final read rechecks the live binding
and authority after the Front request. Grant Service, Pod and EndpointSlice
LIST only in the topology namespace. A replaced Front may report the same
verified disk state; a restarted or replaced Worker cannot use the prior
process evidence. The latter remains waiting.

To check the legacy public-route prerequisite, pass the private DNS
observation token directory, the Front Pod CIDRs, and the final
`--public-route-probes` flag. Group mode requires both the target and
reference Front selections to match the committed Worker and the target to
have matching disk evidence. Node-local mode requires the single target's
exact live and durable activation to match its sealed history. The observer
then runs each approved topology probe over TLS to the exact node-bound
Service's public IP on port 443. Every proof must name the same physical
node, group, committed bundle, and traffic publication. The observer repeats
the authority and runtime observations around the probes, then rechecks DNS,
heartbeat, Service identity and proof expiry. It reports the whole positive
set or no positive proof. The route probes carry no provider credentials.

The member remains `waiting`. Readmission still requires independently
verified serving and rollback observations and fresh network recovery under a
serving fence.

The API serves this projection at
`GET /v1/edge/nodes/{edge_id}/participation-observation`. Leave it disabled
unless a dedicated seed is provisioned as
`FUGUE_PARTICIPATION_OBSERVER_SIGNING_KEY` and its key ID as
`FUGUE_PARTICIPATION_OBSERVER_SIGNING_KEY_ID`. Keep the seed out of the
shadow client, Actions, the repository and logs. On the trusted issuer,
`issue-participation-observer JOURNAL_CONFIG NODE KEY_ID PRIVATE_SEED_FILE`
reads the approved enrollment and outputs a node/group-scoped token valid
for two minutes. Redirect stdout straight to a new private file (use
`umask 077`) for the read-only observer; never print the token in logs.
These credentials do not grant admission, DNS publication or Kubernetes
permissions and cannot authenticate an admin or other component endpoint.

`draft-participation-hold JOURNAL_CONFIG KUBECONFIG CONTEXT NODE REQUEST
[PRIVATE_TOKEN_FILE]` takes a fresh read-only shadow and requires a settled
journal head for the enrolled Node. A Ready Node with a serving Service
requires the private observation token. The resulting review submission binds
the approved topology revision, physical UID, exact Kubernetes resourceVersion,
and before/after values of the two owned annotations. An absent value is
recorded as null so rollback is distinguishable from writing an empty value.
No unrelated annotations can be included in the proposed write. The current
state digest must match the last independently verified journal version.
`inspect SUBMISSION` displays the decoded hold and its exact rollback values
together with the digest, without accessing the cluster.
The draft does not anchor a baseline, reserve a claim, recognize readmission,
or authorize any Kubernetes action. The dedicated offline dispatcher below
does not support readmission or recovering holds.

`preflight-participation-hold JOURNAL_CONFIG KUBECONFIG CONTEXT SUBMISSION
[PRIVATE_TOKEN_FILE]` re-observes the Node identified by the submission.
It rejects drift in the approved topology and approval, journal predecessor,
physical Node and resourceVersion, or proposed annotations and phase. The
fresh read's preview timestamp is not the actual application time. A match
does not check production write authority, grant a claim, permit execution,
or establish that recovery is safe; the report has `executionEvidence=false`.

`render-participation-freeze NODE` prints a Kubernetes admission policy and
binding. It installs nothing and grants nobody a write path. For one Node
name it prevents admission of creates/deletes and changes to the automatic
phase, release hold, group, role, enrollment, scheduling eligibility, and
workload classification metadata. Ordinary Node status and unrelated labels
can still change. Use it only during a resource-scoped freeze; legitimate
changes to protected metadata must also wait. It does not fence recovery Pod
deletes, Pod exec, Leases, other provider writes, or requests already past
admission. Before handing off ownership, separately disable both the Actions
lane and the API's Python worker, revoke their provider authority, verify
every serving admission endpoint, and prove their in-flight operations have
drained. This policy is not authorization to enable a native writer.

`observe-participation-freeze JOURNAL_CONFIG KUBECONFIG CONTEXT NODE` reads
the exact admission policy and binding for an enrolled Node, on the
approved cluster. It requires GET for those two named objects. It rejects
drift from the rendered specification, reported expression warnings, and
revisions that change during the read. `currentTypeChecked: false` means the
API has not reported type checking of the current generation. No result
claims enforcement across endpoints, credential revocation, or drainage.

The offline hold guard uses the same policy and binding identity as the
freeze. It permits the dedicated writer to change only the two owned
annotations, from the exact prior values to the proposed values, on the
enrolled UID and pre-write resourceVersion. The writer cannot use this
guard for a recovery transition; its stability timer must start at actual
application, not draft time. The guard does not grant RBAC or prove that
the legacy writer has drained. The dispatcher verifies the stored guard
but cannot install or promote it.

The offline hold write primitive sends one JSON Patch over a fresh,
hostname-verified TLS connection, without a proxy, redirects or retries.
The patch tests the enrolled Node UID and resourceVersion before changing
the two owned annotations. Its response is not a settlement witness. It
is covered against an isolated Kubernetes API. Only the gated offline
dispatch path below invokes it in Guardian.

`observe-participation-offline-guard JOURNAL_CONFIG KUBECONFIG CONTEXT SUBMISSION WRITER`
reads the policy and binding twice on the approved cluster and compares
them to the exact proposed hold and named dedicated ServiceAccount. Like
freeze observation, it reports stored configuration only. It does not prove
enforcement across endpoints or authorize a write.

`observe-participation-offline-readback JOURNAL_CONFIG KUBECONFIG CONTEXT SUBMISSION`
uses a separate read-only client to read the enrolled Node twice, with
the approved namespace identity checked before and after. It reports:

- `target_visible`: the exact target metadata is visible on the enrolled
  Node at a version different from the reviewed predecessor.
- `predecessor_visible`: the reviewed resourceVersion and metadata are
  still present; an in-flight request may yet apply.
- `condition_changed`: the reviewed resourceVersion no longer matches,
  but the observed owned metadata is not the target.

Missing, replaced, changing or contradictory observations produce an
error, not a terminal receipt. Even target visibility does not prove
which identity applied the change, that old requests have drained, or
that the related DNS traffic has been withdrawn. The report has
`executionEvidence=false`; none of these observations authorizes a retry,
settlement or advancement of the last verified version on its own.

`observe-participation-pending JOURNAL_CONFIG KUBECONFIG CONTEXT INTENT_DIGEST`
is the restart/read-only form for unresolved dispatches. It loads the
stored submission by digest, checks the same pending fence, approval
reference, last verified version and approved topology before and after
provider readback, and refuses output if the claim settles or ownership
changes during observation. It never accepts a local replacement
submission, reserves another dispatch or settles the claim. This
command reports `executionEvidence=false` even when the target is visible.

The ledger serializes Node hold reservation with topology activation.
An offline hold can acquire a new fence only for the current approved
topology; an unsettled Node fence prevents a successor topology from
activating. Replaying the previous topology activation still returns the
original receipt. This serialization does not fence any provider writer.

Pre-dispatch authority for an offline hold is a separate, short-lived
provider attestation. It binds the reviewed intent, approved Kubernetes
identity and topology, dedicated writer, and exact type-checked policy and
binding revisions. It must reference distinct independently retained
records for admission across serving endpoints, old permission revocation,
old request drainage, and native writer identity. Neither an owner
approval nor the observation commands can supply that attestation. No
collector or production authority has been provisioned for this operation.

`fugue-release-guardian participation-offline-dispatch CONFIG INTENT_DIGEST
APPROVAL_DIGEST PROVIDER_ATTESTATION` runs one explicit offline annotation
transition or the exact approved inverse of a settled hold; it is not
triggered by GitHub, the normal Guardian reconcile loop,
or an owner approval alone. It loads the immutable submission from the journal,
verifies the dedicated provider writer, and repeats the live shadow and
authority checks after reserving the one-time fence. A lost response or crash
leaves the claim pending; invoke `observe-participation-pending` to check it,
not another writer. A successful PATCH response does not settle the claim.

The mounted settings are `journalFile`, `actor`, `writer` (a dedicated
ServiceAccount username), `writerKubeconfig`, `writerContext`, `readerKubeconfig`,
`readerContext`, `observerPublicKey` (base64 Ed25519), and optional
`dnsObserverTokenFile` for a Ready Node's Fugue observation. The journal
principal reads stored topology, baselines, approvals, claims and results,
and may append claims only; it cannot approve, activate topology, anchor,
or settle. The Kubernetes reader gets observation access only and the
writer gets SelfSubjectReview and the exact scoped Node patch permission,
not policy management or other Node/Pod actions. No role or attestation is
provisioned by running the command.

For initial enrollment and recovery after a pending dispatch, use a
dedicated API-independent bootstrap profile for the exact Node:

- `participation-checkpoint [INTENT_DIGEST]` is read-only. It hashes the enrolled
  physical Node state and closed, type-checked admission policy/binding
  revisions (and, when supplied, the unresolved claim). It does not sign a
  witness or establish that old or delayed writes have drained.
- `participation-anchor GENERATION VERSION_DIGEST WITNESS_DIGEST` requires the
  independent signed baseline witness and a fresh matching closed checkpoint.
  The ledger rejects a concurrent change of approved topology.
- `participation-settle INTENT_DIGEST OUTCOME GENERATION VERSION_DIGEST WITNESS_DIGEST`
  requires independent signed proof bound to the pending claim and matches
  a fresh closed checkpoint. `applied` requires the exact target at the
  next ledger generation. `not_applied` requires the exact predecessor
  with the original generation and evidence that the claim cannot write.
  Other observations leave the claim pending. A rollback settles as
  `applied` on its own claim (the prior digest at a new generation), not
  `restored` on the original claim.

These profiles mount `mode`, `node`, `journalFile`, `actor`,
`observerPublicKey` and `witnessDirectory`; they do not accept a Deployment
cutover or registry credentials. Kubernetes access is read only. Use
independent PostgreSQL roles for checkpoint, anchor and settlement.

For an offline Node hold rollback, first close the original guard and settle
the original hold as applied. `draft-participation-hold-rollback` uses the
read-only journal and Kubernetes context to verify the closed checkpoint
matches the current LKG in the original topology. The new intent references
the prior result and restores exactly its predecessor, including annotation
absence or empty strings; record and approve it independently. The journal
rejects attempts to reverse a different, unrelated or superseded operation
even if that request is owner-signed. Do not reopen the old writer.

`observe-participation-rollback-boundary` returns the exact open guard
revisions and the stable Node, inventory, and reader observation to which
the independent attestation must be bound. Readiness alone is insufficient:
the attestation separately requires approved network recovery after the
current serving activation, the exact Front/Worker and approved probes,
and a serving-authority fence that outlives the possible request until
the rollback guard is closed and the request drains. Expiration disables
dispatch; it does not discharge that fence. The dispatcher verifies the
per-member stability window, checks both authorization layers, writes at
most once, and leaves a missing result pending for the bootstrap. The
repository does not provision the live serving fence or collect and sign
these external records; production readmission cannot be inferred from
this procedure or from fixture signatures.

## Node-local Front/Worker handoff shadow

`fugue-release-guardian node-worker-shadow` reads the canonical sealed
`NodeWorkerJournal` from stdin in the configured Guardian observation
context. `node-worker-seal` can canonicalize a journal prepared from read-only
observations. Use a recent journal for the exact Node, Front, retained Worker
and monitored candidate. The shadow reuses the live claim preflight, checks
that the shared group fence is vacant on both sides of the observation, and
reports the component Lease, exact journal and optional retirement plan.
The projected advance and rollback digests cover the selection states
with their execution timestamps zeroed. Rollback reselects the retained
Worker at the next generation. A successful report also proves that the
retained listener currently serves the expected signed publication and
TLS canary, and gives the retained Pod UID, listener and canary digest.

`fugue-production-control draft-front-worker JOURNAL_CONFIG REQUEST SHADOW`
reads the verified group head from PostgreSQL and binds it to the shadow
report. The group has one ledger sequence, while each node keeps its own
Front activation generation. `inspect` shows the full approved payload.
Use the usual `record-intent`, offline `sign`, and `record-approval`
commands to save the authorization.

`fugue-release-guardian node-worker-approved-shadow JOURNAL_CONFIG INTENT_DIGEST APPROVAL_DIGEST`
checks the recorded owner signature and the group head before and after
fresh Kubernetes and TLS observations. An approval can outlive the
original observation window. The fresh observations must still match
the exact sealed journal, rollback canary, shared fence, and any
retirement plan. Initial group enrollment requires independent baseline
evidence. Both commands use read-only journal sessions.

The approved shadow also completes fresh route challenges and checks the
canary body on one held public TLS socket. When the journal pins a probe
Service, it checks a second socket on that Service too. Both must reach
the retained Worker and agree on the route proof. Front connection
inventory identifies the exact peer and listener. If the peer is
translated, Guardian requires a single established kernel mapping from
the original socket to the Front Pod. The Linux socket origin must have
read access to that connection tracking table in its own network
namespace. A missing mapping stops the approved shadow.

For a coordinated handoff rehearsal, pass the same canonical sealed journal
to `fugue-release-guardian node-worker-watch` on stdin before the Front
selects the candidate. When the existing driver seals the journal itself,
start `node-worker-watch --claimed GROUP NODE CANDIDATE_RELEASE_DIGEST`
before the lane runs. The watcher reads the group's shared claim and waits
up to ten minutes for a recent journal matching the node and release digest.
The first JSON line has phase `observing` once the
watcher has opened and attributed its own public connection to the retained
Worker. The watcher keeps that socket open while observing the durable and
live selection. It then opens new sockets on the public and optional probe
listener, checks the route against the original digest, and verifies the
Guardian result against the original arm and exact activation. The final
JSON line has phase `verified`. Treat a missing final line or nonzero exit
as an unsuccessful rehearsal. Source-address attribution has the same
connection tracking requirements as the approved shadow.

The Kubernetes object client uses plain GET. The only Pod exec calls read
the exact Front recipient and its local activation file. Keep the current
production writer until the replacement also proves peer stability, old
writer drainage and revocation, and production cutover. The watcher's
`verified` line records connection survival and the terminal serving result
for that journal only.

`fugue-production-control render-front-worker-cutover SPEC` renders a
Kubernetes List of policies and bindings for the configured authority
group. Set `namespace`, `group`, `guardian`, `daemonSetStatusWriter`,
`workerDaemonSets`, `componentLeases`, and `phase` in the JSON spec. The
controller and Lease lists must cover both directly declared and shared
Worker slots. Keep this list and the two identities fixed across phases.

Before installing `frozen`, verify the group has no claimed or activated
transaction and pause new requests into the old lanes. In the frozen phase
both Guardian and the runner are denied writes to the handoff inputs and
outputs, shared fences and leases, and enlisted Worker DaemonSets. The
DaemonSet status controller can still update the status subresource. After
verifying endpoint enforcement, revoke legacy credentials including
Pod exec access and prove that any previously admitted requests have
drained. The `native` phase reserves the protected mutations for the
newly provisioned Guardian identity and keeps ordinary group transition
journals closed. The same policies and bindings are updated in place.

`observe-front-worker-cutover SPEC KUBECONFIG CONTEXT` checks both reads
of the exact policy and binding revisions and requires current, warning-free
Kubernetes type checking. In the frozen phase it also checks for a vacant
transaction boundary and absent or explicitly released Leases. Record the
output together with separate evidence of endpoint enforcement, credential
revocation, request drainage and the read-only handoff rehearsal. The
observation command uses only GET and emits the digest of the live native
policy and binding revisions.

`fugue-release-guardian node-worker-dispatch CONFIG INTENT_DIGEST APPROVAL_DIGEST ATTESTATION`
uses the mounted `journalFile`, `cutover` and base64-encoded
`observerPublicKey` in CONFIG. A distinct technical observer signs the
canonical attestation for this production group, intent, approval and
sealed journal. The signature covers the native policy digest and separate
records for endpoint admission, legacy credential revocation, request
drainage, the handoff rehearsal and the native runtime. Retain those
records outside the dispatcher's credentials. The Guardian reads back the
exact native identity and the admission revisions itself.

Only creation of a new PostgreSQL execution claim can start the handoff.
Guardian writes that claim into the group fence, opens the original and
candidate sockets itself, and checks the native identity, attestation and
pending approval before forward writes. The normal legacy reconciler
leaves a native fence to this command. Repeating the same dispatch returns
the existing claim and any recorded terminal status. Use the same
invocation with `--recover` after a lost execution. It can reconcile an
existing provider fence, restore the retained Worker when needed, or
complete an already verified drain. It never arms or advances an existing
handoff. A claim with no matching Kubernetes fence or terminal result
needs independent provider readback before the journal can be settled.
Production enrollment and rollout are separate from this command.

After observing the installed native boundary and collecting the endpoint
admission, legacy revocation and request-drain evidence, initialize the
group with `fugue-release-guardian node-worker-baseline-checkpoint CONFIG`.
In addition to the settlement configuration, provide `kubernetes` with the
pinned API origin, CA digest and namespace UID, and `evidence` with
`endpointAdmissionDigest`, `legacyRevocationDigest` and
`legacyRequestDrainDigest`. Retain the underlying evidence with the
technical observer. These fields commit to separate records of provider
enforcement and completed revocation.

The `members` list covers the group's managed public Services. Each member
pins `node`, `nodeUid`, `frontDaemonSet`, `workerDaemonSetA`,
`workerDaemonSetB`, `serviceUid`, any `probeUid`, and the established
`canaryHost`, `canaryPath` and `canaryDigest`. The checkpoint inspects the
whole namespace inventory, checks that group fences and projections are
idle, and verifies each enrolled route and local Worker. An omitted
managed entry or a legacy direct Front listener blocks enrollment.

Sign the checkpoint's `witnessDraft` and retain the canonical envelope in
the independent evidence directory. Then run
`fugue-release-guardian node-worker-baseline-import CONFIG WITNESS_DIGEST`.
The command validates the observer signature and repeats the provider
checks. PostgreSQL records the initial version and its complete serving
snapshot atomically. Run the journal schema migrator before importing.

After recovery or dispatch reports a terminal outcome, run
`fugue-release-guardian node-worker-checkpoint CONFIG INTENT_DIGEST` with
a provider observer identity. It reads the pending PostgreSQL claim, the
immutable Kubernetes receipt and archive, the released group and
component Leases, the cleared projection, and the live serving route.
For a verified cutover with an approved retirement, it also reads the
DaemonSet exclusion and retirement receipt and checks that the previous
Worker's listeners are closed. Configure the observer's Kubernetes
identity for readback and the two pinned Front commands that read the
recipient and activation state. The command also sets its journal
connection to read-only. Keep the full checkpoint as observation evidence.

The independent observer reviews the checkpoint and extracts the
`witnessDraft` object. On the offline signing host, run
`fugue-production-control sign-execution-witness DRAFT REVIEWED_FILE_DIGEST OBSERVER_PKCS8_PEM TTL`.
The reviewed digest is the SHA-256 of the exact extracted draft file.
The command emits the canonical signed envelope. Place those exact bytes
in the independent evidence directory as `<sha256 hex>.json`. Keep the
observer's private key separate from the journal and Guardian.

`fugue-release-guardian node-worker-settle CONFIG INTENT_DIGEST WITNESS_DIGEST`
uses the same `journalFile` and `cutover` configuration plus the absolute
`witnessDirectory` and base64-encoded `observerPublicKey`. Witness digests
use the `sha256:` prefix. Settlement repeats the serving and closure
checks against the signed digests before advancing PostgreSQL. An expired
handoff that never selected the candidate retains the current verified
version. Replaying a settled result returns the recorded outcome for the
same witness. Missing or changed provider evidence leaves the claim
pending and preserves the last verified version.

## Storage audit ownership

`fugue-production-control observe-storage-audit-owner CONFIG` reads the
current storage audit owner, effective policy, activation receipt and
latest committed sample in one read-only PostgreSQL transaction. The
private configuration contains `databaseUrl` and `provider` with the
exact `database`, `role` and PostgreSQL `systemId`. Use a dedicated
observer with SELECT on `lifecycle_status_v1` and `lifecycle_activation`,
USAGE on `fugue_storage_audit`, and EXECUTE on `pg_control_system()`.
The observer checks the primary and rejects logins that can change
storage audit state or run a sample. Use the output to compare the
current database state with the legacy ownership receipt before cutover.

`fugue-production-control shadow-storage-audit CONFIG KUBECONFIG CONTEXT SPEC CANDIDATE`
compares the policy selected by PostgreSQL with the one published in
`storage-lifecycle.json` on the nominated ConfigMap. The specification
contains `kubernetes` with the pinned endpoint, CA digest and namespace UID,
plus `namespace`, `configMap` and `configMapUid`. Use an operator-provisioned
Kubernetes identity with GET on those two objects. The candidate is a standalone
storage audit policy document. The command reads the ConfigMap before and after
the database transaction and refuses a changed resourceVersion, recreated
object, or a policy mismatch. The report retains the complete target and
predecessor documents and their digests. The predecessor is the proposed
rollback for both providers. The report covers the storage audit policy field.
Online policy publication by the old workflow also changes other storage
settings. That lane remains open until all its writes are independently fenced
and the native writer is verified.

`draft-storage-audit JOURNAL_CONFIG REQUEST SHADOW` binds that report to
the last verified native journal version. Review the exact current, target
and rollback documents with `inspect` before using `sign` and recording the
intent and approval.
The old workflow's database access runs `pods/exec` with the PostgreSQL
administrator. Revocation must cover this path as well as its ConfigMap
and any other routes to PostgreSQL administration. A row trigger cannot
contain a principal that still holds administrator access.

The journal and policy provider share one PostgreSQL database for the native
write. `migrate-storage-audit-provider PROVIDER_OWNER_CONFIG` installs the
provider schema after the journal and worker schema are installed. The schema
owner can freeze the exact active policy with `freeze_native_policy`. This
preserves the worker's current sampling configuration while fencing policy
updates. Store the provider freeze evidence and verify legacy revocation
before importing the journal baseline or using `enroll_native_policy_writer`.
Use `storage-audit-policy-baseline-checkpoint CONFIG` and
`storage-audit-policy-baseline-import CONFIG WITNESS_DIGEST` to record the
verified initial policy and the signed technical evidence. The baseline
profile adds `systemId`, `database` and `legacyRevocationEvidence` to the
observer settings. The last field identifies the reviewed provider and
runner revocation record. The profile needs read access to the worker
activation table. The importer also needs INSERT on resource baselines.
Enrollment checks the frozen document and the exact baseline evidence. Give the
new isolated login SELECT on the journal input and execution tables, INSERT
on execution claims, and EXECUTE on `commit_native_policy`. Sampling, direct
provider table updates and journal approval writes use separate identities.

Before the first native publication, verify that the running release and its
rollback versions read the worker-owned PostgreSQL policy and that the old
`storage-lifecycle.json` ConfigMap key has been retired. The remaining
ConfigMap settings have their own migration. Use
`render-storage-audit-projection-fence SPEC` to prepare the admission pair
that prevents reintroducing the key or replacing the ConfigMap. Verify actual
enforcement and drain earlier admitted writes before relying on the pair.
`shadow-storage-audit-native` checks the pair and absence of the key and
reads the current PostgreSQL policy. The Guardian
command `storage-audit-policy-dispatch JOURNAL_CONFIG KUBECONFIG CONTEXT INTENT_DIGEST APPROVAL_DIGEST`
checks the signed approval and re-reads the approved Kubernetes projection
at its exact UID and resourceVersion. The claim, provider compare-and-swap,
and immutable receipt commit in one PostgreSQL transaction. Repeating a
committed request returns its existing claim.

Use `storage-audit-policy-checkpoint CONFIG INTENT_DIGEST` under a dedicated
read-only identity to observe the receipt and prepare a witness. The observer
profile contains `journalFile`, `observerKeyId` and `observerPublicKey`.
The dispatch principal cannot settle. The settlement profile also contains
`witnessDirectory`. Use `sign-execution-witness` to sign the reviewed
observation and `storage-audit-policy-settle CONFIG INTENT_DIGEST WITNESS_DIGEST`
to record it. The observer and settlement profiles need SELECT on the provider
freeze, authority, receipt, and policy tables, plus EXECUTE on
`pg_control_system()`. The settlement principal also needs INSERT on
execution results. A committed write with a pending witness leaves the last
verified journal version in place. Rollback uses another signed intent
selecting the exact preceding policy and a new receipt.

## Observation sample retention ownership

`fugue-production-control observe-sample-retention CONFIG` reads the active
owner and durable worker progress for network, performance and resource-usage
sample retention. Its private configuration has `databaseUrl` and a
`provider` object with `systemId`, `database` and `role`. Connect to the
exact primary over hostname-verified TLS using a distinct login. Grant
`USAGE` on `fugue_observation_maintenance`, `SELECT` on
`fugue_observation_maintenance.sample_worker_progress` and `EXECUTE` on
`pg_catalog.pg_control_system()`. The observer must have no role memberships,
sample write rights, maintenance execution rights, or `CREATE` on
`public` or `fugue_observation_maintenance`.

The report distinguishes an API writer with the worker in standby, the
worker selected with progress pending, and all three worker targets reporting
completed passes. A missing or mixed delete fence fails observation. The
proposed provider actions are derived from that database state. They grant no
release authority and do not validate live or rollback artifacts, the
independent worker scrape, or Actions/runner revocation.

For an already completed legacy transfer, keep the existing Worker selected.
Read-only observation works with the previous view. Baseline import needs
the `transfer_at` column from the updated
`internal/schemamigrate/observation_sample_retention.sql`. The schema owner
installs the view without running the activation script or changing grants.
After verifying that the legacy control identities have been revoked and
drained, use the native baseline commands:

```sh
fugue-production-control sample-retention-baseline-checkpoint CONFIG
fugue-production-control sign-execution-witness DRAFT REVIEWED_FILE_DIGEST OBSERVER_PKCS8_PEM TTL
fugue-production-control sample-retention-baseline-import CONFIG WITNESS_DIGEST
```

The private config names `journalFile`, `observerFile`, `witnessDirectory`,
`observerKeyId`, `observerPublicKey`, and the independently retained
`legacyRevocationEvidence` digest. Store the signed envelope in the witness
directory as its lowercase SHA-256 hex digest plus `.json`. Use a
read-only journal profile to draft and a separate principal with
`SELECT` and `INSERT` on `resource_baselines` and the journal reads used
by `ReadResource` for import. The journal must share the provider database;
grant the import principal read access to the upgraded progress view and
`EXECUTE` on `pg_control_system()` so it can recheck the checkpoint in the
append transaction. Use the same owner key configuration for
both. The technical observer key must differ from the production approval
key.

The import rereads all three fences and verifies that every Worker completed
a pass at or after the common transfer time. The checkpoint binds the exact
logical cluster, PostgreSQL system, database and transfer time. Additional
successful passes leave that identity stable. PostgreSQL records the
checkpoint and witness digest once in the native journal. The CLI and the
journal schema prevent dispatch claims for this resource. A component
rollback must leave sample retention with the Worker.

The 2026-11-28 legacy release attempt at `998ed6168` reached the production
transaction. PostgreSQL rejected admission because an existing sample
retention or ingestion transaction held the lock. A read-only query after
the attempt reported `owner=api`, no fence and zero worker passes on all
three targets.

## TLS issuer ownership shadow

`fugue-production-control observe-tls-issuer-owner CONFIG` reads the
persisted owner, policy generation and transfer checkpoint from the
PostgreSQL primary. The report distinguishes API ownership with leases
present, API ownership with those leases drained at the time of observation,
and worker ownership with the legacy metadata trigger enforced. The lease
snapshot uses the same one-minute grace as activation. It cannot replace
the writer lock and the lease check inside the transfer transaction.

The database administrator installs
`internal/schemamigrate/tls_issuer_observation.sql` after the TLS issuer
schema is present. The observer configuration uses the same private
`databaseUrl` and `provider` fields as the sample retention observer.
Use a dedicated login and grant `USAGE` on `fugue_tls_issuer`,
`SELECT` on `fugue_tls_issuer.writer_observation_v1`, and
`EXECUTE` on `pg_catalog.pg_control_system()`. The observer rejects direct
access to TLS tables, membership in other roles, and execution rights beyond
the TLS issuer peer check described below.

`fugue-production-control shadow-tls-issuer-owner CONFIG LEGACY_OBSERVATION`
compares the live read against a contemporaneous legacy observation of
the same database. Extract `owner`, `policyGeneration`, `transferUnix` and
`fenced` from the legacy owner report. Preserve JSON `null` for an absent
transfer timestamp. The comparison covers database ownership only.
Worker pass metrics, compatibility of the actual rollback images, and
revocation of the legacy operator still require separate evidence.

After verifying the provider-side legacy revocation, drainage, current
Worker continuity and the retained rollback with the Worker still owning TLS
issuance, import the already active Worker into the native journal:

```sh
fugue-production-control tls-issuer-baseline-checkpoint CONFIG
fugue-production-control sign-execution-witness DRAFT REVIEWED_FILE_DIGEST OBSERVER_PKCS8_PEM TTL
fugue-production-control tls-issuer-baseline-import CONFIG WITNESS_DIGEST
```

Use `journalFile`, `observerFile`, `witnessDirectory`, `observerKeyId`,
`observerPublicKey` and an `authority` object with four distinct SHA-256
references: `credentialRevocationDigest`, `requestDrainageDigest`,
`workerContinuityDigest` and `rollbackContinuityDigest`. Mount the reviewed
records by digest (hex part plus `.json`) in the independent witness directory,
alongside the signed witness. The technical signer reviews the content.
Grant the checkpoint profile read access and grant the separate import
principal the journal reads, baseline INSERT, SELECT on the TLS observation
view and EXECUTE on `pg_control_system()` in the same provider database.
The import rechecks the owner, writer fence, policy generation and transfer
time inside the append transaction. It records the observed transfer, the
four evidence references and the technical witness once. Normal execution
and direct journal claims cannot transfer the adopted maintenance owner.
Issuer policy updates and component
rollbacks retain their separate boundaries.

For an issuer registry move or journal successor, enroll only
`tlsIssuerDatabase` in the serving-route JSON as the pinned provider
identity and set `tlsIssuerObserverProfile` in the observation enrollment
to the private, absolute TLS issuer observer profile path. Apply the
current observer SQL and grant this reader EXECUTE on
`fugue_tls_issuer.worker_peer_observation_v1(inet)`. It returns only
whether the dedicated issuer login is connected from an enrolled Pod IP.
The serving check brackets the exact Ready Pod's readiness, active-pass
and completed-pass reads with ownership and peer reads on that primary.
A completed pass must follow the start of the observed container, and
ownership, transfer time and policy generation must remain stable. The
same check applies to the retained issuer on rollback.

## Database import Worker replacement

After the queue owner and drain trigger have been installed, a PostgreSQL
administrator can install
`internal/dbimportworker/app_database_import_rollout_observation.sql`. The
projection grants no access to raw queue rows, credentials, backups or
execution functions. Give a dedicated observer USAGE on
`fugue_app_db_import_fence`, SELECT on `rollout_observation_v1`, and EXECUTE on
`pg_catalog.pg_control_system()`. The observer verifies a pinned primary
and login over hostname-verified PostgreSQL TLS and rejects direct queue
or metadata access and worker execution permissions.

`observe-database-import CONFIG` reports the persisted Worker transfer,
legacy API fence, rollout drain trigger, current deadline and whether any
imports are still running. The private configuration contains the same
`databaseUrl` and `provider` fields as the TLS observer. Passing a legacy
drain ID and minimum remaining duration (for example `16m`) requires the
expected pause to be active with enough time remaining and no running jobs.
The command takes a read-only PostgreSQL snapshot with no Kubernetes or
GitHub credentials. It never pauses or resumes claims, and the report has
`executionEvidence=false`. After the native gate is installed, also grant
EXECUTE on `fugue_app_db_import_fence.native_import_release_observation_v1()`
to the observer. Its report identifies the open native intent and whether
claims are paused under it.

Use the owner profile of the PostgreSQL database containing both the
transferred queue and the production journal to install the gate.

```sh
fugue-production-control migrate-database-import-provider PROVIDER_OWNER_CONFIG
```

Keep the legacy release disabled while revoking its database and
Kubernetes authority and draining previously admitted requests. After
verifying revocation and drainage independently, the database owner
invokes `fugue_app_db_import_fence.freeze_native_import_release_v1` with the
exact journal cluster and Deployment resource ID, the two retained
evidence digests, and the claim, launch and settlement logins.
The freeze rejects active legacy drains and unresolved journal claims.
Installation alone leaves existing production scheduling in place.

Give read access to the relevant journal records and EXECUTE on
`native_import_release_ready_v1(text,text)` and
`native_import_release_drained_v1(text,text,text)` to the enrolled Guardian
and the registry rehome admission reader as needed. Give the publisher
claim insertion and Guardian launch insertion. The direct journal successor
executor can enroll the same login for those two operations. Keep
settlement distinct and give it terminal-result insertion and, for rehome,
its required closure record insertion. These logins have no table
ownership or history rewrite privileges. Keep the freeze record and
the journal in the same database backup. On a logical restore, changed
PostgreSQL role OIDs require the provider authority to be reverified
before dispatch or settlement.

The approval-backed claim pauses new imports atomically. The current
Worker can finish in-flight jobs. The normal launch and the registry
rehome paths require drainage before the Deployment write, and retain the
pause while the outcome is unknown. Resume occurs when the independently
verified terminal journal result commits. There is no pause timeout.
Before signing the terminal evidence, confirm the exact live or rollback
Worker is Ready, owns execution and reports a fresh queue poll on the
same fenced primary. Before allowing a rollback that replaces another Pod,
require the verified retained image and the same closed queue gate.

The provider migration keeps the existing Worker polling function and
records the latest successful poll's intent, source IP and PostgreSQL
timestamp while a native release is pending. The table has one row and
the Worker login cannot modify it directly. Applied and restored results
require a recent poll on the enrolled primary at commit.

For import Worker rehome or a journal successor, set only
`importDatabase` in the serving-route JSON to the enrolled
`{ "systemId": "...", "database": "...", "role": "..." }` and set
`importObserverProfile` in the observation enrollment to the absolute
path of the private `observe-database-import` profile. Grant the observer
EXECUTE on `fugue_app_db_import_fence.native_import_poll_observation_v1()`.
The observer checks the exact Ready Pod and waits for a new poll on that
primary, for that pending intent, from that Pod IP and after its
container started. PostgreSQL must see the original Pod IP. A pooler or
source NAT that hides it prevents automatic settlement. The same check
applies to the verified retained Worker after rollback.

## Backup execution queue observation

`fugue-production-control observe-backup-execution CONFIG` reads the backup
queue owner, ownership timestamp, and the most recent durable scheduling scan
from the enrolled PostgreSQL primary. The queue observer connects directly
to PostgreSQL. After the Worker functions are present, the administrator
owning the metadata and provider schema runs `migrate-backup-observations
PROVIDER_OWNER_CONFIG SYSTEM_ID DATABASE OBSERVER_ROLE`. The owner profile
uses the hostname-verified journal endpoint format. Prepare a dedicated
database login with CONNECT. The installer verifies the primary, installs
both scoped views and grants only schema USAGE, SELECT on those views and
EXECUTE on `pg_catalog.pg_control_system()`. The private runtime profile
has `databaseUrl` and `provider` with `systemId`, `database`, and `role`.

If CNPG admits the owner only through its local administration console,
do not enable remote superuser access just to stage observations. Run
`render-backup-observation-staging-sql SYSTEM_ID DATABASE` on reviewed
tools, then have the independent provider administrator run the resulting
SQL in the existing console with `psql -X -v ON_ERROR_STOP=1`. The SQL
pins the primary and refuses existing views or named default grants that
would make new views readable. It installs both projections in a single
transaction but grants no access and changes no queue owner or freeze.
The queue can already belong to the application role; leave its ownership
and grants unchanged. A projection over a queue with RLS is rejected.
Enroll the actual observer login and scoped grants separately; the
presence of the views alone is not production shadow or cutover evidence.
`render-backup-observer-enrollment-sql SYSTEM_ID DATABASE NEW_OBSERVER_ROLE`
is the local-console path for a fresh login. Run the emitted SQL with
`psql -X -v ON_ERROR_STOP=1` and supply a privately generated SCRAM-SHA-256
verifier through the `backup_observer_scram` psql variable in its stdin before
the rendered SQL. Keep the verifier out of command arguments, shell logs,
Git, and CI. The transaction refuses existing logins, provisions only the
scoped read grants, and defaults the new login to read-only for that database.
For a private forwarded TCP endpoint, the backup observer profile may include
`loopbackAddress` (`127.0.0.1` or `::1`). Set the forwarded port in
`databaseUrl`, keep the real PostgreSQL DNS name and `sslmode=verify-full`,
and pin the provider CA. The dial override cannot direct traffic to a
non-loopback address or disable verification of the real server name.

Optionally pass an independently observed Pod UID and RFC 3339 container
start time, and the previous scan timestamp for a before/after comparison.
The scan must come after the start and previous scan, be no earlier than
the ownership timestamp, and be at most two minutes old at readback. The
record by itself does not prove deployment readiness, that a particular
approved release serves, that old credentials were revoked, or that the
queue was drained.

For Guardian's registry-rehome and successor serving reads, enroll
`backupExecutionDatabase` in the route settings (instead of a public route)
and `backupExecutionObserverProfile` in the frozen enrollment settings.
The latter points to the absolute private configuration path; its database
identity must match the route enrollment. Guardian requires the sealed
single Worker and verifies the exact serving image and retained rollback
through its existing release path. It then checks the verified Pod's
`/readyz` and rereads PostgreSQL ownership and a fresh scan for that Pod
after its container start, allowing for bounded clock skew. Comparing a
retained serving event also requires a later scan in the same owner epoch.
These reads do not grant write authority or prove drainage. Keep the legacy
rollout witness until the native path is validated on the actual production
workload, including static RBAC and the separate API predecessor checks.

For API cleanup, a scan is not evidence of a completed backup. Install
`internal/schemamigrate/backup_execution_artifact_observation.sql` as the
source table and schema administrator, and explicitly add only EXECUTE on
`fugue_backup_execution.worker_postgres_artifact_v1(text,text,timestamptz)`
to the dedicated observer. While the sealed incumbent Worker is in service,
prefer the provider-bound command:

```sh
fugue-production-control observe-backup-worker-continuity \
  KUBECONFIG CONTEXT ARCHIVE PIN GROUP ENROLLMENT_CONFIG DATABASE_PROFILE
```

The independent enrollment contains `kubernetes` (`endpoint`, `ca_digest`,
`namespace_uid`) and `database` (`systemId`, `database`, `role`). The
Kubernetes reader needs the exact sealed source reads plus namespace GET,
Pod LIST and the serving ReplicaSet GET; no Kubernetes write or Secret
access is needed. Guardian checks the pinned release and its retained
predecessor, validates the fully converged single Worker and actual image,
and checks the exact Pod's sealed readiness probe. It gets the Pod name,
UID and running container start directly from Kubernetes and refuses to
emit evidence if the namespace, release, Deployment, Pod or database
ownership changes during observation. Before the separate API cleanup,
retain the exact output in a private file (use `umask 077`) and retain
its SHA-256 digest independently, with the `sha256:` prefix.

```sh
fugue-production-control compare-backup-worker-continuity \
  KUBECONFIG CONTEXT ARCHIVE PIN GROUP ENROLLMENT_CONFIG DATABASE_PROFILE \
  BASELINE_REPORT BASELINE_PIN
```

Run this after the exact cleanup release is Ready. The comparison uses the
same Worker release, rollback, Pod, container start, and ownership epoch.
It waits at most 90 seconds for a scan strictly later than both the baseline
scan and a PostgreSQL clock reading taken after the fresh Worker readiness
probe. It never requires a second backup run. A timeout or owner, Pod, or
release change produces no passing comparison. This is the Worker half
of cleanup evidence; independently verify the approved API predecessor,
forward and rollback targets, and that the deployed API explicitly disables
embedded backup execution. Neither report authorizes a release.

For a database-only observation, use
`fugue-production-control observe-backup-postgres-artifact CONFIG POD_NAME POD_UID CONTAINER_STARTED_AT`
with the name, UID and container start of the **same** independently verified
Ready Worker Pod. In one read-only PostgreSQL snapshot the observer requires a
fresh scan by that UID and a successful scheduled or retried logical PostgreSQL
backup after the recorded ownership transfer and container start. The latest
matching run must have finished within six hours under that Pod's claim prefix
and have a nonempty active dump artifact. The report includes completion time,
artifact count and bytes, without run or tenant identifiers, object keys, or
claim tokens. A missing report blocks using this as cleanup evidence; it is
not a general Worker rollout health gate. This observation does not verify
object availability or restore, prove the API predecessor and retained release,
or authorize any write.

The PostgreSQL maintenance queue has its own owner. Use
`fugue-production-control observe-backup-maintenance CONFIG` with the same
private runtime profile after installing the queue observations. The report contains
the maintenance and execution owners, backup-only queued, running and retrying
counts, and a check for the Worker's core queue grants. The handoff field
reports only the status, attempt count, timestamp and read-only result of the
retention preview tied to the ownership change. Install the updated view to use
`observe-backup-maintenance CONFIG TRANSFERRED_AT`. With the independently
observed transfer timestamp it requires a completed read-only preview for that
epoch and current Worker grants. Pair the observation with the maintenance
transfer's provider fence, revocation, drainage and verified serving Worker.
After observing the reviewed replacement API replicas, retain the provider's
`observedAt` as a time floor. Use
`observe-backup-maintenance CONFIG TRANSFERRED_AT AFTER_OBSERVATION_AT`
to require that the same Worker ownership epoch completed an executing global
retention job created after that floor. A handoff preview or an older job
does not satisfy this release check.

If the pinned production journal still has the v3 audit constraint, its
administrator can run `render-backup-freeze-audit-staging-sql SYSTEM_ID DATABASE`
and apply the rendered transaction with `psql -X -v ON_ERROR_STOP=1` through
the independent database console. This only expands the supported audit
event kinds. It does not grant any permissions, install a provider guard, or
freeze a queue. If the audit relation or migration lock is busy, defer the
change; the transaction does not wait behind live operations.

Stage the private provider objects with
`render-backup-maintenance-provider-staging-sql SYSTEM_ID DATABASE` and
`psql -X -v ON_ERROR_STOP=1` through the independent primary console.
It requires the queue observation and v4 audit, refuses to replace existing
objects, and leaves the shared metadata table and its legacy writers alone.
The stage creates no login and grants no privileges. Do not interpret an
empty private freeze table as a production fence.

On the same independent primary console,
`render-backup-maintenance-journal-roles-sql SYSTEM_ID DATABASE INTAKE RECORDER DISPATCHER`
prepares three distinct, fresh roles. They are NOLOGIN without passwords or
memberships. Intake can append intents, the recorder can append approvals,
and the dispatcher can only read the records and freeze observation; none
can call the provider freeze. The renderer refuses unrelated effective
table grants and never reuses existing roles. A private
journal profile can use `loopbackAddress` when routing through a local
operator tunnel. The database hostname and CA verification still apply;
the override can resolve only the configured hostname to a loopback IP.

Use `draft-backup-maintenance-freeze OBSERVER_CONFIG CLUSTER REQUEST SHADOW`
to bind the retained shadow JSON to the independently observed Worker epoch.
Run `internal/schemamigrate/backup_maintenance_shadow.sql` in a read-only
transaction on the pinned primary after installing the observation views.
Retain the single `fugue.backup-maintenance-shadow/v1` JSON result. It
compares the legacy handoff check and native queue projection in one snapshot.
The draft recomputes parity for the owners, epoch and bound preview result,
then matches the snapshot to the pinned primary and a fresh scoped observation.
Both observations require a subsequent executing retention result. A report
is not an authorization, and an arbitrary JSON file or a claimed `equal`
flag cannot substitute for matching evidence. Record the intent and the
owner's independent Ed25519 approval. Before enabling the dispatch login
and granting its one provider function, verify the exact submission and
the approval offline with `verify-approval SUBMISSION APPROVAL EXPECTED_KEY_ID OWNER_PUBLIC_PEM`.
Keep the independent trust profile and all login credentials outside Git
and Actions. With these checks complete, run
`apply-backup-maintenance-freeze DISPATCHER_JOURNAL_CONFIG
ACTOR INTENT_DIGEST APPROVAL_DIGEST`. The restricted dispatcher needs USAGE
on both schemas, SELECT on the two journal tables and the freeze observation,
and EXECUTE on `fugue_backup_execution.apply_approved_maintenance_freeze_v1`.
Keep its credential with the trusted signature verifier. The dispatcher and
roles it can assume must lack write access to the journal authorization and
provider tables.

The provider transaction checks the exact primary and Worker epoch under
the legacy ownership locks. It acquires the shared metadata table without
waiting; if a transaction is still using the table, let that transaction
finish and retry the signed execution. The transaction attaches the
ownership and handoff guards, verifies the completed preview and live Worker
retention, and atomically records the freeze, approval digest and actor in
both the provider receipt and the Fugue journal audit. A failed receipt
rolls back the guards as well as the freeze.
The Worker continues processing the queue while legacy ownership and handoff
marker writes fail. Give the independent backup observer SELECT only on
`fugue_backup_execution.maintenance_freeze_observation_v1` for this fence;
`fugue-production-control observe-backup-maintenance-freeze CONFIG CLUSTER SHADOW_DIGEST`
verifies the pinned primary, reviewed shadow, unchanged ownership epoch and
enabled provider triggers. The resulting report includes the intent and
approval digests. The production handoff separately requires provider
credential revocation and request drainage.

After independently verifying and retaining provider-side credential revocation
and request closure, run
`fugue-production-control observe-backup-maintenance-drainage CONFIG WITNESS_DIRECTORY CLUSTER SHADOW_DIGEST REVOCATION_DIGEST`.
It verifies that the retained revocation record matches the digest, then briefly
takes the three legacy PostgreSQL ownership locks in a read-only transaction
and checks the exact signed Worker freeze. If a lock is busy, no drainage
observation is issued; let the active pass finish and retry. Retain the JSON
output as the request drainage record. A successful lock observation does not
prove the Kubernetes credential was revoked or that non-PostgreSQL requests
have finished; the independent signer must review that evidence separately.

For a queue that already runs on the restricted Worker, use
`backup-maintenance-baseline-checkpoint CONFIG` and
`backup-maintenance-baseline-import CONFIG WITNESS_DIGEST`. Both use a private
profile with `journalFile`, `observerFile`, `witnessDirectory`,
`observerKeyId`, `observerPublicKey` and `authority`. The `authority` record
pins four distinct retained records by their SHA-256 digest: `shadowDigest`,
`credentialRevocationDigest`, `requestDrainageDigest` and
`rollbackContinuityDigest`. A separate technical observer signs the checkpoint
after reviewing the underlying records. Import repeats the provider read and
checks the exact frozen ownership epoch, signed freeze receipt, completed
handoff preview and newer executing retention in the same PostgreSQL
transaction as the journal append. Both commands validate that the drainage
record matches the freeze and the retained revocation digest. Import reacquires
the three locks before appending, so an active ownership operation blocks the
append even if the retained drainage record was valid when generated.
The journal role requires read access to the two maintenance projections and
the freeze audit, plus execution of `pg_control_system()`. Established Worker operation continues, and the
adopted checkpoint grants no new dispatch authority.

## Single-Deployment release draft

For a private leader-elected Deployment, the standalone release contract
must contain exactly the Deployment and its namespaced `leader-lease`
check. The current and retained release, and subsequent journal releases,
must keep the same Lease name and replica count. Configure only
`"leaderLease":{"name":"<sealed name>","uid":"<provider UID>"}` in the
independent serving enrollment. The observer needs GET for that exact Lease
in addition to its existing Deployment and Pod reads. The Lease is not
part of the release's write scope; ordinary controller renewals continue.

Serving readback requires a valid Lease renewal from the current container
of an exact Ready Pod whose owner and image match the approved version.
It checks the Lease on both sides of Pod readback. A stale, replaced, or
inconsistent Lease leaves the journal unchanged. Applied cutover settlement
compares a later renewal from the same holder and leadership epoch, so Pod
readiness alone cannot be mistaken for completion. This does not verify
that the leader has executed a particular reconciliation or prove that the
legacy deployment writer is gone.

Before cutover, `guardian-native-shadow KUBECONFIG CONTEXT PLAN_DIR CLUSTER_ID REQUEST_ID`
compares legacy and native publication planning against the same candidate.
It reads Kubernetes without publishing, checks the live Deployment UID and
resourceVersion, and requires matching predecessor, candidate, health, and
rollback bindings. The report is not an approval or proof of a live rollout,
rollback, or old writer revocation.

`guardian-native-draft` accepts the same arguments and emits a portable
intent and its exact payload. The draft still uses the GET-only transport
and does not record an intent or submit a release. Use the standalone
`fugue-production-control` command to keep review and approval out of GitHub:

- `inspect SUBMISSION` prints the bound intent and its digest. Review the
  draft's bound plan and predecessor, not just a source revision.
- `sign SUBMISSION EXPECTED_DIGEST KEY_ID PRIVATE_PKCS8_PEM TTL` works without
  a network connection. It requires the reviewed digest and an owner-only
  Ed25519 PKCS#8 PEM key. The private signing key stays off the journal,
  provider, and CI hosts.
- `verify-approval SUBMISSION APPROVAL EXPECTED_KEY_ID OWNER_PUBLIC_PEM` checks
  the signed intent and expiry offline. Compare the reported public key
  fingerprint with the independently enrolled owner key before recording the
  approval.
- `record-intent JOURNAL_CONFIG ACTOR SUBMISSION` and
  `record-approval JOURNAL_CONFIG APPROVAL` append to PostgreSQL. Give the
  unsigned intake principal SELECT/INSERT on intents and INSERT on audit.
  Give the separate approval principal SELECT on intents, SELECT/INSERT
  on approvals and INSERT on audit. The approval profile also needs the
  trusted owner public keys. Both database roles are restricted to those
  journal operations. The caller label identifies the submission in audit.

### Static Kubernetes credential rejection

After freezing the resource, independently inventory every Kubernetes API
entry point accessible to the former writers, including direct endpoints
and any aliases or tunnels they actually use. A load balancer request does
not show that all its backends reject the credential. Inventory every old
static client certificate by its leaf SHA-256 fingerprint; also track
non-certificate credentials and access paths separately.

`fugue-production-control observe-legacy-kubernetes-credential-set CONFIG`
reads a private JSON profile with schema
`fugue.legacy-kubernetes-credential-set/v1`. Each `endpoints` entry provides
`enrollmentFile`, `readerKubeconfig`, and `readerContext`; the enrollments
must all name the same frozen namespace and Deployment UIDs, generation
and resourceVersion. Each `credentials` entry provides `kubeconfig`,
`context` and `certificateDigest`. All file paths must be absolute.
Each source context must point to one of the pinned endpoints. Keep the
private key on the independent observer host.

The command first confirms the protected revision using each endpoint's
separate GET-only reader. It then presents each exact certificate, without
bearer credentials, to every listed endpoint. Only a TLS-verified
Kubernetes 401 counts as rejection. Forbidden, outages, incomplete probes,
and drift during the final readbacks fail the command. The sorted
`inventoryDigest` binds the listed endpoint/CA identities and certificate
fingerprints to the reviewed resource revision. Retain the report with
the independently verified route and credential inventory. Rejection of
every listed pair does not establish completeness of that inventory,
revoke non-certificate access, or prove drainage of in-flight requests.

## API-independent bootstrap

The standalone `build-native-control` workflow builds Linux candidate binaries
for the API, bootstrap, Guardian, declarative release executor,
production-control CLI and Front. It exports Linux/amd64 OCI archives for
the root Dockerfiles, including diagnostic, SSH, storage-maintenance and
operator images, plus a Linux/arm64 PostgreSQL operand archive. Candidate
coverage is checked against Dockerfiles without reading the legacy release
catalog. Each `native-*-linux-*-oci` artifact group contains the source
revision, checksums, and exact manifest and config digests. Shared images,
including Edge images for DNS and Front, are archived once per architecture
and revision. The CloudNativePG build uses the source-tree catalog with no
approved operands. Operands and operator candidates require independent
compatibility review before they can be used together.
Hosted runners upload to the run's artifact storage using source read
permissions. Retain reviewed archives or immutable images in independent
custody before a disconnected drill. Guardian verifies the imported image
and requires separate Fugue approval before a release can proceed.

The candidate workflow also runs Kubernetes admission and PostgreSQL journal
integration tests in a loopback-only container. It stages the test binary and
provider fixtures before isolation. The tests exercise an approved upgrade,
rollback, replay and no-write settlement against the local providers.
Production acceptance requires the separately observed live exercise.

The API candidate uses the `native` image target and the
`fugue_native_control` Go build tag. It has no bundled participation
policy or Python reconciliation worker. The settings from a sealed
predecessor can still appear on its Deployment without starting that worker.
The default Docker target remains the legacy build while participation
uses the existing production writers. Before promoting the native image
for production, verify per-resource shadow parity, freeze and revoke
both legacy writers, and verify the native participation paths needed by
the enrolled nodes. Apply that gate to rollback images as well. An older
image containing the legacy worker is eligible only while the provider
continues to deny all writes from that worker.

Verify each archive using pins retained with the reviewed source revision.
The archive SHA-256 comes from `SHA256SUMS`, and the manifest and config
SHA-256 values come from `OCI_DIGESTS.tsv`. The bootstrapper checks the
complete archive, architecture, revision label, config and each layer offline.
Pass a file path or `-` to read the archive from standard input. Platform
defaults to `linux/amd64`. Pass `linux/arm64` for an arm64 PostgreSQL archive.

```bash
fugue-release-bootstrap verify-candidate-oci-archive ARCHIVE SOURCE_SHA \
  ARCHIVE_SHA256 MANIFEST_SHA256 CONFIG_SHA256 [PLATFORM]
```

From a host with separate registry intake credentials, `skopeo copy --all
--preserve-digests oci-archive:api.oci.tar docker://REPOSITORY:candidate-REVISION`
can import an archive after checking `SOURCE_REVISION` against the reviewed source
and matching the archive against `SHA256SUMS`. Compare the imported raw
manifest digest with `OCI_DIGESTS.tsv` and use its immutable digest reference
for the release draft. Generate the receipt that preparation consumes from
the reviewed plan and the imported image. For these single-manifest archives,
pass the manifest digest as both the top and platform digest:

```bash
fugue-declarative-release receipt-independent "$REVIEWED_PLAN" api "$REGISTRY" \
  "$MANIFEST_DIGEST" "$MANIFEST_DIGEST" "$CONFIG_DIGEST" "$READ_ONLY_REGISTRY_AUTH_FILE"
```

The command downloads and verifies the manifest, config and every layer
from the reviewed plan's independent repository. The receipt is a
preparation input. Guardian still requires a signed approval for the exact
intent and checks the registry again before enabling a write. Confirm the
verified rollback image is independently retained before enabling a writer.

Build the standalone image with `Dockerfile.release-bootstrap`. It does not
contain the Fugue API, Python, or a provider administration client. Run it
outside the API Deployment's lifecycle. It connects directly to PostgreSQL;
publication and observation also require the dedicated in-cluster identity
and Kubernetes CA. It does not apply policy, grant access, or modify the
Deployment directly. Guardian remains the sole workload writer.

Mount one read-only bootstrap configuration per command. The fields are
`mode` (one of `publish`, `observe`, `anchor`, `settle`), `journalFile`,
`actor`, `cutover` (the exact native `KubeDeploymentCutover`), the
`dependencyService` used by Guardian, `observerPublicKey` (base64 Ed25519
public key), and `witnessDirectory` (read-only, with execution witness
files named by the hexadecimal part of their digest plus `.json`).
Only the publisher takes `registry` and optional `registryAuthFile`.
Keep identities separate in Kubernetes and PostgreSQL, not just in the
command profiles: publication cannot anchor or settle; observation only
reads; the anchoring and settlement principals have no provider mutations.
The profiles do not install roles or grant permissions.

- `publish INTENT_DIGEST APPROVAL_DIGEST ATTESTATION_FILE` requires a signed
  attestation covering the exact release boundary, including separately
  recorded endpoint admission, old credential revocation and request
  drainage, active native Guardian, node pull tests and registry retention.
  The observer can read the boundary with `guardian-native-boundary`
  (same arguments and GET-only transport as `guardian-native-draft`).
  The bootstrapper checks the signature, binding and freshness before the
  claim and before each publication write. It does not create or sign the
  supporting evidence.
- `observe INTENT_DIGEST` performs Kubernetes GETs and reads the journal.
  It reports the candidate or previously verified version actually
  serving; it does not conclude that this execution can no longer write.
- `anchor GENERATION VERSION_DIGEST WITNESS_DIGEST` and
  `settle INTENT_DIGEST OUTCOME GENERATION VERSION_DIGEST WITNESS_DIGEST`
  append only to PostgreSQL and require a signed execution witness using the
  `provider-observer` key ID. Settlement checks the original persisted claim.
  Neither operation needs a Kubernetes token.

Compensation still runs through Guardian and remains bound to the approved
rollback. A failed or lost submission must not be replayed as a new intent to
clear its fence. This bootstrapper is not authority to recover arbitrary
unhealthy or deleted workloads; such a recovery must have its own fenced
operation and proof before the API release path can be cut over.

The journal registry-rehome lifecycle also supports enrolled standalone backup
execution, database import, and TLS issuer Workers. Their sealed releases have
no legacy `delivery` field. Native successor preparation and verified rollback
keep that field absent and bind the exact journal scope, archived workload,
retained artifacts, and write fence. The legacy Guardian publisher still
rejects these bundles. For the backup execution Worker, settlement requires
both Pod readiness and a fresh durable scan by that exact Pod.

The [native journal recovery drill](../backup-restore-runbook.md#native-production-journal-recovery)
pins a read-only, whole-journal fingerprint to the same PostgreSQL snapshot as
the backup. Restore verification does not give the bootstrapper credentials or
settle an unresolved claim. The provider must be reconciled independently
before re-enabling dispatch, including writes after the backup point and any
authority bound to pre-restore database role OIDs.

## Guardian execution

- On an approved, marked DesiredRelease, Guardian compares the live pointer,
  candidate, and rollback monitor with the signed journal payload. It reserves
  an append-only launch entry under the pending resource fence and passes the
  exact pointer resourceVersion, candidate, LKG monitor, intent, and fence to
  its child. Publication and child launch consume different permissions. A
  recorded launch is never renewed or replayed, even if Guardian crashes before
  starting the child. Unknown outcomes require separate observation and recovery.
  A dedicated native Guardian must be configured with
  `FUGUE_RELEASE_NATIVE_REGISTRY` (explicit HTTPS registry host, optionally with
  port), and optionally `FUGUE_RELEASE_NATIVE_REGISTRY_AUTH_FILE` (mounted
  read-only JSON with `username` and `password`). Neither the mounted credential
  nor authorization to promote is provided by GitHub.
- `FUGUE_RELEASE_NATIVE_JOURNAL_FILE` names a read-only mounted JSON file
  containing `cluster`, `database` (one PostgreSQL endpoint with hostname-verified
  TLS), and `ownerPublicKeys` (key ID to base64-encoded Ed25519 public key).
  Provision the principal outside GitHub: `USAGE` on `fugue_control`, `SELECT`
  on intents, approvals, resource baselines, claims, results and launches, and
  `INSERT` only on `execution_launches`. It must not own the schema. It cannot
  add approval or terminal records or update and delete historical entries.
  Claim, launch and completion entries are written to the execution audit
  in the same SQL transaction. If the audit fails, no corresponding entry
  or authorization commits.
- The dedicated writer handles exactly one enrolled target. It does not start
  legacy candidate imports, authority activators, or the legacy artifact
  pruner, and it will not publish status or reconcile an unmarked pointer.
- Before leasing and writing, the child reads the immutable approval-bound
  execution snapshot and exact monitor record, verifies the full forward and
  rollback OCI images directly from the registry, and rechecks the pointers
  after acquiring the component Lease. Current-only repair does not walk or
  require the historical predecessor. A marked target cannot fall back to the
  Python verifier or the historical artifact shortcut. This adapter supports
  one existing Deployment and one approved image per manifest, including every
  declared sidecar and init container. It does not authorize deletion,
  additional image volumes, or delegated writes.
- Each native workload write is one UID/resourceVersion-bound server-side
  apply with no forced ownership transfer or client replay. A rejected CAS
  or unknown response cannot authorize compensation against a drifted
  Deployment, or be treated as a completed execution.
- A registry readback from Guardian does not prove that nodes can pull with
  GitHub disconnected, that registry retention pins both versions, or that old
  writers have been revoked and drained. Before switching a resource, prove all
  three, along with exact rollout/rollback and admission at the serving
  endpoints. An existing LKG pointing at GHCR cannot be adopted by merely
  copying its bytes to another registry: its sealed manifest uses the original
  immutable reference. The registry transition needs its own verified baseline
  and cutover procedure. Do not rewrite its historical monitor record to
  synthesize that evidence. The
  [registry-only rehome draft](../backup-restore-runbook.md#sealed-release-recovery-archive)
  checks the two image projections without opening a production writer.
  Companion Services may appear in its read-only context; this does not
  widen the native Deployment executor's admission or write set. Static
  ClusterRoles, ClusterRoleBindings, namespaced Roles and RoleBindings, and
  ServiceAccounts can also be compared by exact identity and included in the
  offline recovery input. RBAC-bearing releases require an exact installed
  companion freeze and a separately enrolled GET-only admission reader.
  The initial registry move, pending readback, each successor, compensation,
  and verified rollback compare the original sealed permission declarations,
  UIDs, resourceVersions and generations; the successor's signed policy scope
  includes the same permission fences. None of those paths writes permissions.
  The dispatcher also reconstructs both reviewed templates from the exact
  sealed archive before reserving a claim. The offline bootstrap can verify
  the same reconstruction from an independently pinned private bundle; it
  does not contact the API or the journal or promote either version.
  A frozen-pending observer can inspect an existing single-use claim after a
  lost response without redispatching it. It requires the plain Deployment
  freeze, removal of the temporary webhook exception, an enrolled read-only
  provider context, and the exact sealed archive; it checks original or next
  generation placement and brackets the read with the monitor, desired
  pointer and journal. Its result is placement evidence only. It neither
  certifies route health or request drain nor permits claim settlement.
- The registry-only move has a separate, internal image patch and readback.
  The patch is built from the reviewed spec and issued once against the
  current Deployment UID and resourceVersion. It replaces the image locations
  and their existing pod-template artifact stamp only. After a lost reply,
  readback reconstructs the signed source spec from the next live generation
  and verifies the active Pod image IDs and companion Service identities
  without repeating the write. This is placement evidence only: it does not
  settle the journal, create a new release seal, verify route health, or prove
  node pulls without GitHub. Ordinary release execution cannot dispatch the
  registry-only move.
- The journal reserves registry rehome under the same Deployment lock as
  ordinary releases. In addition to current owner approval, it requires a
  separately signed, short-lived receipt for the next fence and exact
  provider write, live admission readback, old credential revocation and
  request drainage, and independent pulls and retention of both artifacts.
  The provider observer signs the reviewed evidence offline with
  `fugue-production-control sign-registry-rehome-admission DRAFT REVIEWED_FILE_DIGEST OBSERVER_PKCS8_PEM TTL`.
  The reviewed draft contains the original observation time and the evidence
  digests. The signer caps validity from that original time.
  The dedicated database writer appends that receipt to
  `registry_rehome_admissions` in the claim transaction. Ordinary runtime
  roles must not have INSERT there. Journal recovery v2 includes the signed
  admission; v3 also covers the signed no-write closure. Verify a v1 or v2
  backup against its restored schema before upgrading.
  Replays and restores never issue another claim. The internal dispatcher
  rechecks the exact freeze bundle, independently pinned API endpoint, CA
  and namespace UID, live release source, and pending claim before sending
  the single request. While ordinary release writes stay frozen, the
  provider webhook compares the actual old/new Deployment and rechecks the
  signed claim and owner approval using a SELECT-only identity. The
  [admission chart](../../deploy/helm/fugue-release-rehome-admission/README.md)
  reserves the internal endpoint before the service is activated with the
  exact intent and approval. A lost reply or webhook outage does not
  trigger another write. Install and
  positively verify the fail-closed webhook on every serving endpoint
  before enabling the temporary writer exception. A policy object's
  readback alone is not that verification. The standalone Guardian's
  `registry-rehome-dispatch` command is gated by these prerequisites. For a
  no-write outcome, the separate settlement command requires signed proof of
  temporary writer closure, drainage and original-version health, then
  repeats frozen readback before atomically retaining the result and receipt.
  An applied move still needs a separate forward and rollback baseline.
  A migration proposal cannot become a last verified release.
- Before enrolling the journal baseline, run
  `fugue-production-control shadow-release-registry-rehome KUBECONFIG CONTEXT ARCHIVE PIN GROUP CLUSTER REQUEST MIRROR_CONFIG`
  with read-only Kubernetes and registry access. It reads the live release
  and both mirrored artifacts, then reports the exact unsigned `submission`,
  its intent digest, the proposed patch digest and the Deployment resourceVersion
  used to build that patch. Extract the submission with `jq '.submission'` and
  inspect it with `fugue-production-control inspect`. Preserve the payload bytes
  from the submission when requesting owner review.
  The journal-backed draft uses the same checks and also verifies that the
  enrolled baseline matches the live release before and after the reads.
  After pinning the exact Kubernetes endpoint and CA, protected namespace
  and Deployment version, and the independent admission CA, use
  `fugue-production-control preview-registry-rehome-admission KUBECONFIG CONTEXT ARCHIVE PIN SUBMISSION INTENT_DIGEST ENROLLMENT_CONFIG CA_FILE`
  to calculate the policy scope and provider write digests for the reviewed
  intent. The command reads the live Deployment through a GET-only transport.
  It produces digest inputs for technical review; active admission, credential
  revocation and request drainage each require separate evidence.
- To check preservation of the current and rollback artifacts before that
  transition, provision an independent HTTPS registry and replicate the
  original OCI content byte-for-byte. The [release origin chart](../../deploy/helm/fugue-release-origin/README.md)
  provides a TLS reader and a separate local intake for this purpose. In each destination repository, retain
  it under `fugue-recovery-sha256-<64 lowercase hex digits>`. Run
  `fugue-production-control verify-sealed-release-recovery-mirror CONFIG KUBECONFIG CONTEXT`
  from a host that can read the Kubernetes monitor records without GitHub or
  the Fugue API. Use a static TLS kubeconfig with only ConfigMap read access
  (`get` on the relevant records, `list` in their namespace for the bounded
  rollback history). The configuration contains `namespace`, `component`,
  `registry`, optional `registryAuthFile` (a private absolute JSON file with
  `username` and `password`), and `forwardRepository` and
  `rollbackRepository`. The command obtains both receipts from the immutable
  records, matches the rollback by the complete execution identity and
  byte-exact LKG manifest, and rejects missing or ambiguous history. For
  a legacy direct Deployment, the verifier can reproduce the archived LKG
  from the predecessor's independently verified forward record using the
  original direct renderer. The renderer only changes the release stamps
  for this comparison. The v2 archive retains both original manifests and
  repeats the comparison offline. Native and Guardian releases still
  require a byte-exact predecessor. The mirror check
  checks both deterministic tags before and after a full platform artifact
  readback against the independent origin, then rechecks the source objects.
  If the monitor is updated during the read, retry against a stable pointer.
  `observe-sealed-release-recovery-pair NAMESPACE COMPONENT KUBECONFIG CONTEXT`
  reports just the source records and does not need registry access.
  Guardian's ConfigMap cleanup keeps the active record's exact direct
  predecessor even when it falls outside the ordinary history window and
  there is no Guardian DesiredRelease. If several records match, cleanup
  keeps them all so it cannot manufacture a unique rollback by pruning.
  This safeguard does not set registry retention or preserve OCI blobs.
  Before taking Kubernetes offline, preserve both complete immutable
  records using the [sealed release recovery archive](../backup-restore-runbook.md#sealed-release-recovery-archive).
  The bootstrap can recheck the independently pinned archive without any
  Kubernetes, database, GitHub, or Fugue API credentials, optionally
  streaming the two independent registry copies as well. It cannot say that
  an archived pair is still current. Confirm registry retention separately,
  then test uncached pulls from the actual target nodes with GitHub
  disconnected. No mirror report substitutes for a sealed release or owner
  approval.
- `ObserveServingRelease` is read-only. It separately verifies the exact
  marked pointer, immutable monitor record and live Deployment, matches the
  ReplicaSet/Pod ownership chain and actual image IDs, and checks recent
  local, dependency, and route health. It never advances the PostgreSQL
  last-verified version: that additionally needs proof this claim cannot
  issue a delayed write. Unknown state is not proof of no write.
- `NewWitnessedExecutionJournal` authenticates content-addressed baseline
  and terminal attestations from a separately configured, resource-scoped
  provider observer, never from the owner approval key or publication input.
  An attestation binds two independently retained records: the positive
  readback and the proof of old-writer drainage or terminal write closure.
  Terminal attestations also bind the exact intent, approval, fence, and
  outcome. An unavailable, stale, or mismatched witness cannot advance the
  head. This verifier does not collect either record, provision signer keys,
  or establish that production drainage has occurred.
- Guardian status reports the serving record separately from the durable
  last-verified record. A healthy provider pointer with an unresolved journal
  claim remains `verifying`; a missing journal does not advance status.
