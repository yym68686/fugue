# Fugue backup restore runbook

This runbook covers Fugue backup and recovery. For resources enrolled in
native production control, use the Fugue release and recovery path. A source
push or successful build is not a production approval. A resource still on
the legacy path must complete its writer handoff before the native executor
may write to it.

## Offline control-plane restore

Use offline restore when the Fugue API store is unavailable, corrupted, or needs
to be recovered outside the running control plane.

1. Stop control-plane writers.

   Scale the API/controller writers down or otherwise fence writes before
   restoring the database. Do not restore into a live writable database.

2. Locate the artifact.

   ```bash
   fugue backup artifact ls --target-type control-plane-db
   fugue backup artifact show <artifact-id>
   fugue backup restore control-plane \
     --artifact <artifact-id> \
     --mode offline-control-plane
   ```

   If the API database is unavailable, use the object store directly. Each
   backup directory contains `manifest.json` plus the PostgreSQL dump object.

3. Download the dump and manifest from the configured backend.

   The manifest records target type, run id, policy id, object key, size,
   SHA-256 checksum, store fingerprint, and invariant summary.

4. Verify the artifact.

   Compare the dump SHA-256 with the manifest value before restoring.

5. Restore PostgreSQL.

   ```bash
   pg_restore --clean --if-exists --no-owner --no-privileges \
     --dbname "$FUGUE_DATABASE_URL" postgres.dump
   ```

6. Start the control plane in read-only or single-writer mode first.

   Verify `/readyz`, `fugue admin backup status`, and control-plane store
   invariants before bringing all writers back.

7. Record the restore run.

   ```bash
   fugue backup restore run --plan <restore-plan-id>
   ```

## Sealed release recovery archive

Before a GitHub-disconnected recovery drill, stage the last verified release
and its exact rollback record on an encrypted filesystem. Use the dedicated
GET-only Kubernetes observation context; the new absolute directory must not
exist.

```bash
fugue-production-control capture-release-recovery-archive "$NAMESPACE" "$COMPONENT" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$NEW_PRIVATE_DIRECTORY"
```

The command publishes `sealed-release.json` with mode `0600` only after
checking the current pointer, both immutable records, and the rollback
manifest. The archive contains the original execution plans, manifests,
verified terminal results, and artifact receipts. For a legacy direct
Deployment, archive v2 also verifies that the recorded rollback is exactly
the result of applying the direct renderer's release stamps to the original
verified predecessor. Use a v2-capable bootstrapper to verify that archive.
Treat it as sensitive:
do not put it in Git, an Actions artifact, or a public bucket. The command's
JSON output contains only the archive digest and release identities. Put
the archive in independent custody and pin its digest, source cluster,
namespace, component, pointer UID and verified release identities in a
separately retained inventory. Do not recompute the trusted digest from
the copy presented for recovery.

```bash
fugue-release-bootstrap verify-release-recovery-archive "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256"
```

This mode opens no production connection. To also check the independent
registry copies, append the absolute `MIRROR_CONFIG` path with `registry`,
optional `registryAuthFile`, `forwardRepository` and `rollbackRepository`.
It reads only that registry, using the archive's pinned receipt for each
version. It does not modify a historical manifest to use a mirror, authorize
a rollout, recreate provider state, or prove that a node can pull without
GitHub. Record those checks separately in the recovery drill.

For a release still using a registry that is being retired, use the same
archive and mirror configuration to draft a registry-only rehome:

```bash
fugue-release-bootstrap draft-release-registry-rehome "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$MIRROR_CONFIG"
```

Use the same independent repository for the current and rollback images.
The draft compares both sealed Deployment PodSpecs, changes only the digest-
pinned image references in the projection, and reads through both mirror tags
and all runtime image blobs. Same-namespace Services and static permissions
objects (ClusterRoles, ClusterRoleBindings, Roles, RoleBindings, and
ServiceAccounts) can be read-only context: their declarations must agree,
ignoring only the three release provenance stamps. Aggregated roles, changed
companions, other resources, and unverified container or volume images reject
the draft. The result contains identities and digests, not an apply manifest.
It does not prove live companion agreement, runtime pull by the nodes, writer
revocation, or a verified cutover. Drafts with permissions companions require
additional independently verified permanent fences. Do not apply a draft or modify the original monitor records to
treat the draft as a new baseline.

For an approval-ready review, use the existing Deployment's canonical
journal resource (`kubernetes/<namespace>/deployment/<name>`), not a
separate registry lane. Build an exact Kubernetes GET access checklist
offline before setting up the source observer:

```bash
fugue-production-control plan-registry-rehome-observer "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$GUARDIAN_GROUP"
```

This prints named reads, not bindings, and has no provider credentials.
Scope each rule by resource name and namespace (an empty namespace is
cluster scope). If the independently read legacy Guardian desired pointer
references a retained record, pass its exact record digest as the optional
final argument. The checklist adds alias and status reads only when that
record differs from the verified stable Guardian record. Do not grant wildcards,
ConfigMap listings, Secrets, or mutations to the source observer. Initial
archive discovery requires a different reader that can search history;
review of an already sealed archive revalidates only the exact pinned
pointer and record names. With the dedicated source observer, check live
state first:

```bash
fugue-production-control observe-release-registry-rehome "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$GUARDIAN_GROUP" "$READ_ONLY_KUBECONFIG" "$CONTEXT"
fugue-production-control draft-release-registry-rehome "$READ_ONLY_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$GUARDIAN_GROUP" "$REQUEST_ID" "$MIRROR_CONFIG"
```

The second command requires a pre-existing verified journal head with no
pending claim. It compares the live Deployment and each named read-only
companion to the archived declarations and repeats the source and journal
reads after checking both mirror copies. For RBAC, the reader needs only
`get` on the named permission companions. It checks rules, bindings,
ServiceAccount token automount and secret references, plus stable UIDs and
resource versions. Draft v2 with RBAC companions requires an installed,
verified companion freeze and an independent GET-only admission reader.
To prepare that boundary,
render the exact fail-closed companion policies from the pinned archive and
live shadow submission. This output protects only those names and allows
no mutation exception, including for Guardian:

```bash
fugue-production-control render-registry-rehome-permissions-freeze "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$REVIEW_SUBMISSION" "$REVIEWED_INTENT"
```

Rendering is not approval or installation. The matching
`observe-registry-rehome-permissions-freeze` command takes the same arguments
followed by a GET-only Kubernetes context's kubeconfig and name. It checks
each persisted policy and binding and repeats the pinned live reads, but
does not prove admission at the serving endpoints, revocation, or request
drain. The existing `preview-registry-rehome-admission` command also accepts
the v2 shadow submission. Its proposed policy digest includes every exact
permissions freeze and reports their count, while the provider write still
describes only the Deployment patch. That preview does not require the
policies to be installed. After independently authorizing installation, use
`observe-registry-rehome-admission` with the same arguments and a read-only
context that can also GET the exact webhook, policies, and bindings. It
requires the entire persisted boundary before and after the patch read.
That does not show that live admission has propagated to all API endpoints.
None of these operations authorizes a write. Either version is an intent for
`inspect`, owner `sign`, and journal recording. V2 additionally requires
the permanent companion freeze during dispatch and terminal observation,
and during every subsequent upgrade or rollback. The intent is not a
Deployment patch or fresh baseline evidence. An approved registry rehome is rejected by the ordinary
claim path; only the dedicated Guardian command may reserve a rehome claim.

Package the reviewed intent and exact source archive for independent custody:

```bash
fugue-production-control pack-release-registry-rehome "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$REVIEW_SUBMISSION" "$NEW_PRIVATE_DIRECTORY"
fugue-release-bootstrap verify-release-registry-rehome "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256"
```

The first command creates `registry-rehome-recovery.json` in a new private
directory. It keeps the original archive byte-for-byte and derives the current
and rollback Deployment templates from their own sealed records. Companions
never appear in those templates. Both commands output only the
identities and digests. Retain the bundle and its pin independently of each
other, outside Git and Actions. Optionally pass the second command an absolute
JSON config with `registry` and optional `registryAuthFile` to re-read both OCI
images from that origin; the bundle pins the repository. Neither command
authenticates production approval, grants write access, or certifies rollout,
rollback, or serving health. Do not apply the templates as a recovery shortcut.

To stage byte-exact inputs for the next Guardian baseline without a provider
connection, export the retained versions into separate, new private directories:

```bash
fugue-production-control stage-release-registry-rehome-input "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" current "$NEW_CURRENT_DIRECTORY"
fugue-production-control stage-release-registry-rehome-input "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" rollback "$NEW_ROLLBACK_DIRECTORY"
```

Each `manifest.json` retains the corresponding archived resource set,
including unchanged Service and static RBAC companions. Only the reviewed
Deployment image references and its image stamp at that version are relocated. The output
identifies the role, companion identities, original monitor digest, and the
new exact manifest digest. Keep the input and the original archive private.
This is offline staging, not a fresh registry readback or a release seal.
Do not apply the staged set: the current single-Deployment native executor
does not accept sets with companions, and staging neither changes the live
monitor pointer nor establishes the new journal LKG.

A relocated Deployment artifact does not relocate images configured for
workloads that the component will create later. Verify those consumers'
effective settings and uncached target-node pulls separately before counting
the component as independent of GitHub.

Use the same pinned bundle to derive one proposed handoff identity for the
two exact manifests, relocated OCI receipts, original monitor identities,
health contracts and enrolled predecessor generation:

```bash
fugue-production-control stage-release-registry-rehome-baseline "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$NEW_BASELINE_DIRECTORY"
fugue-production-control verify-release-registry-rehome-baseline "$BASELINE" "$INDEPENDENTLY_PINNED_BASELINE_DIGEST" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256"
```

The baseline pin is the `baselineDigest` (SHA-256 of the canonical record
without that field), not the file digest, the intent's target digest, or
either historical monitor digest. The verifier reconstructs the canonical
record from the two pinned versions. Keep both the bundle and baseline in
independent custody. Neither staging nor verification creates a release
monitor, advances the journal, or authorizes a write.

From the standalone bootstrap binary, the same retained baseline can be
verified without Fugue's API, Kubernetes, the journal, or GitHub:

```bash
fugue-release-bootstrap verify-release-registry-rehome-baseline "$BASELINE" "$INDEPENDENTLY_PINNED_BASELINE_DIGEST" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$REGISTRY_ENDPOINT_CONFIG"
```

Omit the optional registry profile for an offline comparison of the private
files. When a profile is supplied, success requires both exact images and
their recovery tags to be readable from that independent origin. The result
explicitly says whether this mirror readback ran; it remains a proposed
baseline, not a restore, upgrade, or serving receipt.

Before selecting a successor, compare its prepared Guardian files with the
relocated baseline offline:

```bash
fugue-production-control shadow-release-registry-rehome-successor "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$PRIVATE_EXECUTION_DIRECTORY"
```

The directory contains the private `release-plan.json`, `artifact-receipt.json`,
`execution-plan.json`, `forward.json`, and `lkg.json`. The rollback input must
be the exact relocated **current** manifest, not the older retained rollback
manifest. The successor must bind its Deployment and artifact to the same
independent repository and leave the companion inventory and declarations
unchanged (apart from release provenance stamps). The report is a static
comparison: it does not check the successor's registry blobs or live
prewrite state, install the baseline, or give Guardian permission to write
the Deployment or any companion objects.

For the registry-only move, start from a plain Deployment freeze. Keep the
legacy sources disabled and independently prove that their credentials were
revoked and requests drained. Do not enable this exception as part of normal
release. Run the admission service outside the API being upgraded, with a
separate **SELECT-only** journal identity and no Kubernetes credentials:

```bash
fugue-release-guardian registry-rehome-render-fence "$FENCE_CONFIG"
fugue-release-guardian registry-rehome-admission "$ADMISSION_CONFIG" "$INTENT_DIGEST" "$APPROVAL_DIGEST"
```

The config files have the same `cutover` (phase `frozen`), bound `provider`,
dedicated `writer`, `deploymentUID`, `deploymentGeneration`,
`deploymentResourceVersion`, `admissionEndpoint`, and `admissionCABundleFile`.
The admission config additionally uses `journalFile`, `observerPublicKey`
(base64 Ed25519 public key), `listenAddress` (IP and port),
`tlsCertificateFile`, and `tlsPrivateKeyFile`. Use absolute paths and keep
profiles, journal credentials and the TLS private key private. Restrict the
listener to the enrolled Kubernetes API servers. The renderer only emits
separate webhook and policy specifications; it does not apply them. Stage the
webhook and verify its fail-closed behavior before replacing the plain
workload policy with the exception. Verify the exact dry-run and denial
behavior at every serving API endpoint, and verify node pulls of both sealed
images without the legacy registry. A ready webhook is not that evidence.

Only after the independent observer signs the exact, short-lived admission
receipt, use the dedicated writer's static Kubernetes context:

```bash
fugue-release-guardian registry-rehome-dispatch "$DISPATCH_CONFIG" "$INTENT_DIGEST" "$APPROVAL_DIGEST" "$SIGNED_ADMISSION"
```

The dispatch config adds `journalFile`, `observerPublicKey`, `writerKubeconfig`,
`writerContext`, `archiveFile`, `archiveDigest` (the independently pinned
archive SHA-256), and an audit `actor`. It uses no GitHub or Fugue API
credentials. The command verifies exact installed policies and live source,
then reserves at most one journal claim and submits at most one image-only
patch. It installs no policy or permission. Restart or rerun never replays a
claimed write. `submitted: true` means Kubernetes acknowledged that patch,
not that the release is healthy, the LKG advanced, or the migration is done.
Restore the plain freeze before evaluating placement or opening a different
production writer.

If the one-shot provider write lost its response, freeze the Deployment first,
remove the temporary rehome webhook exception, and wait for any previously
admitted requests to be proven drained. From the enrolled static TLS context
and SELECT-only journal credentials, use:

```bash
fugue-production-control observe-release-registry-rehome-pending "$READ_ONLY_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG"
```

The enrollment JSON contains the exact frozen `cutover`, Kubernetes `provider`
binding and `observerPublicKey`. The command verifies the persisted claim and
its signed admission, confirms the freeze and absence of the temporary webhook,
brackets the retained monitor history and desired pointer, then compares the
Deployment, Ready Pods, image IDs and companion Services with either the exact
reviewed original or next independent-registry placement. `readbackDigest`
binds that observation to the provider and its plain freeze. The command
never retries the provider write or settles the claim. Placement alone is
not proof of health or request drainage.

For `independent_registry_observed`, use the pinned recovery bundle and
the independent registry endpoint configuration for a joint readback:

```bash
fugue-production-control observe-release-registry-rehome-cutover "$READ_ONLY_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG" "$REGISTRY_ENDPOINT_CONFIG"
```

The registry profile contains `registry` and optional `registryAuthFile`.
The command re-reads both exact OCI images and their recovery tags, and
rejects the result if the bound workload, Pods, Services or pending claim
change while it does so. The returned `proposedBaseline` is the same record
as the offline staging command. The readback does not establish serving
health, node pull independence or provider drain, and does not install the
proposed baseline as Guardian's stable release.

For a Guardian-managed Deployment whose sealed contract includes per-Pod
HTTP checks, collect serving evidence from a host that can reach the actual
Pod network and the publicly routed endpoint:

```bash
fugue-production-control observe-release-registry-rehome-serving "$READ_ONLY_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG" "$REGISTRY_ENDPOINT_CONFIG" "$ROUTE_CONFIG"
```

Enroll the route independently of the candidate. The JSON contains the
backend `service` and `servicePort` name, literal public `address` on
port 443, TLS `host`, HTTP `path` and `expected` response marker. The
observer reads that Service and its EndpointSlices, checks that the
selected port reaches the exact verified Pods, runs the sealed HTTP probe
on each Pod, checks the sealed dependency and makes an HTTPS GET with no
redirect. It rechecks placement and the pending fence before returning.
It rejects unsupported sealed probes. Public reachability and Service
membership are separate checks: retain independent route-to-backend
configuration and propagation evidence as well. This report does not
settle the claim, prove provider drain or prove GitHub is disconnected.
Use `stateDigest` to compare repeated observations of the same provider
versions and probe results. It omits the observer's timestamps only.
`evidenceDigest` covers those timestamps and the state digest: keep the
original report for audit, and do not reuse a matching state as proof of
freshness or of write closure.

To compare a private retained report with a fresh live observation, pin its
`evidenceDigest` separately and run:

```bash
fugue-production-control compare-release-registry-rehome-serving "$READ_ONLY_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG" "$REGISTRY_ENDPOINT_CONFIG" "$ROUTE_CONFIG" "$RETAINED_REPORT" "$INDEPENDENT_EVENT_PIN"
```

The command checks both digests of the retained event and emits the fresh
event only for a later, matching observation. It neither accepts a second
file as live evidence nor writes a settlement.

While the rehome fence is pending and the plain freeze is back in place,
compare a freshly prepared successor against the relocated deployment:

```bash
fugue-production-control preflight-release-registry-rehome-successor "$READ_ONLY_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG" "$REGISTRY_ENDPOINT_CONFIG" "$PRIVATE_EXECUTION_DIRECTORY"
```

The successor must name the complete relocated **current** manifest as its
rollback, match the observed Deployment and Service UID/resourceVersion
preconditions, and have a fresh Guardian execution plan. The observer reads
all required blobs for the candidate and both retained images from the
independent registry, then rechecks the exact pending fence and placement.
The check uses GET-only provider access: it does not run provider-side dry-run
admission, write an outcome, authorize a rollout, or replace the serving and
writer-drain evidence. A successful shadow does not mean the legacy Monitor
pointer can be used as the relocated rollback anchor.

For a native API release with an unchanged static Service, the plan binds its
live UID and resourceVersion. Guardian checks those before publication and
launch, before each Deployment write, and during independent serving
observation. The Deployment writer never creates, patches, or deletes the
Service. A routing change needs its own enrolled write boundary.

The bootstrap's read-only recovery path for a **settled** registry rehome is:

```bash
fugue-release-bootstrap read-verified-registry-rehome-baseline "$READ_ONLY_JOURNAL_CONFIG" "$READER_ENROLLMENT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256"
```

The enrollment names `resourceId` and `observerPublicKey`. Use a journal
identity with SELECT only, including on `registry_rehome_applied`. This
read checks the signed applied receipt and its exact current journal head,
reconstructs both manifests from the independently pinned bundle, and emits
only identities. It works without Fugue API, Kubernetes, or GitHub, but does
not prove live health or replace a separate registry readback. A proposal,
pending move, no-write settlement, or superseded baseline is rejected.
When a later release restores the same image and manifest, the output
reports the advanced `lastVerifiedVersion` alongside the original receipt.
Prepare and approve any new release against that advanced generation. The
v4 journal fingerprint includes these receipts; verify a v1–v3 backup before
running a schema migration on the restored database.

After an applied settlement, derive the successor plan using the enrolled
journal, the pinned recovery bundle and the audited candidate source revision.
The planning command needs no Kubernetes or registry credentials. Review the
plan before reading the candidate from the independent registry and preparing
the execution bundle.

```bash
fugue-declarative-release plan-rehome-successor "$SUCCESSOR_READER_CONFIG" "$SOURCE_REVISION" > "$REVIEWED_PLAN"
fugue-declarative-release receipt-independent "$REVIEWED_PLAN" "$COMPONENT" "$INDEPENDENT_REGISTRY" "$TOP_DIGEST" "$PLATFORM_MANIFEST_DIGEST" "$CONFIG_DIGEST" "$READ_ONLY_REGISTRY_AUTH_FILE" > "$CANDIDATE_RECEIPT"
fugue-declarative-release prepare-rehome-successor "$SUCCESSOR_READER_CONFIG" "$REVIEWED_PLAN" "$CANDIDATE_RECEIPT" "$FORWARD_MANIFEST" "$NEW_PRIVATE_EXECUTION_DIRECTORY"
```

The private reader configuration contains `journalConfig`, `resourceId`,
`observerPublicKey`, `recoveryBundle`, `recoveryBundlePin`, `kubeconfig`,
`kubeContext`, `provider` (the enrolled `endpoint`, `ca_digest` and
`namespace_uid`), `registry`, and optional `registryAuthFile`. Use
separately provisioned read-only credentials. Once a successor has settled as
applied, set `witnessDirectory` to the independently retained terminal
witnesses. The command verifies both exact runtime images, the recovered
predecessor and its live health, and brackets
the prewrite snapshot with resource and journal reads. It issues only GETs
to Kubernetes and never reserves an intent, performs server-side dry-run,
or authorizes a rollout. The emitted rollback anchor identifies the applied
receipt and recovery bundle; it is not a MonitorRecord or a new artifact receipt.

Append a `REQUEST_ID` to emit an unsigned submission on standard output.
Keep it in a private file. The submission binds the durable baseline version,
the applied evidence digest, the recovery bundle pin and the prepared files
to the same intent. Use `fugue-production-control inspect` to review the exact
intent and `record-intent` to retain the submission in the journal. Record the
owner's separate approval for this exact intent.

Read the recorded intent's rollback identity from the standalone bootstrap:

```bash
fugue-release-bootstrap read-registry-rehome-successor-rollback "$READ_ONLY_JOURNAL_CONFIG" "$READER_ENROLLMENT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$SUCCESSOR_INTENT_DIGEST" "$REGISTRY_ENDPOINT_CONFIG" "$INDEPENDENT_WITNESS_DIRECTORY"
```

This runs with SELECT-only access and uses the pinned bundle and independent
registry without contacting the Fugue API, Kubernetes, or GitHub. The last
argument can be omitted when the recorded rollback is the original rehome
version. It checks the exact open claim if the successor is pending. A completed successor can
still read its sealed rollback after the verified journal version advances.
The output reports `lastVerifiedVersion` separately from the rollback anchor
and image. Applying that image requires the Guardian's fenced execution path.

The standalone Guardian executor can rehearse a successor in a journal-owned
Deployment scope. Its profile adds `cutover` with phase `journal`. Dispatch also
requires a separate `readKubeconfig` and `readKubeContext`. The `kubeconfig` and
`kubeContext` identify the enrolled Guardian writer. The journal principal
needs SELECT of history and INSERT on claims and launches. Use the read-only
journal profile for boundary review. Include `witnessDirectory` in the
reviewer, writer and frozen enrollment profiles after the first successor
settles.

```bash
fugue-declarative-release rehome-successor-boundary "$REVIEWER_CONFIG" "$SUCCESSOR_INTENT_DIGEST" "$APPROVAL_DIGEST"
fugue-production-control sign-deployment-cutover "$CUTOVER_DRAFT" "$REVIEWED_DRAFT_SHA256" "$OBSERVER_PKCS8_PEM" 5m
fugue-declarative-release dispatch-rehome-successor "$WRITER_CONFIG" "$SUCCESSOR_INTENT_DIGEST" "$APPROVAL_DIGEST" "$ACTOR" "$SIGNED_CUTOVER"
```

The cutover draft binds the emitted digests to separately retained evidence
of active endpoint admission, old credential revocation, drained requests,
the enrolled Guardian identity, node pulls and independent artifact
retention. Apply the journal phase only after revocation and drainage.
The dispatcher confirms the exact phase and both images, then reserves one
launch. Only the enrolled Deployment can be changed. Services, Monitor
ConfigMaps and the legacy Lease stay read-only. A verified or compensated
response leaves the claim pending. Return the Deployment to the frozen phase
and independently verify that all provider endpoints enforce it and that
admitted requests have drained. Then collect serving evidence with the
independently enrolled read-only client and journal profile. The reader
needs SELECT on the release launch reservations.

```bash
fugue-production-control observe-release-registry-rehome-successor "$READ_ONLY_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$SUCCESSOR_INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG" "$REGISTRY_ENDPOINT_CONFIG" "$ROUTE_CONFIG"
```

Retain the returned report and the separate write-closure record. Use the
report's `claim`, `serving`, `outcome` and `evidenceDigest` for the terminal
witness. Use the retained write-closure digest as `authorityDigest` and the
report's `finishedAt` as the observation time in Unix seconds. Submit the
signed terminal witness through the independent bootstrap's `settle` command
with a `journal` cutover profile after the observer has verified both records.

Recover the latest settled successor and its immediate rollback independently
of the Fugue API and Kubernetes release Monitor. Use a read-only journal
identity and retain the signed terminal witnesses for both versions in the
independent evidence directory. The original rehome version uses its
dedicated applied receipt.

```bash
fugue-release-bootstrap read-verified-registry-rehome-successor "$READ_ONLY_JOURNAL_CONFIG" "$READER_ENROLLMENT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$SUCCESSOR_INTENT_DIGEST" "$REGISTRY_ENDPOINT_CONFIG" "$INDEPENDENT_WITNESS_DIRECTORY"
```

The read verifies the witness at its recorded settlement time and checks
both artifacts in the independent Registry. The journal and retained
witness remain the source for recovery after the witness's submission
window expires.

To roll back a settled release, draft a new intent using the same read-only
reader configuration. The draft resolves the immediate verified predecessor
from the journal and verifies both artifacts in the independent registry.

```bash
fugue-declarative-release draft-rehome-rollback "$READER_CONFIG" "$REQUEST_ID"
```

Save the submission to a private file. In `fugue-production-control inspect`,
`restoreVerified` identifies the historical target and its retained witness.
`rollback` identifies the current version to return to if the rollback itself
fails. Review and sign the new intent, then use the same boundary review,
Guardian dispatch, freeze, observation and settlement procedure as a
successor release. Guardian reuses the original manifest and immutable image.
Successful settlement records a new journal version and preserves the
replaced release for subsequent recovery.

Production enrollment still requires an independent serving and write-closure
drill for this path, plus a retained successor baseline and rollback that
survive the next release. Keep the applied-settlement grant off production
until those prerequisites pass.

For settlement rehearsal, retain a serving observation started after the
temporary admission expires. Prepare a private unsigned applied closure with
the exact claim, admission, bundle, baseline, placement readback, serving
event and serving state digests. Include separate retained proof of endpoint
freeze, writer revocation, drained requests and independent backup readback.
Use the dedicated append role for `registry_rehome_applied` and
`execution_results` with SELECT on the claim and verification tables.

```bash
fugue-production-control sign-registry-rehome-applied "$DRAFT" "$REVIEWED_DRAFT_SHA256" "$OBSERVER_PKCS8_PEM" 2m
fugue-production-control settle-registry-rehome-applied "$APPLIED_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$BUNDLE" "$INDEPENDENTLY_PINNED_BUNDLE_SHA256" "$INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG" "$REGISTRY_ENDPOINT_CONFIG" "$ROUTE_CONFIG" "$RETAINED_REPORT" "$ACTOR" "$SIGNED_CLOSURE"
```

The settlement command rechecks the frozen Kubernetes boundary, both
independent images, and the route before appending the receipt and result
in one transaction. Replaying the exact signed result returns its original
digest. The command keeps the provider boundary frozen.

Only for `original_registry_observed`, a separately trusted observer may
confirm the attempt **did not write** after the original admission expires.
Retain independent evidence of the plain freeze on every serving API
endpoint, revocation of the temporary writer, drainage of its in-flight
requests, and serving health of the original version (local, dependency and
route health). Prepare a private unsigned JSON draft with the observed
`clusterId`, `resourceId`, `intentDigest`, `approvalDigest`, `fence`,
`admissionDigest`, `archiveDigest`, `readbackDigest` and `observedAtUnix`.
Include the distinct retained digests `endpointFreezeDigest`,
`writerRevocationDigest`, `requestDrainDigest` and `servingHealthDigest`.
Do not reuse the original pre-write evidence. Sign the reviewed bytes offline:

```bash
fugue-production-control sign-registry-rehome-no-write "$DRAFT" "$REVIEWED_DRAFT_SHA256" "$OBSERVER_PKCS8_PEM" 2m
fugue-production-control settle-registry-rehome-no-write "$SETTLEMENT_JOURNAL_CONFIG" "$READ_ONLY_KUBECONFIG" "$CONTEXT" "$ARCHIVE" "$INDEPENDENTLY_PINNED_SHA256" "$INTENT_DIGEST" "$FROZEN_ENROLLMENT_CONFIG" "$ACTOR" "$SIGNED_CLOSURE"
```

Store the canonical signed output in a private file. Use a separate journal
login with the necessary reads and INSERT only on `registry_rehome_no_write`
and `execution_results`. Dispatch and ordinary release roles must not have
INSERT on `registry_rehome_no_write`. The settlement repeats provider readback
using the read-only Kubernetes profile and appends `not_applied` and its
evidence atomically. The LKG and fence stay at the original version and
existing fence respectively. Reusing the same receipt only reads its result.
An observed registry move, a different readback, or missing proof leaves the
claim unresolved. A successfully moved workload needs a separate verified
independent-registry release and rollback baseline; it cannot be settled as
`not_applied` or promoted using the migration proposal digest.

## Native production journal recovery

Use this additional gate once a resource's native journal can authorize writes.
The ordinary backup manifest verifies the dump object's bytes. It does not
identify the correct control journal, or prevent a valid but older archive from
being accepted. Retain independent evidence for the exact recovery point.

1. Use a dedicated backup principal with `USAGE` and unfiltered `SELECT` on
   every journal table and the app/provider tables required by the dump. Keep
   the principal, local control binary and artifact store independent of
   GitHub, the serving API and their deploy credentials. The app's configured
   backup DSN is not assumed to have this access. Verify the existing backup
   schedule still produces complete backups after installing the journal.
2. Use an independently provisioned, owner-only libpq service file with a
   reader credential and a CA for the same PostgreSQL hostname as the
   source journal configuration. Choose an encrypted staging filesystem and
   pass an absolute directory that does not already exist.

   ```bash
   fugue-production-control journal-recovery-create "$SOURCE_JOURNAL_CONFIG" "$PG_SERVICE_FILE" "$PG_SERVICE" "$NEW_PRIVATE_DIRECTORY"
   ```

   The command holds a read-only PostgreSQL snapshot until the journal
   fingerprint and custom-format database export finish. It creates
   `control-plane.dump` and then `recovery.json` in the new private directory.
   The resulting recovery record stages the pin, but does not itself establish
   independent custody. Copy the verified archive to the independently
   accessible archive store and pin its SHA-256, checkpoint digest, source
   cluster and archive identity in an append-only inventory. Preserve installed
   policy/grant manifests, independent execution witnesses and required release
   artifacts separately. Review the latest eligible entry against known later
   claims and provider writes before choosing a restore point.
   The full database archive retains the functions referenced by journal
   triggers in `fugue_app_db_import_fence` and `fugue_storage_audit`.
   Treat a `pg_dump --schema=fugue_control` export as an offline journal data
   inspection artifact. It lacks the functions needed to re-enable those
   provider gates.
3. Restore the pinned dump to a fresh, private database with local tooling.
   No API, controller, bootstrap publisher or Guardian worker may connect until
   the restored state and provider fences are reconciled. Verify the archive
   checksum before restoring with `--exit-on-error --single-transaction
   --no-owner --no-privileges`. Provision a separate read-only principal,
   point its independently installed journal configuration at the restored
   database, and verify the journal without loading runtime credentials:

   ```bash
   fugue-production-control journal-recovery-verify "$RESTORE_JOURNAL_CONFIG" "$PINNED_CHECKPOINT_DIGEST"
   ```

   The check covers all current journal tables, including pending claims,
   consumed launch permits, recorded results and audit rows. A mismatch leaves
   the target isolated. The check does not validate provider state, SQL roles,
   object ownership, functions or trigger definitions.
4. Keep dispatch disabled while reviewing every pending claim and any
   operation that may have happened after this recovery point. Neither a
   missing claim nor a restored approval proves an external write did not
   happen. Independently verify exact provider readback and closure of old
   writers before granting any replacement writer. Reinstall and check
   version-matched roles, grants and database/provider admission from the
   independently retained configuration. Role names alone do not rebind
   stored provider role OIDs on a new database. Stop if an adapter cannot
   prove its restored authority or the last verified state. Never repair the
   checkpoint by editing history or re-enabling a retired writer.

The isolated checkpoint drill uses the real PostgreSQL dump and restore tools.
Passing it verifies snapshot alignment and persistence of a pending release
fence. It is not evidence that production backups, provider role recovery,
or a GitHub-disconnected production upgrade have been exercised.

## Restore drill

Run drills against an isolated target database or staging control-plane store.

1. Trigger a fresh control-plane backup.

   ```bash
   fugue admin backup run --wait --version drill-$(date -u +%Y%m%dT%H%M%SZ)
   ```

2. Create a restore plan.

   ```bash
   fugue backup restore plan --artifact <artifact-id> --mode plan-only
   ```

3. Restore into an isolated database with `pg_restore`.

4. Start a staging Fugue API against that database with production writes
   disabled.

5. Validate store invariants, tenant/project/app counts, runtime inventory, and
   route/DNS posture.

6. Record drill outcome in the restore plan or run notes.

## Safety boundaries

Pending control-plane and application Longhorn backups are revisited by the
normal scheduler, scanning oldest eligible runs first. A run waiting for the
shared snapshot/release coordination Lease is resumed under the same run ID; it is
not failed, replaced, or force-unlocked just because it is old. Each attempt
must still acquire the coordination Lease and atomically claim the database
record before starting backup effects. Retry-triggered runs retain their
separate due-time scanner; future `next_retry_at` values are never bypassed.
Recovered Longhorn workers likewise resume their original run and existing
provider objects. Disabled automatic policies and database lifecycle interlocks
are rechecked by the normal execution path, not bypassed by the scanner.

To investigate a prolonged Pending run, inspect
`fugue backup run show RUN_ID --json` and API logs containing that run ID.
Empty `started_at` and `lease_owner` mean it has not been claimed, not that the
provider is uploading.
Do not cancel an unknown backup, delete its provider objects, or clear a
coordination Lease to make a database migration pass.

- App database and persistent-storage destructive restores require an explicit
  restore plan and protective backup before replacement.
- Clone restore is preferred for app database verification because it avoids
  changing the live service.
- Never treat replication, failover, or VolSync alone as historical backup.
- Do not delete old artifacts during a restore drill unless retention has
  already expired them and they are not protected.
