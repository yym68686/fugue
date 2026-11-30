# DNS reader compatibility and failure diagnosis

DNS artifacts carry executable policy versions as well as record data. A reader
that does not understand a signed strategy must reject it; discarding unknown
fields or accepting unknown business-policy versions can change routing authority.
Keep the existing positive checkpoint independent of rejected candidates and
preserve its original maximum age and route-proof deadlines.

`DecodeCellRoutePublications` previously decoded the entire `PolicySnapshot`
inside a struct containing Cell references. Any nested policy decoder failure
became `DNS Cell references cannot be decoded`, even for ordinary DNS artifacts
without `cell_route_publications`. The decoder now reports policy and reference
failures separately and wraps the underlying error. It continues validating the
full policy and all existing reference ownership, order and cardinality checks.
This change improves diagnosis; it does not make old binaries understand newer
policy versions or change DNS answers.

Use the running image's OCI revision and the exact immutable artifact when
reproducing compatibility failures. A current source checkout can accept a
policy that an older standby rejects. In particular, an exploration-v1 reader
cannot execute a unified-v2 business policy simply because both artifacts share
the outer platform configuration schema version.

Treat a rollback binary as usable only after it can authenticate and execute the
currently serving artifact. Existing publication admission checks require fresh
authenticated executor capabilities, including `business_edge_unified_v2` when
needed. Do not remove those checks to accommodate obsolete standby processes.
Code release and configuration recovery remain independent.

Before replacing or retiring an unused DNS slot:

1. Inspect actual public UDP/TCP Service endpoints, their Pod UIDs, expected
   consumer membership, current selected artifact and positive checkpoint.
2. Prepare a compatible replacement through the normal declarative component
   release path, verify its exact capabilities and direct DNS behavior, and keep
   the current public backend serving while validation runs.
3. Use a separate configuration declaration for any transport handoff or slot
   retirement. Require exact workload identity and resource-version checks; a
   public backend or required recovery target cannot be silently removed.
4. Preserve compatible rollback artifacts and the last positive checkpoint.
   Repeated errors from an obsolete non-serving process must not be hidden by
   classifying it as a healthy standby.

`fugue_dns_health` is the complete serving-record readiness view. `/readyz`
answers whether the authoritative listener has usable checkpoint authority.
Neither alone establishes what a particular DNS query returned. `SERVFAIL`
must be correlated with the original decision receipt, loaded artifact,
record-specific proof quorum, selector and evidence expiry. A healthy listener
can correctly refuse one unsafe record while answering unrelated records.

The recent-query journal is bounded to the last 64 entries. Failed queries also
use an independent queue and a 1,024-file bounded disk history, documented in
`dns-decision-receipts.md`. Query counters establish
that failures happened but cannot reconstruct their hostnames or reasons after
receipt eviction. For an incident requiring long-term attribution, export
failure receipts to independent observation storage with explicit retention and
resource budgets. Observation failures must never prevent serving, publish an
artifact, extend proof validity or replace a positive checkpoint.

Readiness failure summaries contain fixed reason codes and counts, never record
names or raw proofs. `missing_fact` counts required probes absent from the fact
set. `target_publication_incoherent` counts single-publication targets whose
individually valid dependencies cannot form one publication. The aggregate
`record_quorum_unavailable` counts records rejected by the existing readiness
quorum (including empty targets or insufficient distinct edges/cells/domains).
These counts overlap; they are not additive failure-event totals.
`checkpoint_expired` separately identifies the original checkpoint age limit.
The candidate summary is captured before retained-state handling replaces the
temporary candidate, and does not alter readiness, authorization or DNS answers.
All supplied probes can be valid while a record quorum is unavailable; an empty
probe-level summary must not be interpreted as evidence that the failure has no
cause.

Regression coverage verifies stage-specific decode errors, preserved wrapped
causes, reference authority boundaries, and rejection of a signed incompatible
candidate while the previous positive release continues serving unchanged.

## Declarative executor retirement

`scripts/retire_dns_slots.py` consumes a separate retirement declaration from the
production configuration lane. It verifies an active public backend and a distinct
standby against the current signed release, exact Pod identities, checkpoint
signatures and complete record readiness. It rejects any obsolete workload still
selected by a Service unless that exact internal validation/health Service is
explicitly declared quiescent by UID and spec digest. Public port 53, external IPs
and NodePorts cannot use this exception. Host listeners and active TCP DNS
connections also block retirement, including alternate DNS validation ports.
Each mutation tests the workload UID, resource version and complete prior spec.
DaemonSets receive an impossible scheduling constraint; Deployments scale to zero.
Neither operation deletes checkpoint volumes or changes an image, signed artifact,
record policy or public selector. Replays require the exact recorded stopped spec.
The lane shares the DNS transport concurrency fence and retains prewrite and result
evidence independently of code compilation. Reactivation requires a fresh explicit
release and compatible executor; retired slots leave the active component registry.
The retired executors' Git release lanes and separate catalog have been removed.
Their retirement declarations and existing LKG/PVC data and internal Service
objects remain available. Tests exercise the live candidate template boundary
and private transport behavior without shipping deployable retired templates.

Diagnostic DNS listeners can recover through the same signature-verified transport
handoff as port 53. The listener port is explicitly declared; the backend still
must own both UDP and TCP DNS on target port 53. Version 3 transport declarations
can bind multiple independent listener recoveries, each with its own exact old/new
Pod identities and immutable candidate image. Duplicate listener recovery entries
are rejected. An unhealthy predecessor is never silently treated as a valid
rollback target.

### Recovering a degraded serving executor

A staged v4 handoff may declare a `recovery_fallback` with the selector,
immutable source revision and exact Pod UID of a third, already staged executor
on the same node. It must be distinct from both the incumbent and the candidate.
The candidate and fallback each independently pass full signed verification
against the same release, plan, and fence. The fallback also answers the
configured authoritative UDP and TCP queries at its private Pod address.

Only the incumbent's authenticated `wire_materialization` rejection can use
this recovery path. The current public socket must still pass the configured
signed UDP/TCP checks before its selector changes. A changed trust binding,
missing membership, invalid proof, or failed public observation stops the change.
If the public candidate fails verification, compensation rechecks the fallback
and selects it by Service CAS in the reserved generation, then reads and probes
the actual public socket. A verified diagnostic canary stays in place for
investigation. This mode neither changes delegation nor makes the degraded
executor an eligible rollback target.

## Staged public handoff for ordinary DNS code releases

Resolve the serving Pod from the live Service and EndpointSlice. Publish the
replacement code to idle slots using their own declarative component intents;
keep the selected workloads and their signed policy untouched during builds.
Once the idle component releases are Ready, declare the desired selectors on
the existing diagnostic and public sockets using transport version 4. Its
ordered `handoffs` entries name each site's address and the exact
`previous_revision` and `candidate_revision`. Both declared sockets at a
site must select the same candidate using the same target port.

CI checks live node, Pod, EndpointSlice, release assignment and readiness before
allowing a selector CAS. The original target port is checked against the original
Pod and EndpointSlice independently of the candidate target port. The two
runtime snapshots are read concurrently, then checked against the same clock;
neither snapshot may extend a proof's original deadline. After
switching the diagnostic socket, CI verifies signed bundle membership and real
authoritative UDP/TCP answers there before touching port 53. It repeats both
checks on port 53 before starting the next site. The separate public observation
job still verifies both authorities from outside the cluster.

A failure stops the sequence and preserves evidence of which sockets changed.
On repeat, exact already-applied sockets are not rewritten, but must pass the
same checks again. Keep the previous slots alive until rollout acceptance.
Rollback is a new reviewed declaration pinning the current revision and the
verified predecessor; a failed wire check never issues a blind reverse patch.
Version 4 does not migrate signed authority or replace emergency recovery.
