# Edge capacity recovery

## Single-round recovery (V3)

`edge-capacity-recovery-single-v3` explicitly sets both success and failure
thresholds to one, `minimum_stable_seconds` to zero, and omits
`retain_admission_seconds`. One complete, authenticated paired capacity round
restores candidate eligibility. A collector gap, an unavailable reference or an
unavailable code observation does not expire a completed recovery or renew its
original timestamp. `review_overdue` is advisory. A confirmed subject failure,
failed route or identity conflict retracts admission immediately; changed
declarations cannot borrow a different declaration's success. Current health,
route/TLS, code authority, DNS readiness and signed publication remain independent
gates. V1/V2 policies retain their original replay and multi-round behavior.

An offline member can answer a small HEAD request while its provider limits
bandwidth enough to make application traffic unusable. A heartbeat, Ready pod,
billing date, or successful HEAD response does not establish recovered capacity.

The signed DNS projection policy can opt an individual offline declaration into
`recovery.capacity` using `edge-capacity-recovery-v1`. Existing declarations without
this field retain their previous semantics; a declaration without `recovery`
remains held indefinitely. Code deployment never edits these declarations.

## Scheduling and failure isolation

Recovery runs in a separate background worker and a separate PostgreSQL advisory
lock from configuration publication. Claiming a checkpoint before network I/O
prevents concurrent API replicas or restarts from multiplying probes. Each cycle
has a 45-second budget, at most two attempts, and stops after one capacity attempt.
A capacity attempt has a 30-second overall budget; its paired body transfers have
the policy's shorter deadline (at most 15 seconds). Code observations have separate
three-second deadlines. Completion writes have a two-second budget even when a
probe times out. Shutdown cancels network work.

The configuration producer only reads recovery checkpoints. Unavailable or corrupt
recovery evidence retains the affected hold; it cannot release the member or block
publication to other authorized members. Preview and inventory calls do not probe.

## Evidence needed for capacity recovery

- The exact hostname/path must be authorized by the signed static platform intent.
  These platform routes use the `streaming` traffic class.
- Read the selected public Service, its ready Front and EndpointSlices, and the
  exact Worker that the Front forwards HTTPS to, either by Pod IP or by a
  declared hostPort on an address of the exact Kubernetes node. Check node/pod/service UIDs,
  running Edge and Caddy image digests, source commit, active slot and current group authority.
  Any unfinished group transition, ambiguity, missing observation or old code
  prevents admission. Legacy Front names and arbitrary same-node Workers are not
  used as public-serving identities.
- Obtain fresh route/TLS proofs from the held member and one available reference
  named in policy. Another held member cannot act as the reference. The reference
  must have a different public address.
- Issue existing signed measurement permits for the same random, uncompressed
  1 MiB payload. Both public HTTPS transfers must pass signatures, exact length,
  content digest, route/bundle binding and public-socket attestation checks.
  Ordinary route authorization and applied traffic proof checks remain enforced.
- Apply both the maximum duration and minimum transfer rate to **the complete
  request**, including connection, TLS and headers. Fast body delivery after slow
  headers cannot pass. An unavailable or slow reference also prevents admission;
  the system does not infer provider quota from a single failed path.
  Observer wall-clock timestamps use the protocol's existing two-second skew
  allowance; request duration still uses the complete start-to-finish interval.
- Observe the held member's physical code again and require it to be unchanged.
  Bind its socket attestation to the observed public Front, Service and slot.
- Persist the signed round before recording success. V1/V2 require distinct scheduled
  successes spanning the configured stability period, on the same physical code.
  V3 requires one complete round, including when recovering a replaced Worker.
  For V1/V2 an incomplete stale sequence resets progress; a V3 collector gap does not.
  A failed capacity
  round immediately retracts capacity admission, irrespective of legacy HEAD
  failure hysteresis.

These observations grant only candidate eligibility. Configuration compilation,
consumer expectations, rollout proof verification and positive LKG still apply.
They never remove a code-release hold or repair an obsolete Worker image.

## Observability and bounds

Node admission observations expose the last result, completed-transfer rate,
complete elapsed time and report digest. Results distinguish route, reference,
capacity, physical code and evidence persistence failures. They do not claim to
know whether the provider has reset a quota.

`capacity_below_policy` requires a complete, authenticated subject transfer and
a passing reference transfer. An HTTP rejection, incomplete body, missing
attestation or transport failure is `capacity_unavailable`. A failed or slow
reference is `reference_unavailable`, even when the subject was also slow. All
three results block incomplete recovery. For V2/V3, an unavailable reference alone
does not retract an already completed recovery; an explicit subject failure does.
The bounded audit ring
also keeps failed rounds so their attempt IDs, status and failure stage can be
investigated without inventing a throughput diagnosis.

Capacity observations must originate on a verified public path. A request to an
Edge's public IP from inside the Kubernetes cluster can be redirected through a
Service and source-NATed to a private address. Front rejects that private peer;
the resulting HTTP 503 is not a capacity measurement. Preserve this public-peer
check. Qualifying an external observer and its signed, identical-payload control
round is required before using that path for automatic capacity recovery.

With `FUGUE_EDGE_CAPACITY_OBSERVER=external`, the background worker leaves capacity
interval claims to the external observer while continuing ordinary route recovery.
The production CI workflow runs the observer on an external runner every five
minutes. GitHub scheduling delays never relax freshness or stability requirements.
In legacy external mode, `POST /v1/admin/edge-recovery/client-probes` requires a
platform administrator with explicit `edge.quality.observe` scope. It resolves the current signed policy,
claims one due interval atomically, checks physical code and fresh paired route
proofs, then returns two short-lived signed permits, or 204 when nothing is due.
The observer sends the bounded report to the corresponding `/report` endpoint.
The API resolves policy and code again, verifies both complete transfers and
executor attestations, persists the signed round and records the existing capacity
gate. Pending plans are bound to the observer identity and declaration digest.
Report retries complete the same persisted result without adding successes;
changed reports, superseded claims and removed declarations cannot grant admission.
The runner receives permits and API authorization, never a measurement signing key.

The candidate native observer is `fugue-production-control
observe-capacity-recovery HTTPS_ORIGIN PRIVATE_TOKEN_FILE once|INTERVAL`.
It uses the same interval claim and report endpoints, with Go's signed
measurement client. Run it from a verified public path outside the serving
cluster with an independently provisioned observation identity. The absolute
token file must be private and is read again before each cycle. An interval
such as `5m` keeps the local observer running without GitHub. Each cycle logs
only the disposition and, for an accepted report, the round ID and report
digest. The full round stays in the existing production evidence store.

`once` also claims an interval and can update recovery evidence. Use an
isolated API and data store for migration replay. Production activation
requires external-path validation, freezing the scheduled lane, and revoking its
observation authority before starting the native observer. Use
`FUGUE_EDGE_CAPACITY_OBSERVER=frozen` on every API replica to stop claim and report
requests. Keep legacy scheduling stopped, revoke its provider credentials, and
ensure in-flight requests have drained across all reachable API replicas.
Ordinary route recovery continues, and the capacity worker leaves the verified
checkpoint in place during the gap.

Then configure `FUGUE_EDGE_CAPACITY_OBSERVER=external-native` and set
`FUGUE_EDGE_CAPACITY_NATIVE_OBSERVER_KEY_ID` to the ID of the tenantless API key
that holds only `edge.capacity.recovery.observe`. Set
`FUGUE_EDGE_CAPACITY_NATIVE_OBSERVER_KEY_SHA256` to the lowercase SHA-256 of its
raw bearer value, without a trailing newline. Keep the bearer and its enrollment
configuration outside GitHub. Changing the bearer requires updating the pin even
when the database key ID stays the same.
The two external capacity endpoints accept only that API key in native mode.
Confirm the old identity is denied on every serving API replica before enabling
native scheduling. A transition or rollback of the serving API must preserve
the frozen or native authority across all reachable replicas.

Each declaration retains its latest eight full rounds separately from the compact
recovery checkpoint, bounded to 1 MiB. Full reports are not copied into DNS bundles.
The signed parent pins compact successful evidence for historical membership;
later observation failures cannot rewrite already accepted historical evidence.
Kubernetes metadata reads have an 8 MiB response limit. The authenticated recovery
control endpoints reuse the existing public measurement protocol and do not bypass
route authorization or executor proof checks.

## Validation and remaining rollout work

Regression tests cover slow headers, incomplete responses, forged and revoked
signatures, missing references, replaced code, ambiguous physical targets,
replica replay, cancellation, corrupt observations and publication while a recovery
probe is hung. Disposable PostgreSQL tests verify independent elections and atomic
checkpoint persistence across separate store instances.

Enabling capacity policy is a separate configuration rollout. Automatic detection
of a newly degraded member, isolated code catch-up and automatic removal of a code
release hold require their own authorized recovery workflow; the capacity gate
alone does not implement those transitions.

## Bounded configuration previews

The offline configuration publisher explicitly requests `view=runtime_summary`.
This performs the same strict live capture as `view=runtime`, then removes only
`runtime_snapshot.dns_selections[].physical_evidence` from the HTTP response.
Intent, policy, candidate identities, physical selections, recovery observations,
readiness facts and their original timestamps remain present. The response reports
the canonical digest of the full capture, omitted record count and raw JSON byte
count, and explicitly lists the omitted field. The publisher rejects unexpected
omissions or a response from a server that does not support this contract. It
retains the summaries with configuration preview evidence before validation.

The full runtime preview and automatic compiler still use complete replay evidence.
The summary neither renews observations nor authorizes a release. This keeps large
quality histories out of configuration comparison payloads without raising the
publisher's 128 MiB response limit. Full capture memory is unchanged; this is an
export optimization and diagnostic improvement, not a claim of lower DNS RSS.

## Code recovery observations

`code_not_current` requires a successfully observed public Front and its exact
running Worker/Caddy process to prove an older code generation. Transport failures
and missing metadata report `code_observation_unavailable` with the failed stage;
identity disagreement reports `code_identity_conflict`. An unfinished group journal
reports `code_transition_in_progress`. Unknown observations cannot generate a code
catch-up plan. A fresh failure clears any old plan from the inventory response.

For proven old code, `recovery_code_plan` derives at most two stages from the
committed current/previous authority. If a node and the current group use opposite
slots, it can prepare the current slot. If both use the same slot, the retained
previous slot must have a fence strictly between the node and current fences:
prepare/prove/switch to that previous slot, then prepare/prove/switch to the current
slot. Replanning after the first stage yields just the second stage. Missing
history, conflicting same fences and ahead-of-authority states cannot fabricate an
intermediate image or fence. The plan is advisory (`execution_authorized=false`);
it never restarts a Pod, activates a Front or changes membership by itself.

The eventual executor must confirm capacity before downloading code, keep the
current serving process until a prepared inactive Worker proves current signed
configuration, revalidate group/physical identities under bounded leases, drain
old connections before replacing their Worker, and retain DNS/code isolation until
all final capacity and publication gates pass. These execution steps are not
implemented by the advisory planner.

The separate declarative member-recovery lane can also repair a stale Front
record when Pod recreation has already put the exact committed Worker in the
active slot. It verifies both pinned running container images, group and slot,
fresh signed publication health and paired route proofs against a current
member, then rechecks the exact authority and predecessor under both leases.
This case updates the record atomically without switching slots or restarting a
process. An inactive target still requires publication preparation. The source
record may be a committed promotion or rollback: rejecting rollback would prevent
catch-up to the group's actual current authority. DNS and code-release holds
remain independent and are not removed by this record repair.

An explicitly declared `refreshInactiveWorker` can replace a retained old
OnDelete Pod in the inactive slot. It binds the physical Node UID, DaemonSet UID,
old Pod UID/resourceVersion and exact committed reference executable. The shared
template must already contain that code. Recovery never changes the shared
template or either isolation hold, and never replaces the active slot. A normal
UID-conditioned Pod deletion lets the existing DaemonSet maintain its declared
instance. The replacement must prove the current signed publication before the
Front changes. Failed staging leaves the former active Worker in place; retries
recognize a committed replacement rather than deleting it again.

Recovery reads the two named prepared/activated transition journals with GET. It
does not require listing ConfigMaps. Only an authenticated 404 means no journal;
403, transport errors and timeouts remain unknown and keep isolation in place.
