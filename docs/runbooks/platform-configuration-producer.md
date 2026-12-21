# Platform configuration producer

The API replicas elect one producer with the existing store advisory lock. It
uses the shared business capture and deterministic compiler, then publishes the
global shadow TrafficReleaseSet and prepares its immutable consumer topology.
Shadow mode never publishes gray/full traffic or verifies LKG. Serving mode uses
the same producer with complete pinned configuration and bounded promotion gates.
The retired business-migration source is rejected in every mode.

### Verify public delivery after an application rollout

Run `fugue app domain primary verify <app> --public --json` with platform-admin
route diagnostics access. Check `public_delivery` for the internal Service
state, selected stable release, published upstream, Edge evidence and a
credential-free public HTTP observation. Ordinary verification only checks the
workload. A reachable older release, or a healthy Pod with a public 503, does
not verify the new rollout. An HTTP response alone cannot identify a release.

### Change paths without transferring a verified custom hostname

For an existing custom hostname with ready DNS and TLS, plan a scoped path
change instead of deleting the domain binding or replacing the project table:

```sh
fugue project routes plan example --host site.example.net \
  --route /=APP_WEB_ID --route /api=APP_API_ID > host-plan.json
fugue project routes apply example --plan host-plan.json --wait
```

Review the effective `before` and `after` maps, including inherited paths.
The root is a catch-all: changing it changes every unlisted path that would
otherwise match it. Include every existing API prefix that must keep its
upstream. DNS records and certificate ownership do not move; at least one
path must retain the hostname owner. A concurrent configuration change can
invalidate the plan. Re-preview; do not blindly retry a stale plan.

For managed cross-application hostname changes, the API rejects the write
until every required consumer of the verified global and independent DNS
authorities reports live host-route continuity support.
The DNS runtime can follow the predecessor or successor using that source's
complete exact path proofs, subject to the original DNS endpoint and policy
constraints. Existing probes never become proof of a changed route.

If the full predecessor's measured selector for a different hostname no
longer fits the current endpoint roster, the scoped compiler still rejects
it. The producer can first refresh an already compiled global baseline that
retains the pending managed path owners. It logs `hosted path successor
deferred for baseline refresh` and runs the normal signed publication gates.
If unrelated DNS declarations also changed, the ordinary publication first
refreshes DNS with unchanged managed and external path ownership, without
creating a reservation or removing previously verified address custody.
That refresh is not a path selection or a serving receipt.

`saved` means desired state was committed, not that the data plane switched.
The platform-admin `--wait` and `routes status --plan` check the hostname's
own serving decision when one exists. A prepare or partial withdrawal is
not a verified change. For an independently selected host, inspect the
decision, phase, required/passing counts, evidence expiry, and receipt states
for each physical node, artifact kind and DNS zone. A saved request with no
decision can show `host_preparation` if it has an exact, signed current offer.
This lists the draft, parent and required member blockers (missing capability
or missing/outdated evidence). This read never writes a decision or receipt.
An external shared-target candidate rejected before an offer exists can show
`host_compile_conflict` with its record, conflicting field and capture time.
Only a recent refusal for the same desired paths and still-current parent is
reported; an absent conflict is not evidence of eligibility. The producer
also reports these refusals in its `hosted path compiler proposals` log.
Only when
there is no independent head can the verified global baseline answer.
Neither result replaces a public acceptance check: verify delegated DNS
over UDP and TCP, TLS ownership and each public HTTPS path
before accepting a production change. If a path was newly made
explicit, `plan --remove-path /path` restores its inherited matching; for a
previously explicit path plan a replacement with its old app. This uses the
same signed publication flow rather than deleting the hostname.

Before applying a forward or rollback plan, run
`fugue project routes status example --plan host-plan.json --preflight`
as a platform admin. The optional `apply_preflight` reports `ready`, `blocked`
with the current compatibility gate, or `not_applicable` for a superseded
plan or one whose routes are already desired. This check does not change
routes or attest serving; apply still validates the plan and gates independently.

Before gray publication and full promotion, a proposed removal of a healthy
path for stable-release unreadiness is checked against its current selection
and managed workload. An obsolete negative must not replace that route. A
confirmed negative may be published; explicit disable and isolation still
take effect. Check API logs for the application, release and observation
reason. A convergence timeout restores the verified baseline, records a
`platform_config.serving_rolled_back` audit event and increments
`fugue_traffic_publication_timeouts_total`. The production observability
configuration lane loads and verifies the same `FugueTrafficPublicationTimedOut`
rule as the Helm chart, without restarting Prometheus.

For changes between zero and positive replica counts, compare the signed
business intent with current desired replicas. The producer takes a shared
lock on the affected applications at gray and full admission. A concurrent
write defers publication. Runtime readiness, route policy and revocation
checks still apply independently.

If an ordinary gray has already applied an obsolete transition, the
producer can capture a fresh shadow under the same policy. It checks
changes in both the old gray and the replacement against the verified
full so recovery of one application cannot reverse another's stop.
If every required reader has moved to gray, an ordinary refresh of
unchanged hosted reservations can use that gray's own fresh convergence
evidence with the identical reader set. Full remains the verified source.
The replacement needs its own admission, consumer reports and observation
windows before it can become the recovery baseline. Diagnose a pending
change using the original intent, current replica counts and active
shadow, gray and full release IDs, including their fencing tokens.

An automatic rollback retains the last verified baseline but must collect
fresh evidence for its new fence. If that exact rollback still cannot verify
after the rollout timeout, the producer can capture changed input under the
same signed policy. This does not move LKG, retry the same failed source, or
bypass the normal admission and consumer checks for a successor.

Create a `policy_snapshot` artifact with scope
`{"scope_type":"global","key":"platform-config-producer"}` and this content:

```json
{
  "schema_version": "fugue.platform.producer/v1",
  "generation": "producer-policy-1",
  "mode": "shadow",
  "input_source": "business-static-intent",
  "static_intent_artifact_id": "<exact-validated-intent-id>",
  "static_intent_digest": "sha256:<content-hash>",
  "target_scope": "global",
  "interval_seconds": 60,
  "refresh_seconds": 600
}
```

Use the normal artifact create, validate (`dry_run=false`) and shadow release
APIs. The envelope generation must equal the content generation. A draft has no
effect. Create and release a new generation with `mode=paused` to stop automatic
publication. Policy revisions are polled every 30 seconds, independently of the
previous compilation interval. Rollback uses the existing artifact rollback API
and the shadow channel. Full/gray publication of this operational policy is
rejected, including through soft override.

`interval_seconds` is the minimum delay between compilation attempts, subject to
the policy poll interval. An unchanged desired intent and policy reuse the
existing producer release until `refresh_seconds` requires a new runtime capture.
Runtime observations keep their original timestamps. Producer metadata is only
provenance: the release must also have been published by the producer identity
before it is eligible for reuse. A new owner or policy generation cannot be
silently treated as a successful prior run.

The publication transaction verifies the current signed policy, policy lane,
target predecessor, signed parent and three children, and their lineage. A
concurrent pause/freeze or manual target change rejects the queued publication.
The next cycle reads current state again. Pause the producer before making a
manual shadow publication that should remain selected; an enabled producer
continues reconciling its declared target. Partial artifact writes have no serving
authority. A retry reuses immutable identities, and an interrupted consumer
preparation is completed for the already published release.

The exact normalized runtime snapshot is saved in the existing content store.
Read it through `GET /v1/admin/artifacts/{artifact_id}/compiler-input`, which checks
the signed artifact, digest and generation binding. Combine it with the stored
intent/policy artifacts to call `compile-from-artifacts`. Replaying a producer
artifact preserves its source binding and original creator. It does not publish
another release. Missing or corrupt input returns an error and never substitutes
current business state. Older artifacts may lack a retained snapshot until their
original fixed input has been replayed through the compiler.

Watch the `platform configuration producer published`, `unchanged`, and failure
logs, plus the normal release/expected-consumer/convergence APIs. Shadow consumer
reports remain non-serving; observed consumers alone do not authorize promotion.

Every producer starts from an exact validated signed PlatformIntent. Missing,
invalid or revoked references reject capture without falling back to the process
environment. Historical policies and compiler inputs remain readable; retired
policy sources cannot be validated or reactivated.

## Pin static platform input

Import the two static environment inputs once with the existing
`POST /v1/admin/platform-config/import-env` API. Keep its returned exact
`platform_intent` ID and `content_hash`, migration actor and source digest.
Alternatively create and validate an equivalent static PlatformIntent through
the artifact APIs. The static subset supports plain platform routes and DNS
records; dynamic app bindings, per-path routing, cache/TLS/consumer declarations
and other unrepresentable fields are rejected rather than silently dropped.
Disabled routes and per-value DNS expiration are preserved.

Create a new producer policy generation using:

```json
{
  "input_source": "business-static-intent",
  "static_intent_artifact_id": "<exact-artifact-id>",
  "static_intent_digest": "sha256:<content-hash>"
}
```

Retain the other required policy fields from the preceding example. Preview
the explicit source with `GET /v1/admin/platform-config/routes/project?producer_policy_artifact_id=<policy-id>`
and compare desired output before activating its shadow policy release. A missing
policy reference returns 400; the retired static-only selector returns 410. This
mode never reads the API's ambient platform-route or static-DNS arrays. It
continues projecting App/Domain changes from one consistent business snapshot.
An invalid, missing, wrong-scope, altered or revoked explicit source rejects the
run without falling back to environment. The store revalidates the source at
publication while holding the normal transaction locks.

The retained compiler input records the source ID/digest, and the signed parent
artifact exposes `producer_static_intent_id` and `producer_static_intent_digest`.
An operator replay retains both references. Editing static configuration means
creating another PlatformIntent and publishing another producer policy that
pins it; changing the environment or restarting code cannot replace that input.

This stage removes only the two static inputs from the producer. Authority,
base-domain/default policy and selection capture still follow their existing
migration paths. Legacy serving paths remain until their traffic cutover and
recovery checks are complete.

## Pin DNS declarations and policy

Create a new version of the static PlatformIntent that also declares
`dns_consumers` (physical node ID, group, base zones, probe label and TTL).
Create a separate validated global `policy_snapshot` containing only
`schema_version`, `generation`, `scope`, `dns_authorities`,
`dns_client_policies`, `dns_readiness`, `tls_readiness`, and
`traffic_rollout_cohorts`. Authority and client policy must completely cover the
declared consumers and zones. Extra fields are rejected by this input adapter.

Add `dns_policy_artifact_id` and `dns_policy_digest` to the producer policy,
alongside the new static intent reference. The DNS reference is optional only
for the older static-only migration mode; declarations with no pinned DNS policy
fail closed. Each reader and the publication transaction verify both input
signatures, exact identities, digests, validation status and ownership.

To preserve automatic hosted-zone onboarding, set `hosted_zone_templates` to
one `{ "node_id": "<consumer>", "template_zone": "<base-zone>" }` per consumer.
The named base-zone authority supplies NS/SOA parameters for active business
hosted zones. Empty templates means only explicitly declared base zones. Deleted
or suspended business zones disappear unless they are independently declared
base zones. Old heartbeat aliases cannot recreate them. Runtime inventory supplies
endpoint addresses; it cannot add desired consumers, change ownership, or invent
authority configuration. Missing or conflicting endpoint facts reject capture.

Preview the complete configuration through
`routes/project?producer_policy_artifact_id=<exact-validated-policy-id>` before
publishing the producer policy. The policy reference is required; static-only previews are retired. Pinned DNS capture never queries DNS DaemonSet environment. The signed
parent and retained runtime input also record the DNS policy reference so an
operator replay preserves it. Address collection does not overwrite the pinned
readiness intervals, freshness, concurrency or rollout cohorts.

Base-domain/default application policy and query selection capture still need
their remaining migration. This step does not activate serving or grant LKG.

## Retired migration comparisons

`GET /v1/admin/platform-config/routes/compare` and
`GET /v1/admin/platform-config/dns/compare` return 410 to authorized platform
administrators. Their legacy business/standalone-bundle comparators and the old
DNS compiler are retained only as test references. They are no longer production
configuration or verification paths.

Use `/v1/dns/delegation/preflight` and `/v1/admin/robustness/status` for current
signed TrafficReleaseSet diagnostics. Their evidence binds the selected parent,
all three member digests and the actual publication's authenticated consumers.
Use artifact/hostname lineage and Runtime Facts for provenance and history.
An old migration-equivalence result cannot prove current serving health.

## Planned Cell member removal and return

A node missing from live inventory remains a required consumer until a signed
configuration explicitly changes membership. DNS draining and the global
`offline_edges` policy do not edit a Cell's execution membership. Log collection
backoff is independent of both configuration mechanisms.

Use `python3 -m scripts.expand_cell_membership <declaration> --evidence <file>`
with schema `fugue.cell-membership-shrink/v1` and precondition operation
`shrink_membership` to remove one execution member. The declaration carries the
exact predecessor policy, current full publication and positive LKG evidence
hash, plus a new static intent and matching projection policy. The static intent
may change only generation and remove one Edge; the projection changes only
generation and consumer topology digest. At least one member and the existing
minimum-healthy floor must remain. All retained identities and other constraints
stay unchanged. Single and continuous serving predecessors are supported.

The server checks signatures, source pins, full/LKG, lane fences and absence of
pending gray publication under producer-before-target locks. Removal does not
require an offline member's ACK. The successor policy enters shadow, preserving
serving settings and current full/LKG. Preview the output, then use the existing
`activate_serving` operation to authorize one bounded gray/full/verified-LKG
cycle. Candidate admission continues to require fresh authenticated route/TLS
capabilities and receipts for all remaining members. After that cycle, explicitly
restore continuous serving if desired. Failure leaves the positive LKG intact.

Keep independent DNS offline intent until public routing is separately verified.
A heartbeat cannot re-enroll the removed execution member. When it returns, use
`fugue.cell-membership-expansion/v1` / `expand_membership` with the same pinned
checks, prepare the member, verify candidate convergence, and only then consider
removing its DNS offline hold. Historical artifacts and rollback records are
retained throughout; do not edit expected-consumer rows or bypass freshness.

## Automatic recovery of a suspended public endpoint

For dynamic Edge use `recovery.passive_since` with `failure_threshold` 1 and
`success_threshold` 1–5. The global producer rechecks the selected Worker,
Front, route, enrollment and active restrictions. At the end of a forwarding
cooldown (1, 5, 15, 30, then 60 minutes) it can sign trial eligibility with
zero requests. Only distinct successful business requests confirm recovery.
Read the active DNS consumers and selected endpoints separately. An idle
Worker can be ready with no business success. Guardian release checks and
connection drain witnesses never grant quota or qualify as business traffic.

For `quota_exhausted`, set `passive_since` to the latest exhaustion. Omit
`quota_reset` or select `manual` to retain the restriction until an explicit
change. `scheduled_reset` takes either a UTC `reset_at` or `monthly_day` and
`time_zone`. The first local midnight after exhaustion on that day applies,
clamped to the last day of a short month. Ambiguous or missing boundaries
keep the restriction. Estimated dates never authorize a reset.

For `provider_reported`, first pin the trusted provider's Ed25519 public key
as lowercase hex in `provider_public_key` using the signed offline policy.
The provider must attest to the exact pending hold. The UTF-8 message is
`fugue.edge-quota-reset/v1`, the pending `OfflineRecoveryDigest` (including
`sha256:`), and the observed UTC `reset_at` formatted `YYYY-MM-DDTHH:MM:SSZ`,
separated by LF without a trailing newline. Submit the timestamp and lowercase
hex `provider_signature` together through `edge_offline_configuration`.
The API verifies the signature and checks the pinned predecessor before
activation. The report preserves the existing cooldown. A new exhaustion
requires a new pending declaration. No provider integration is assumed.

### Legacy probe declarations

An existing probe-based `recovery` policy declares a static
platform hostname/path to probe, an interval of 300–3600 seconds, a timeout of
1–5 seconds, 2–5 consecutive successes, a failure threshold of 1–3, and bounded
evidence freshness. The freshness bound must cover at least two intervals plus
the timeout. Estimated recovery dates remain informational and never trigger
readmission.

The elected global producer sends a nonce-bound HTTPS HEAD directly to the
pinned public IP. It verifies TLS and the fresh route proof's exact Edge and group
identity. Only an enabled route in the signed static intent can be a probe target.
Each cycle attempts at most two due endpoints, oldest first. Durable checkpoint
claims prevent duplicate probes across replicas and restarts; a crash after a
claim waits for the next interval. Preview and inventory reads do not send probes.

Consecutive successes make the endpoint a candidate again, without changing the
signed hold or asserting provider quota. Failed or stale observations retract
candidate eligibility. Normal fresh per-route readiness, capacity, routing,
gray/full convergence and LKG verification still decide actual traffic. Endpoint
identity changes force compilation; observation timestamps alone do not. Failed
recovery retains the positive LKG. A historical parent's signed recovery evidence
determines its membership, independent of later checkpoints or clock changes.

Deploy support in API and controller before adding a recovery policy through the
independent `edge_offline_configuration` lane. Updating one hold still requires
the exact signed producer/full/LKG preconditions and preserves other constraints.
An omitted recovery policy retains manual suspension, including intentional
maintenance. Inventory exposes `recovery_state` and `recovery_last_probe_at`;
`state=allowed` is candidate eligibility, while serving evidence remains separate.

## Configuration preview and runtime export

`GET /v1/admin/platform-config/routes/project?producer_policy_artifact_id=<id>`
now defaults to `view=configuration`. This reads the pinned sources and one
consistent business snapshot, including static TXT/MX records, without contacting
Kubernetes or probing DNS/TLS/origins. A temporarily unavailable DNS backend no
longer prevents reviewing an independent configuration change. The response has
`preview_mode: configuration`, `migration_ready: false` and an explicit
`runtime_evidence_not_collected` issue. Its `runtime_snapshot` contains only the
intent/policy generation bindings; it cannot substitute for publication evidence.

Use `&view=runtime` when deliberately capturing full observations for diagnostics,
replay or existing evidence-dependent configuration tools. This may be slow or
large, and unavailable or mismatched evidence still returns an error. The
repository's configuration publishers explicitly opt into that mode. Automatic
producers, compilation and publication safety gates retain their strict capture
and verification behavior. Neither view publishes configuration, renews leases,
changes backend identity, or advances LKG. Invalid/duplicate views return 400;
untrusted pinned input and conflicting configuration still fail closed.
