# Edge transport and admission

## Identify the serving path

Record the precise Git revision, image digest and Pod UID for each hop. Check
the serving Service and its ready EndpointSlice, then the selected Front's
activation, Worker identity and real request. A deployed candidate or a
successful loopback check cannot establish public traffic. A previous binary
can legitimately finish a request on a retained connection.

Use the private Front endpoint `/livez` for startup and process liveness
on images that support it. Keep `/readyz` for admission and `/healthz` for
the selected activation. A retained Front with different Worker pins
must refuse new traffic but stay alive to finish existing streams.
Refresh the unselected Front through its guarded release after confirming
both ingress selectors, the two Worker identities and zero sessions.

### Recovering a Worker preparation that expired before selection

A Guardian submission belongs to one group and main commit. An occupied
submission defers a new handoff for that group until a new commit. A
timeout, a lost writer response or a missing receipt never permits replay.

For `expired_without_cutover`, read the archived Guardian result and compare
the still-serving activation, process identities and idle installation with
the original plan. Resolve the cause and verify the changed publication.
List the exact archived journal digest in `rollout.resumeExpired` in a new
policy generation. An unrelated push cannot authorize recovery. The next
eligible turn creates a fresh declaration, rechecks the original outcome
before dispatch and uses the usual independent canary and drain. Expiry
does not count as a successful handoff. Remove spent digests when advancing
the policy. A second expiry has a distinct journal and stops again.

### Retiring the previous TCP Front

The serving Front's Worker grant cannot account for connections still
owned by a previous Front. Before a Worker handoff or a static standby
refresh, Fleet checks both kernel TCP tables on the unselected Pod.
With `rollout.frontDrainSeconds` set to 600, the clock starts after both
Services and EndpointSlices agree, the old Pod is isolated, and both
public and probe listeners serve the configured routes. The status entry
`frontDrain` binds that deadline to the exact node, processes, activation,
controller, routes and Service generations. Routine sampling and runner
restarts preserve the deadline. A changed identity requires new evidence.
Natural-only Fronts cannot be evicted by this policy.

After the deadline, the next Fleet run compares the kernel count with
the Front's active connections. All remaining streams must predate the
verified cutover. Under the component and group leases, repeat the route,
isolation, admission and process checks. A policy/v1 eviction includes
the old Pod UID and resource version and respects the termination grace
period. A refused eviction never falls back to deletion. The recorded
count is the pre-eviction sample, not a count of aborted HTTP requests.
Confirm the old UID is gone, the same DaemonSet has recreated an idle
Pod at its verified revision and both public paths remain healthy. Only
then can the next transition update the standby or rotate Workers.

The Front proxies TCP and writes a PROXY header to the selected Caddy slot.
Caddy forwards the public protocol and client endpoint over the private proxy
connection. The Worker trusts the protocol header from loopback only and
removes it before origin dispatch. A single TCP connection can carry multiple
HTTP/2 streams. QUIC requests do not contribute TCP path quality samples.

## Fleet feature versions and convergence

The [fleet policy](../../deploy/environments/production/edge-fleet/policy.json)
records the required feature versions, a verified image revision and digest,
compatible releases per role, and public probe routes. Advance the generation
when changing the policy. Use the exact artifact receipt from the successful
component build. A release accepted for one role has no implicit compatibility
with another role. An already compatible node keeps its working image.
To finish a staged rotation, a compatible release may name one exact
`group`. Only that group can retain or select this image for the role.
Omit the field for fleet-wide compatibility. Retire the exception once
that group's previous handoff and drain are verified.

The `http01Forwarding` feature sends port 80 through the selected Worker's
HTTP listener. It handles certificate challenges before redirecting ordinary
requests to HTTPS. Before selecting a standby and after the public switch,
Fleet checks that an unknown challenge receives 404 without a redirect and
that an ordinary request retains its path and query in the HTTPS redirect.
The issuer separately verifies the exact live proof before CA acceptance.

A new Front starts with the current physical Worker pins. An existing HTTP/3
listener may have started on an older generation. In that case Fleet requires
the same node, group and fixed rotation protocol, a strictly newer activation,
the Front's native rotation check, fresh listener readiness for that exact
Worker and matching public H2/H3 proofs. New HTTP/3 installations still take
the selected Front's exact bootstrap.

The main push through `ci.yml` validates and activates the policy and the
reconciler together. The five-minute schedule can continue that version.
The schedule cannot activate changed inputs. Each run inventories all Edge
nodes and plans one primary transition. Generated Worker installations also
require the current main checkout. The run SHA can be newer than the revision
that activated the engine. When main advances beyond the run SHA, the planner
records both revisions and `refs/heads/main` in a single `superseded.json`.
That step publishes no schedule and consumes no turn. Use the next run at
the current revision. The writer checks main again before the
installation. A verified idle Worker release may
complete that same process's missing listener-egress grant. This leaves
the serving slot unchanged. A replaced process, changed path or unresolved
operation ends the turn. After a verified listener release or
listener-egress grant, the same run may plan one additional Worker handoff
only when a fresh inventory proves that no other node is ready to advance, the
original node and predecessor still match, and enough bounded job time remains.
The second plan is archived and revalidated before its write. Selector changes,
retained drains, public probes, ambiguous receipts and other pending writes
stop this continuation. The status key is the physical Node UID. A hold, an offline node, a missing serving Service or resource
pressure stops changes to that node. No capacity or DNS changes are implied.

Read one exact run or find the first unmet condition from recent main runs.

```sh
fugue explain edge-fleet --run "$RUN_ID" --history --json
fugue explain edge-fleet --generation "$GENERATION" --node "$NODE_UID"
```

Each attempt shows release-time observations. A public probe verifies route
reachability. User requests need independent evidence. Worker drain completion requires
the matching Guardian receipt. Front retirement has a separate ten-minute pin
and still requires a fresh fenced eviction check after the deadline.

### Worker qualification and uncertain submissions

The independent prober checks both pinned TLS sessions twice before the
Fleet writer records a submission. An intervening, monotonic route
publication can trigger one more complete read-only qualification after
both ports agree. A stable split, failed proof, changed process or second
failure stops the turn. An identical failed preparation stays blocked.
The sealed journal, Fleet state update and Guardian claim are ordered.
Only the claim can dispatch the handoff. Never repeat it on a lost reply.

For a legacy attempt that recorded intent before qualification, a missing
Guardian record alone cannot authorize recovery. The next policy generation
may pin the prior declaration digest, Actions artifact ID and artifact SHA-256
in rollout.resumeUnsubmitted. The original completed failed main run must
prove a stop before qualification. Planning and execution both compare the
published dispatch, result, Guardian evidence, live submission and reservation,
Fleet UID, activation and processes. A fresh declaration requires a newer
publication and repeats every normal check. A claim that actually expired
without cutover follows the separate resumeExpired archive rule.

Read the job summary or inspect the current state on a control-plane reader.

```sh
kubectl -n fugue-system get configmap fugue-edge-fleet -o json |
  jq '.data["state.json"] | fromjson | {generation,desiredFeatures,nodes,attempts}'
```

Use the first unmet condition for each node. Read `observedAt` as the last
changed sample and `changedAt` as the start of the business decision.
Use `witnessAt` or the drain's `sampleAt` for the age of that specific proof.
A new timestamp or counter alone does not restart a decision. For a bounded
Worker drain, compare the 600-second deadline to the archived sample.
Health proof older than 30 seconds at or beyond the deadline blocks forced
closure. Zero remaining connections can still require a quiet window and
Guardian archival. A missing counter has unknown value.

To reproduce a decision, download the artifact named for the exact run and
attempt. In its source checkout run the following read-only commands.

```sh
python3 -B -m scripts.edge_fleet_plan "$ARCHIVE/observations.json"
python3 -B -m scripts.edge_fleet_plan --rounds "$FIRST_ARCHIVE" "$NEXT_ARCHIVE"
fugue explain --runs "$FIRST_RUN,$NEXT_RUN" --json
python3 -B -m scripts.script_tests fleet
go test ./internal/releasequery ./internal/edgegroupfront ./internal/releaseguardian ./cmd/fugue-release-guardian
```

Pass archive directories in execution order. Replay ranks the observed candidates and advances the queue only for recorded primary turns. It cannot predict how a different selection would have changed the next observation. Compare the policy generation and digest, physical node UID and group before following a node across jobs. Engine updates refresh execution proofs within that policy. A new policy starts a new rotation while uncertain writes and existing drain protection stay in force.

The schedule records the ready set and choice. A verified primary action may also produce a budget decision. An extra job can prepare at most one independent idle slot after it reacquires the production lock and confirms the archived predecessor. It cannot move traffic or retire a process. Inspect the stop reason before waiting for the next scheduled observation.

Compare `reason`, `next`, `affectedRuntime` and `requiredProofs`. A pending
write takes precedence over the computed next action. Earlier snapshots
without planner inputs report insufficient evidence. The offline command
does not dispatch, replace a missing writer receipt or check a live route.
The optional `continuation/` archive belongs to the same job and requires
the original verified input digest, physical node and policy.

| Observation | Next evidence |
| --- | --- |
| `front_draining` | The previous Front still owns TCP sessions. Keep both selectors on the verified replacement and defer Worker rotation. Reconcile the isolated standby with process-only startup and liveness checks once the kernel inventory is empty. |
| `front_deadline_reached` | Read `frontDrainState`, `frontDrainStart`, `frontDrainDeadline` and `frontSessionsAtStart` from `fugue explain edge-fleet`. Deadline expiry permits a fresh check of process identity, routes, session age and Pod UID/resourceVersion. It does not prove eviction. |
| `worker_retained` | The serving Front reports drain progress. Check the verified drain start, deadline and remaining sockets. Require Guardian’s immutable receipt with the actual forced count. Preserve the serving and probe selectors and both Worker processes. |
| `drain_receipt_missing` | Match the node index, immutable journal, result, Front drain receipt and current processes. A zero gauge alone cannot release a slot. |
| `standby_outdated` or `worker_outdated` | Check the isolated component plan and installed image against its immutable monitor record. Only a completely isolated standby can roll during a supported natural drain. |
| Front diagnostic policy conflict | Compare the previous release, live policy and immutable controller selector. Fleet preserves an existing node restriction in the proposed release and rollback. Any other policy change requires separate reconciliation. |
| `diagnostic_image_pending` | Compare the installed and declared image for the reported workload. When they match, check the image in the last verified issuer release (`released`). A concurrent main push can observe the declaration before the issuer has deployed. Use the verified Front release receipt for an image-only issuer rotation through the observation-identity lane. The Fleet waits for this lane on push and rechecks the mounted admission before changing either selector. |
| `external_pending` | Check the hosted probe and finish job. A lost finish permits one read-only review after 30 minutes. Recovery can only restore the original, short-lived, exactly matched selector. |
| `quic_draining`, `memory_pressure` or `announcement_active` | Wait for current session and memory evidence. An advertised listener requires an explicit discovery withdrawal and drain before replacement. |
| `listener_ahead_of_policy` | Confirm the newer image receipt and advance compatibility or the target. Do not roll back a newer runtime automatically. |
| `prepare_blocked` or `unresolved_attempt` | Compare the archived plan and the live monitor or Guardian operation. A changed input can rearm preparation. An uncertain write requires evidence of its outcome before another write. |
| `wait_for_public_witness` | An initial read of the public Worker publication timed out before submission. The next Fleet observation must obtain a fresh, matching HTTP/2 and HTTP/3 witness for the same receiver. This can reopen preparation once. It grants no authority to dispatch. |
| `listener_egress_missing` | The HTTPS host port is still reserved, but its Pod peer changed. Review the pinned destination and the archived `grant.json`. The fleet can create one additional namespaced Pod grant after verifying both component records. |
| `worker_ingress_missing` | The installed Worker must authorize the listener on its own HTTPS port. Correct the owning release before handoff. |
| `announcement_pending` | Check listener readiness and the response decision below. Reinstalling an identical Worker cannot repair an expired route proof. |

For a fixed pair, the original Front witnesses release of the inactive slot.
The new Front takes the public selector first, followed by the probe selector
only after independent verification. The UDP listener follows that exact
transport. Where slots have separate Caddy storage, the listener mounts both
certificate directories read-only and looks up the leaf from the authenticated
active slot. Guardian verifies the stored installation and both route
publications before switching Workers. Existing connections retain their
original process.

A verified node needs the selected releases and activation, the matching
EndpointSlices, a fresh UDP readiness record and matching direct HTTP/2 and
HTTP/3 application responses. The configured HTTP/2 health route must return
the discovery header. The HTTP/3 response must omit it. The sample covers
that route and node, not every tenant or every client network.

## HTTP/3 activation and withdrawal

Keep TCP-only sites at their existing settings. A TLS-enabled Worker can
listen on a separate UDP endpoint via `FUGUE_EDGE_CADDY_HTTP3_LISTEN_ADDR`.
Use a numeric address, for example `127.0.0.1:19443` for a private rehearsal.
Leave `FUGUE_EDGE_CADDY_HTTP3_ADVERTISE_PORT` unset during preparation. The
UDP server shares host matching, certificates and origin routing with TCP.
It does not parse TCP PROXY headers. Requests marked as TLS early data return
425 before origin dispatch.

A fresh Worker with `FUGUE_EDGE_REQUIRE_LISTENER_PREPARATION=true` stays
parked until Guardian prepares its exact signed publication. Pod readiness
alone does not open TCP or UDP. Check the Caddy apply time and route count
before testing the listener. Never write a preparation file by hand.

On the shared-certificate consumer, run the following read-only command in
the Edge container with an enrolled TLS host.

```sh
fugue-edge check-loopback-http3 "$HOST"
```

The probe sends a nonce-bound HEAD request on loopback without following
redirects or forwarding to the application. It verifies the certificate,
ALPN and HTTP/3 response. A 503 with no-store means the Worker withheld
routing proof. A 204 must echo the nonce. Neither result proves public UDP
reachability, DNS selection or business success.

An external announcement requires a separately verified UDP ingress on
every advertised address, preserving client identity, exact Worker selection,
existing connections, rollback and drain. Never point a public Service at
a private Worker or advertise a slot port. The TCP-only Front cannot carry
QUIC. Only after external verification should the public UDP port be declared
for Alt-Svc on matching client HTTP/1 and HTTP/2 responses. Its lifetime is
60 seconds. Withdraw discovery first, allow cached alternatives to expire
and verify existing QUIC sessions have drained before removing the listener.
Use the declarative release pipeline for each transition.

### Diagnose missing Alt-Svc

Read the **selected** Worker's private metrics. Check that its version,
slot and node match the Front activation before interpreting any counters.
The listener and the response have distinct observations.

* `fugue_edge_http3_listener` shows the latest listener decision. Compare
  `fugue_edge_http3_listener_observed_timestamp_seconds` and
  `fugue_edge_http3_listener_valid_until_timestamp_seconds` with the
  sample time. A missing sample means no observation. For activation mismatch
  compare the generation, image, node, slot and release. For listener
  authorities unavailable check the UDP ingress proof and its own flow budget.
* Compare changes in `fugue_edge_http3_discovery_total` and
  `fugue_edge_http3_discovery_last_timestamp_seconds` for the same path
  and reason. The response path records client responses. The proof path
  records independent root probes. A counter from an earlier version or an
  earlier request is insufficient evidence for a particular host.
* For `route_changed`, compare the current bundle with the one that served
  the request. A fallback, hosted route, exclusion or expired origin proof
  withholds discovery. Wait for current root and origin evidence.
* For `node_memory`, `worker_memory`, `worker_descriptors` or
  `worker_permits`, compare the matching flow metrics below. Keep existing
  connections. Recheck after the next resource sample and a real HTTP/2
  response. Verify HTTP/3 negotiation separately using the same authority.

## Pressure, scheduling and isolation

The Worker admits immediately against sampled headroom. Go memory, container
working set and file descriptors retain a quarter for other work. A valid
Linux MemAvailable sample limits new work to half the RAM left above a
node reserve of one sixteenth of MemTotal, capped at 128 MiB. The sampler
credits outstanding reservations only up to measured memory growth since
idle. CPU count and time since startup do not limit the initial burst.

Bodyless requests reserve 64 KiB, small uploads and SSE reserve 128 KiB,
and WebSockets, unknown lengths and uploads above 256 KiB reserve 256 KiB.
The descriptor estimate covers three files per request. Final headers
release dispatch permits. Active streams keep their memory charge through
completion. Blocked clients keep their permits and slow uploads yield
dispatch turns to other owners. Cache copies use spare budget only.

One tenant can borrow every free dispatch slot. FIFO queues rotate among
equally occupied tenants and prefer the least occupied eligible owner.
Waiting work reserves 32 KiB per request within one sixteenth of the
budget, up to 4 MiB. A bodyless read can wait one second, uploads four
seconds and SSE ten seconds, capped at a quarter of the remaining deadline
and applicable body policy timeout. Hard exhaustion or timeout returns an
uncacheable 503 with Retry-After before reading a body.

When local headroom runs low, an eligible buffered POST can use an existing
signed relay binding with fresh healthy link, origin and peer capacity.
The receiver reserves its budget before issuing a single-use permit and
releases it on completion or expiry. Only active canary traffic can move.
An ingress must still carry the client connection and relay buffers. No
request is replayed after dispatch. Without a valid binding, normal local
admission and overload protection apply.

Compare admission_budget_bytes and reserved_bytes with the memory, node
and descriptor samples. Capacity is an upper bound in units of the
lightest request. It is not a guaranteed number of simultaneous streams.

A parked physical Worker returns unused Go pages and closes idle origin
connections once after public requests drain. Its signed route cache, TLS
files and rollback identity survive. During normal refresh the Worker
resolves each certificate once for both the Caddy signature and rendering.
Proxy copies reuse cleared 16 KiB buffers with at most 128 KiB retained.
For known JSON uploads above 256 KiB admitted to disk, the Worker combines
short reads into 64 KiB writes inside the upload reservation. Each upload
owns its scratch space until spooling ends. No large buffers remain pooled.
Read timing counts each client read. Progress is published at the first
read, on full writes, on slow progress and at EOF. Small or unknown-length
uploads retain immediate writes and per-read disk limits. Only the sealed
body can reach the origin. A failed read or write cannot trigger a replay.

## Localize a stall

* Inspect `fugue_edge_flow_*` gauges and counter changes on the private
  Worker metrics endpoint. Compare active and dispatching, queued tenants,
  capacity, memory and descriptor budgets, slow responses, slow uploads and rejections. Compare node RAM available
  with the actual admission headroom. An unavailable node sample reports zero
  for both node counters.
  Resource values reflect the last scheduling sample. Before the first
  admission these gauges are uninitialized. Protocol counts use bounded
  labels in `fugue_edge_client_requests_total`.
* Associate the request ID and time range with `request_fact.summary_json`.
  Compare `protocol` with `proxy_protocol`. Check `dispatch_wait_ms`,
  `edge_capacity_rejected`, body read blocking, maximum read gap, spool
  writes, `before_origin_ms`, `origin_acquire_ms`, origin header wait and
  `max_response_write_ms`. Intervals overlap. Avoid summing them. Streaming
  bodies do not have spool writes. A delayed write measures the local hop
  to Caddy and cannot identify a specific client HTTP/2 control frame.
* For TCP, correlate the endpoint and time with the same Front connection
  in the private `/edge/tcp-connections` snapshots. Compare changes on the
  client and Worker sockets separately. `tcp_notsent_bytes` measures bytes
  awaiting transmission and `tcp_snd_wnd_bytes` the peer's advertised window.
  Compare deltas of `tcp_rwnd_limited_us` and `tcp_sndbuf_limited_us` across
  samples on the same socket. Both the local Unix observer and indexed HTTP
  lookup use a single exact socket, recheck ownership after sampling and share
  the rate budget regardless of the total connection count. The unfiltered
  debug inventory still visits every socket. The completion event prefixes these
  fields with `client_` and `worker_`. An unavailable snapshot is unknown.
  End-of-connection samples alone can miss a temporary stall.
* Compare equal bodies at equal concurrency, with and without a pending
  download on the same connection. Check integrity and one origin dispatch
  per POST. Rehearse on a disposable Linux host with
  `bash scripts/rehearse_edge_origin_relay.sh`. It runs the real pinned
  Caddy image offline before the private origin relay exercise.

## Independent handoff with a retained Worker

The handoff checks the target's release hold before qualifying the two
listeners. An installed idle slot and a Ready node can still be on hold.
Guardian checks the policy again under the release leases.

The node journal pins both running Edge and Caddy container IDs for
each Worker. A restart before observation is allowed if the current
processes are ready and the declared and running Edge image digests match
the release. A different container ID invalidates the observation, even
when the Pod UID and image remain unchanged.

An `independent_canary_v1` plan keeps the old Worker installed while
existing connections drain. The Fleet uses bounded mode on new Fronts.
The ten-minute window starts when Guardian durably verifies the handoff.
It applies only to the previous physical Worker and its earlier generations.
Ordinary long-lived connections have no ten-minute lifetime limit.

After the deadline, the next reconciliation checks the node guard, index,
both processes, current activation, signed Worker publication, local TLS
and both public listeners. With those checks and the group lease, Guardian
refreshes only the health timestamp in the exact projected grant. The
original deadline survives restarts. The Front requires a witness at most
30 seconds old, holds the activation lock and closes only matching old
streams and pending dials. Projection delay or an unhealthy successor can
delay a close. A missing or stale projection never proves completion.

Watch the Front's generation, deadline, remaining, forced and completed
metrics. After all forwarding exits and two quiet seconds, Guardian checks
the serving path again. Fleet accepts a positive forced count only with a
verified deadline and an observation at or after it. Current socket checks
still protect slot reuse.

For an explicit natural-drain guarantee, set
`FUGUE_EDGE_FRONT_WORKER_DRAIN_MODE=natural` on the idle Front before
selecting it. Declare `"drainMode": "natural"` and `"verifyDrain": true`
on the independent handoff. CI checks the exact selected image, the mode
and the live `fugue_edge_front_worker_drain_natural 1` metric before
submission. The Front counts old dials as well as connected streams
until forwarding exits. Only a quiet interval with zero remaining
connections and an archived receipt with zero forced connections
satisfies this declaration. Do not use this Front for retirement or
the legacy deadline witness.

For a fixed/v1 Front with two static listeners, omit `fixedRotation`.
Guardian verifies both static image pins against the observed Front and
the exact journal before accepting a node-only release. Both fixed port
pairs must be explicit and use the node address. This requires an independent
probe and a retained predecessor. A recycled port needs a new binding.
Historical fixed/v2 rotation journals do not authorize a static pair.

A verified independent cutover can stay claimed after CI stops waiting.
After both listeners prove the selection, Guardian installs an immutable
per-node guard before archiving the selection, advancing the node index
and releasing the group writer. The status field `retained_on_node` then
identifies a verified cutover with a pending drain. CI records
`verified_drain_pending` and leaves observation to Guardian.
Other nodes may then advance. The guarded
node cannot reuse either slot, replace its serving Front or be recovered
as an idle member. Shared retirement still requires the group transaction.

Only the original Front's quiet completion, bound to the same Worker
generation and drain grant, permits a drain receipt. Guardian rechecks the
live listeners and processes under the group lease before recording it,
then removes the exact node guard. A restart after a recorded receipt
only needs to finish that conditional removal. Read back the
same submission and check the selected generation, remaining connections,
forced count and final Front receipt. Keep the old listener and its identity
until the receipt is archived. A timeout does not authorize resubmission or
retirement. A receipt covers only the selected Front. Confirm the old
Worker has no sockets from other retained Fronts before recycling it.

## Replacing a drained fixed listener

A verified handoff may leave the previous process running on a shared
OnDelete controller. To reuse its physical listener, declare the exact slot,
controller, old Pod, new serving generation and ordered prior node exclusions
in the successor's idle-slot.json. Bind drainedHandoff to the immutable
archive, Front drain and verified result from that transition. This does not
replace a retirement receipt for a controller that was already removed.

When a later rotation returns to a single-node controller, include its
original installation under `drainedHandoff.installation`. Use the original
component, canonical idle-slot declaration digest, release plan digest,
source and image. Its first controller generation, exact node and both
running processes must still match. The archived outcome must identify the
current serving generation and a completed drain with zero forced connections.
A changed process needs new evidence before reuse.

For an installed candidate whose preparation expired without a cutover,
use `expiredInstallation`. Bind the immutable journal and no-cutover result,
the controller, both running container identities and the original release.
The durable selection must still name the predecessor. The candidate must
be absent from the committed bindings and have no in-flight sockets.
An elapsed preparation alone never authorizes reuse.

The release checks both live process identities against the fixed rotation,
requires both TCP listeners and rejects in-flight sockets on either port. It
checks peer identities, the two ingress paths, lease ownership and the held
public connection before excluding the node. The declarative writer prepares
a replacement only after its predecessor has vacated the ports. Selection
is a separate node handoff, with a fresh independent witness and the current
activation. No UDP port is published by this procedure.

### Returning from an overlap listener

When the previous connection target used the overlap ports, its Pod is
different from the retired owner of the fixed ports. In this case declare
`retirement.drainedOverlap` only with the exact retained Pod UID and the
retired controller's historical journal digest, archive UID and result UID.
The enclosing retirement references the current verified handoff and Front
drain. Both histories must bind the same node, group and ingress identities.

The release verifies the parked controller against its retirement declaration
and historical release, then checks the retained overlap and active process
against the latest handoff. It rechecks the retired controller is empty, the
fixed ports have no holder and the former Pod owns no endpoint. It neither
deletes the overlap Pod nor changes Front selection. A subsequent Front
release must bind both fixed ports before a fixed rotation can be accepted.

## Recovering a disconnected standby during a retained drain

A normal standby rollout requires no Worker transaction. For an unready
standby with zero sessions and verified images, the optional `retainedDrain`
field binds the isolation guard to a specific journal and Guardian deployment,
revision and image. The Guardian must report a verified, independent,
node-local fixed handoff retaining its predecessor. Both Service identities,
the live recipient and its activation must match that result. Only a separate
Front with natural drain may own this transaction. Both sides of the session
inventory recheck these facts and the control records. If the journal has
already been archived, the normal empty-transaction check still applies.
This operation cannot retire a Worker, switch ingress or terminate sessions.

### Independent public HTTP/3 ingress

A node may add a dedicated UDP-only Service while its selected TCP Front
retains long-lived connections. The edge-client HTTP/3 lane bootstraps an
OnDelete DaemonSet and verifies the existing TCP Service, ready endpoint,
Front, node, Worker image, activation and exclusive UDP address before apply.
It never edits either Front selector. External traffic policy must be Local.

Before apply, the HTTP/3 lane projects its policies onto the namespace's
current NetworkPolicies. A policy with the same name replaces its old rules.
The selected TCP Front needs explicit grants to both Worker ports after the
change. If no ingress policy selects the Worker yet, prepare its full ingress
policy separately. Adding the first policy implicitly denies every omitted
source, even when TCP was healthy during preflight. After rollout, verify
the original TCP endpoint and an HTTPS request alongside the UDP checks.

For a fixed rotation, inspect both directions for each slot. A node /32
does not cover every Pod path after host port translation. A replacement
Worker can occupy the same port with a different component selector. Both
manual declarations and fleet handoffs validate the effective rules before
claiming the transition. A claimed operation is always read back by identity.

If the listener already has the node /32 and HTTPS port and the verified
Worker already permits that listener, the fleet may add only the missing
Pod peer. The grant belongs to the installed Worker DaemonSet. It never
overwrites a component policy. The lane rechecks the archived inputs after
a server dry run. Completion requires the same running processes, both
ready endpoints, and fresh public HTTP/2 and HTTP/3 witnesses. A lost
response requires readback of that grant. Check discovery separately
until the reason is `verified`.

The pod has no account token. It reads the activation directory and the
configured Caddy certificate generations, including private keys. Keep this
consumer within the same node trust boundary.

The listener chooses the certificate actually served by the selected
Worker after a nonce-bound route check. Check the pod's private /readyz,
the UDP Service's single ready EndpointSlice and the selected image digest.
Independently verify from off-node using a certificate-verifying HTTP/3-only
client with the authority as SNI, the explicit public address and port 443.
Compare a fresh route-proof HEAD and a safe application GET to HTTP/2.
Use the Edge request ID to join the HTTP/3 log and Worker dispatch. The
Worker sees HTTP/1.1 on this local PROXY+TLS hop. No upstream connection
is shared between requests or retried after a POST. Requests on a migrated
connection use the current peer address.

The listener never sets Alt-Svc itself. Existing listeners require the exact
previous DaemonSet, pod, image, Service and ready endpoint. Use RollingUpdate
with maxUnavailable 0 and maxSurge 1. Check the active TCP Front has access
to both Worker ports even when this is the first policy selecting the Worker.
Before replacing a listener with active clients, withdraw discovery, wait
for the advertised lifetime and confirm the connections have drained.
Do not force a pod restart.

By default a new activation closes admission. Where both fixed slots share
the same read-only certificate sources, set `FUGUE_HTTP3_WORKER_TRANSPORT`
to the selected Front's exact fixed/v2 declaration. A newer generation must
pass the Front's own rotation checks before new handshakes or requests can
select it. Invalidate all old proofs. Existing exchanges keep their Worker
sockets, visible to the retirement inventory.

### Shared certificate consumers

For an independent listener with `FUGUE_HTTP3_AUTHORITIES=worker`, declare
the active Worker's read-only loaded certificate directory and its existing
static certificate volume. Keep the activation directory read-only. Pin the
Caddy image separately if the verified Worker uses a standalone Caddy.
`FUGUE_HTTP3_NAME` is a readiness probe hostname for this mode. It needs a
fresh, non-retained serving proof on the selected address.

Every additional SNI requires an independent nonce-bound check on the
same selected Worker. A wildcard certificate does not grant a route.
Concurrent first uses of the same hostname share one check. Failed names
do not populate the cache, and each proof expires within 45 seconds.
Cache eviction runs during the periodic readiness check. TLS authority
must agree with the HTTP authority. Certificates, connections and
scheduling are scoped to the node, with no per-domain pod or listener.
This preparation step never changes an existing TCP selector or enables
automatic discovery. Test from outside the node for each advertised address.

### Discovery on the selected Worker

After verifying external QUIC, expose the listener's readiness port 7834
only through a local ClusterIP Service selecting the same ready pods.
Set `FUGUE_EDGE_CADDY_HTTP3_EXTERNAL_INGRESS=true`,
`FUGUE_EDGE_CADDY_HTTP3_ADVERTISE_PORT=443` and
`FUGUE_EDGE_CADDY_HTTP3_READY_URL=http://<service>.<namespace>.svc:7834/readyz`
on the replacement Worker. A loopback QUIC test port is optional.

The Worker checks readiness every five seconds. The listener must support
multiple authorities and match the live group, node, slot, generation,
release and image. A fresh route proof keeps the UDP endpoint ready for established streams.
The listener reports `authorities: false` for a single-host listener or
when the global budget has no space for new requests. Compare capacity to
active plus queued requests and inspect memory and descriptor gauges.
The selected Worker also checks its own admission budget at response time.
Both checks share their process's request sampler and take no permits.
A successful route proof establishes route identity even when new business
requests would fail admission. Verify both paths before enabling discovery.
Per-tenant checks still apply to each request. The gate closes on a failed check or at proof expiry,
with a maximum local lifetime of ten seconds. Active routes advertise
`h3=":443"; ma=60` on TCP responses, including cache hits. The header is
excluded from cached objects and removed on the public HTTP/3 hop.
Caddy strips upstream Alt-Svc by default. The TCP response handler matches
the exact announcement authorized by the Worker before Caddy strips it,
then sets it once on the final response. Test with real TLS through the
Front, including an unready listener and an origin sending that same value. Check
new TCP connections after handoff. Clients may cache a previous announcement
for up to one minute.


### Replacing an unselected fixed Worker

An idle listener can inherit an expired preparation file written before its
Pod existed. Use `unselectedInstallation` only when the previous installation
already recorded the exact expired Guardian journal and no-cutover result.
The release verifies that older record against the file, verifies the new
Pod's own immutable release record, controller, declaration, both images and
processes, and rejects any reference to the Pod in the fixed binding history.
Both socket inventories must be idle while the original serving connection
and selection remain unchanged under the group leases. A new preparation,
release hold or changed process stops the replacement. Configure physical
image identity and listener preparation on the successor to avoid reopening
cached listeners before Guardian prepares the slot.
