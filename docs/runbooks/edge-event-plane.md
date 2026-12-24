# Dedicated Edge runtime and transport

The [native publisher](../../deploy/native/README.md) follows first-parent
commits on main. Use a component intent to install an idle fixed Worker,
`deploy/edge-host/package.json` to qualify and publish a Linux host package,
and separate Fleet declarations for traffic or ownership changes. Keep
a signed publication tied to its build job, isolated verification Pod,
source revision and plan. Active Worker selection, DNS Service targets
and the decision to leave the cluster each need their own live proofs.
The ordinary cluster image does not launch HAProxy.

## Production readiness

Start with `host-inventory.json` in the Fleet plan artifact. It includes the
observed boot, Node UID, machine label, Pod set digest, declared roles,
unclassified consumers and the next check. Missing observations keep the
machine in its current runtime. Application, builder, control, storage or
relay dependencies retain cluster placement. Account for SSH forwarding,
storage and mounts, internal consumers and pending tasks even if both Edge
and DNS are lightweight. A clean Kubernetes inventory can only nominate a
candidate. It cannot prove host readiness or authorize a stop.

A held Kubernetes Node has `runtime: unknown`. Its `bootID` belongs to
the retained cluster object. When a signed checkpoint matches that exact
Node and exit, `lastHostObservation` gives the observed host boot, process,
engine, generation, source, run and observation time. It describes the
last recorded check, which may predate this push or a later reboot.
For a withdrawn `verify-host`, its `withdrawal` field gives the observed
TCP, QUIC and request counts, whether all three were idle, and the later
discovery expiry in Unix seconds. The activity sample precedes the public
probe. Expiry alone cannot prove that an active connection ended.
`hostEvidence` reports an unavailable read or unverified record. A missing
observation gives no information about who is serving. Always compare the
current updater, public listener and process before any new handoff. The
inventory neither removes a scheduling hold nor authorizes a change.

The registered updater installs the first manager and trust through the
two checks below. Production role changes require an independent
management path and an issuer for fresh, machine-bound release evidence.
Never take the trust root from a package. The manager reads the current
Linux boot ID at operation time.
Each role needs a dedicated OS account, a root-owned group-readable
`/var/lib/fugue-host/ROLE`, a matching unit installed in
`/etc/systemd/system` and its single `budget.conf` drop-in containing a
finite byte-valued MemoryMax. The budget includes the proxy and the policy
process. Reserve separate capacity for the host, DNS if enabled, handoff
and reconciliation. Host mode needs Linux cgroup v2.

Declare each transition in `deploy/environments/production/edge-fleet/hosts.json`
after verifying those dependencies. Publishing a package alone grants no
cluster exit, root trust or port ownership.
No manager command uninstalls K3s, modifies SSH routing, creates an origin
replica or changes the billing contract.

## Release and recovery

1. Push a new declaration to main for the native publisher. Name the enrolled
   machine, role and one operation. A scheduled reconciliation cannot
   initiate the handoff. The effective role choices are Edge Worker, Edge
   HAProxy or Edge off, independently of DNS on or off. Start with the host
   Worker. A previously unassigned Edge cannot select HAProxy directly.
   For an off transition Fleet signs the digest of an empty launch set.
   Staging leaves incoming credentials untouched and copies none of them
   into the disabled generation. The manager checks the installed directory
   before selection. The other role keeps its own generation and service.
2. Stage the Linux archive using the pinned artifact bootstrap or a verified
   local archive. Keep role inputs under the private `incoming` directory.
   The environment, role identity, authority and drop-in are part of the
   generation hash. Check the signed machine, boot, revision, package,
   configuration, role, generation and exact predecessor before execution.
   The signing job consumes the archived Fleet inventory and the verified
   source run. It signs an expiring, machine-bound task for the enrolled
   updater. A signature for staging has no withdrawal digest and cannot
   authorize a service start, including a restart after a power failure.
3. Verify coverage and take the target out of selection. Stop advertising
   HTTP/3, let DNS and discovery leases expire, and confirm zero new and
   in-flight traffic. For DNS first check a second authorized server and
   the responses over TCP and UDP including serials, delegation, negative
   results and DNSSEC where enabled. Resolve any internal port consumers.
   A managed cluster retirement must independently fence the old controller,
   pending join and repair operations, containers and network redirects.
   `cluster.fenced` is owned by that operation and blocks cluster tasks.
   Its existence alone does not constitute a withdrawal report. Check that
   the target runs a fence-aware updater (v58 or newer) before retirement.
   A missing or writable fence blocks Edge planning, applying, recovery and
   startup, including after reboot. DNS ownership is independent.
4. Apply only after a fresh signed report covering the live receiver.
   The host locks ownership, persists the handoff, stops the exact observed
   instance, checks socket vacancy and switches the generation symlink.
   It reads back the systemd invocation, start ticks, executable digests,
   cgroup and kernel socket inodes. A timeout means the outcome is unknown.
   Inspect the journal and current receiver. Do not repeat a switch.
5. Before restoring selection, independently verify HTTP, TLS, H2 and H3,
   certificate names, correct upstream release, one dispatch and transfer
   records. Confirm the observed transaction and digest using a new signed
   declaration. A changed boot or listener requires new observation.
   Restore only the failing role to its prior verified generation while
   withdrawn. A failed first handoff requires a separately verified return
   to cluster ownership. Keep the old installation and its data through
   the observation window.

## Authority and request handling

An installed Worker or HAProxy host can restart from a still-current
verified publication during an authority outage. With no current publication
it waits at the configured sync interval before binding public listeners,
starting discovery or reporting readiness. A signed expired cache retains
its sequence floor. A 304 cannot renew it. Check the signed validity window
and pinned authority path when the process is active without listeners.
Release preflight still requires a successful online check from an empty
cache. Local identity, cache verification and resource checks remain fatal.

The host has pinned HTTPS bootstrap addresses and CAs for the Core API,
signed group publication and DNS updates. No lookup may rely on the host's
own Edge or DNS. The Worker and the HAProxy compatibility listener use the
same route and request policy. The Worker handles ordinary HTTP, upgrades,
cache, body policy and other requests outside the direct subset. A
Kubernetes Service needs an explicitly configured private gateway in an
existing authorized receiver. The mTLS receiver checks peer identity and the
current route, tenant, decision and release before opening the last hop.
Never promote a Service IP to a verified instance pool.

Edge Control signs the complete group publication. The dispatch decision
for one route binds its group, route generation, resolved TLS and cache
policy, and inventory fence. Changing another application advances the
group version while keeping this decision stable. This lets the two
readers install a new publication in either order. A mismatched decision
still blocks dispatch, including on an existing HTTP/2 connection. Never
retry a rejected upload. Compare route generation, decision, release and
the readers' current publications when diagnosing an empty 403.

The first upgrade to route-scoped decisions changes the decision once
for every route. Keep dependent senders withdrawn through that transition.
Verify current signed publications on both peers before restoring traffic.
The same applies on rollback. Retained v1 compilation inputs replay with
their original snapshot-scoped decisions. New captures use v2. If durable
compile-input capture is enabled, a rollback binary must be able to read
all recorded input versions.

If there are no signed instance pools, HAProxy sends requests to the local
Worker after checking SNI and authority. No transfer filters, Lua script or
policy socket participate in that generation. The Worker still checks every
route, applies admission and records traffic. Adding pools requires a fresh
generation. Revoking a pool does not convert it to a Worker fallback.

The host can multiplex reads on the private Worker socket and on the
authenticated gateway hop. The local socket accepts HTTP/2 with prior
knowledge and HTTP/1.1. Only GET and HEAD without upload framing or
Upgrade use the local HTTP/2 backend. The gateway pools bodyless reads
for tenant Services by signed route proof, decision and release within
one configured trust pair. Each peer rechecks the current authorization.
Retire the pool on a changed grant or expired certificate. Renewal alone
keeps it and a retiring pool lets already dispatched streams finish.
POST, including an empty one with an idempotency key, uses fresh sockets.
So do WebSocket upgrades. On the private HTTP/1.1 backend,
[option http-server-close](https://docs.haproxy.org/3.2/configuration.html#4.2-option%20http-server-close)
ends the connection after the response. Disabling sharing between clients
alone still permits reuse within one session. Public keep-alive, private
HTTP/2 reads and upgraded tunnels retain their own lifetimes. The Linux
qualification counts accepted private sockets across consecutive uploads
and an early response on each public protocol.
There is no retry through a different backend.
The receiver still resolves each final application Service request anew.

At every proxy hop, preserve the final upload EOF across the extra read
that follows a Content-Length write. A fast origin may flush SSE headers
and close the inbound body during this check. Only an observed EOF ends
the reader. A byte count can release the upload budget without hiding a
short read, an excess byte or an earlier close. Verify the final stream
length and cancellation state even when the status was 200.

The Worker path reserves the HAProxy response buffer as well as the Go
working set until the response ends. A direct stream already accounts
for its own proxy buffer. A standalone Worker has no proxy surcharge.

Keep the initial 128 KiB Worker reservation for an advertised bodyless
event stream until final response headers. A successful HTTP/2 read
through the paired mTLS Service gateway can then use 48 KiB for the
Worker plus 16 KiB for HAProxy. Require a bodyless GET or HEAD, status
200 and an actual event stream. Ordinary Worker responses keep 64 KiB
plus the applicable proxy buffer. Uploads release their extra charge
only when their final outbound reader finishes.

The smaller charge depends on returning from route selection, admission
and cache lookup before copying the response. Recheck it when changing
the retained call stack, Go toolchain or copy buffers. Compare live
stacks and whole-cgroup memory under equal stream counts, then verify
upload progress and rejection before dispatch under overload.

When serving HAProxy, default the Go heap growth target to one eighth
(12% rounded down). This bounds the target for transient allocations
during bursts of rejected requests without assigning a fixed share of
the cgroup to Go. An explicit GOGC takes precedence. Actual admission
continues to use the whole service working set and node headroom.

At memory pressure, admitting a bodyless event stream would otherwise
commit the last working bytes indefinitely. Once work is active, leave
one sixteenth of the current admission budget available to uploads and
short requests before admitting another such stream. This is separate
from the queue allowance and process safety margin. A new stream that
would spend this reserve gets a capacity rejection before dispatch.
The limit is reported as `upload_headroom` when that is the binding
constraint. Existing streams drain normally. The reserve never overrides
a node, file, process, transport or origin limit.

Origin feedback applies to one tenant, upstream and release. A transport
failure, 429 or 503 can reduce its dispatch window while earlier requests
are still sending bodies. After one sampling interval, if all dispatches
blocking the reduced window are still uploading, allow one waiting or new
request to check for recovery. It consumes the normal process, tenant and
memory allowances. Never replay the request that failed. A successful
response grows the window as usual. A failed or canceled recovery delays
the next attempt. Upload completion, final headers, an unsent change of
origin and cancellation release their respective counters exactly once.
The public Worker and paired Service receiver use the same transport
feedback. Once the caller has canceled its request, a failed round trip
must not reduce the shared Service window. A live request that loses its
connection to the Service still signals origin pressure.

Heartbeat performance labels come from completed requests. A late
completion retains its original generation and region even after a new
publication. If a counter delta since the last accepted heartbeat spans
multiple values of a label, the aggregate omits that label and preserves
its counts and bytes. Use individual request facts for the exact split.
An unchanged label, such as the runtime region, remains available.

Size the waiting area from one sixteenth of measured free headroom,
up to 4 MiB. Bytes already charged to active streams cannot fund empty
waiting slots. If the allowance shrinks below current occupancy, keep
charging every existing waiter until it leaves or starts running.
Both dispatch capacity and available bytes use that same charge.

For readiness comparisons, the historical `caddy_route_count` heartbeat
counts distinct eligible names in the applied index, including on the
host listener. Two paths on one name count once. A DNS-only record
contributes no listener name. Compare the actual publication and
listener proof as well.

On a host, stage each byte-identical certificate and key once per bounded
set of exact authorized names. A wildcard SAN never adds a name. The
[runtime socket](https://docs.haproxy.org/3.2/management.html) can attach a
new certificate list entry before retiring an overlapping set. A renewal
uses the existing binding. Compare the entire list with the desired names
and check the presented leaf on both TCP and QUIC before admitting new
dispatch. Existing connections keep their active requests. Withdrawing a
name also stops new requests and unclaimed reservations on those connections.

Startup needs complete coverage. During refresh, an unavailable individual
certificate removes that name and holds back listener readiness and serving
proof until coverage recovers. Retry that name after a minute while serving
other authorized names. A failed runtime reconciliation cannot certify a
new inventory. Rebuild from the authorized sources on startup.

A cluster Front selects a Worker slot at TCP connect time. A rejected route
proof closes that connection so a pooled observer can reach the current
slot. A standalone listener has a single Worker. A rejected proof must leave
its shared HTTP/2 read connection open. Closing it can interrupt concurrent
probes and reads when HAProxy is opening a new stream. Qualification checks
that the proof is rejected and that a subsequent valid proof uses the same
private socket over each public protocol.

Direct dispatch needs a signed publication and an independently signed
instance grant with a dedicated trust root. Put `endpoint.pub` and `ca.pem`
in the immutable authority directory. Mount replenished `endpoints.json`
read-only using `FUGUE_EDGE_INSTANCE_LEASE_DIR`. The grant is bound to the
machine scope, instance UID, origin name, address, CA and exact route
proof. Only lease renewal preserves the pool. A changed installation needs
a new generation. Stale authority stops new dispatch. The proxy never
replays a submitted POST. Public HTTP/3 announcements additionally require
a current external domain proof for the observed invocation, certificate
and root route. Local listener readiness cannot replace that proof.

The native filter counts forwarded body bytes. A private journal reserves
each direct transaction before dispatch and checkpoints cumulative progress.
The private socket first returns a transaction ID without a pool. HAProxy
stores it on the stream and claims the pool once. Policy rechecks the
route, lease and drain state at that handoff. An unclaimed reservation
expires after three seconds. A lost claim reply denies the request, and
the filter reports a withdrawal using the saved ID. A claimed stream
has no reservation timeout. Never clear a missing terminal receipt by age.
The activity report and the local drain count each request once,
including an admission waiting for the journal. An early cancellation
blocks a later claim immediately. The timer stays armed until the
withdrawal commits, so a rejected batch cannot strand an unclaimed
reservation. Expiry and proxy receipts use the same serialization
boundary. If storage remains unavailable at expiry, leave the durable
pending record unresolved and release the unused network capacity.
Only receipts can be replayed. `POST /v1/edge/transfer-receipts` requires
the matching node and group and acknowledges a digest of the complete
batch. An interrupted or conflicting record needs reconciliation. Unknown
delivery stays unknown. These observations carry no automatic charge.

## Qualification

Use a clean checkout. The pinned [HAProxy source](https://www.haproxy.org/download/3.2/src/haproxy-3.2.29.tar.gz)
includes the fix for the QUIC idle timer on ACK-only traffic. The local
[QUIC fix](../../tests/edge-event/quic-stream-credit.patch) returns one
bidirectional stream credit for each closed stream. With half the stream
window held open by long responses, waiting for more than half to close
can stop uploads indefinitely. Adjacent updates still owned by the mux
share one frame. The initial limit, RFC 9000 section 4.6 ceiling and POST retry
policy are unchanged.

The [backend HTTP/2 change](../../tests/edge-event/h2-response-credit.patch)
keeps a slow response from taking all receive slots on a shared Worker or
origin socket. Reading DATA from that socket used to grant fresh credit
even while the previous bytes remained in the mux. A full queue then
blocked unrelated streams, including responses to completed uploads.
Only return stream credit when its queue drains. Budget the unspent
window, headers and trailers through stream destruction. New streams
share the remaining slots or use another pooled connection. With the
pinned defaults a socket has 200 slots and an initial reservation of four
per response. These are claims on the existing pool, allocated on demand.
They do not cap the number of streams across the host.

Qualification pauses a 32 MiB response on HTTP/2 and requires a heartbeat
on an already open HTTP/3 stream through the same Worker before resuming
and checking all bytes. Retire the change when upstream provides the
same isolation under load. Check the public connection separately.
Multiple unread responses can exhaust the client's QUIC MAX_DATA even
if their individual streams have room. Until that client reads, cancels
or grants more credit, a completed upload on that connection can still
wait for its response. Do not retry it or raise the server's receive
window to compensate.

[Early response handling](https://www.rfc-editor.org/rfc/rfc9114.html#section-4.1)
also needs the peer's final request size. After the HTTP consumer detaches,
release the request buffers, send STOP_SENDING for an unfinished upload
and keep the bounded QUIC stream slot through FIN or RESET_STREAM.
[Connection flow control](https://www.rfc-editor.org/rfc/rfc9000.html#section-4.4)
charges the final offset once, including bytes discarded after a local
denial or an early origin response. Without this accounting, subsequent
headers can stall even with plenty of stream slots available. Retire the
patch when an upstream release passes the single-connection regression
including early responses with 100 and 199 of 200 streams held open.
The [reassembly change](../../tests/edge-event/quic-reassembly.patch)
allows the contiguous receive prefix to advance when a retransmitted
frame leaves a hole shorter than the two length fields stored in that
hole. Otherwise two adjacent six-byte frames can each be refused while
waiting for the other. Only the leading hole can block in-order delivery.
Its two lengths fit in eight extra bytes per receive buffer. The proxy
retains the existing flow-control windows and conflicting-data checks.

On shutdown, the host closes admission and waits for dispatches and
receipts before sending SIGUSR1. [The soft-stop change](../../tests/edge-event/soft-stop.patch)
keeps HAProxy's normal listener shutdown and watchdog. It leaves shared
pool cleanup to process deinitialization after the poll loop. Sweeping
the pools in the signal handler can otherwise consume a full watchdog
interval after a large burst of connection closures. Normal allocation,
memory pressure recovery and thread-local caching are unchanged.

The offline build verifies the upstream archive and patched source
digests, then runs the [reassembly test](../../tests/edge-event/quic-reassembly-test.c)
against that source. Remove the change when upstream handles the split
prefix, wraparound and partial-read cases. The build statically links the
filter, OpenSSL and Lua. A stock HAProxy binary cannot supply the required measurements.
The published `edge-event-qualification-RUN-ATTEMPT` contains the source
revision, checksums, toolchain, test events, manager results and archive.
After packaging, the Linux manager test unpacks the final archive in a fresh
directory with the installer's file allowlist. It checks the revision,
architecture and file digests against the verified build. On macOS the
packager disables AppleDouble entries. Undeclared files fail qualification.

The following optional capacity experiment runs only on isolated loopback.
Its JSON report lists rejected requests, missing or mismatched receipts,
request count discrepancies and shutdown failures independently. An overload
run can reject work and still expose a separate abnormal process exit.
An aborted transfer always fails the load objective. Its receipt is checked
against the bytes the proxy actually forwarded, even when the upload ended
before the declared content length or before any upstream response headers.

```sh
bash tests/edge-event/qualify.sh /tmp/edge-result
bash tests/edge-event/capacity.sh /tmp/edge-result /tmp/h2-streams 10000 100 1h 120s 2
bash tests/edge-event/capacity.sh /tmp/edge-result /tmp/h3-streams 10000 100 1h 150s 3
```

The manual `edge-capacity-rehearsal` workflow on main runs those two
profiles in separate hosted Linux VMs. The synthetic Service peer's
certificate expires with its signed fixture publication. Check that the
publication covers both ramp and hold before starting the measurement.

The `--fleet` mode reads the current
HAProxy transition and downloads the exact qualifying Actions archive.
It requires a successful main push, ancestor, run attempt and both digests.
If that artifact is unavailable, the rehearsal stops. It never rebuilds a
substitute. The default local mode still requires a same-commit package.
Fleet mode assigns CPU 0 to Edge and CPUs 1–3 to the load generator and
fixtures. Only loopback connects the two containers. Inspect both job
conclusions and the retained numeric reports, including the harness and
binary revisions. A clean receipt comparison alone cannot establish the
latency or live-stream objective. This exercise has no production credentials
or release effect.

Use `source: published` to qualify the latest package before activation.
The checkout determines the revision from the last package declaration.
The job requires the exact successful push, checks the original qualification
archive, and compares it to the published release. The default `fleet`
source continues to select the host transition.

Use `route: service` to measure 5,000 streams at 512 MiB, including
the Worker, a paired mTLS receiver and a fresh connection for each
Service request. The receiver and synthetic origin run on the load
generator. A probe round runs every five seconds. Match each Edge
fact with the origin's request ID and byte counts. Service paths do
not generate instance transfer receipts. Only aggregates leave the
fixture. The same H2/H3 first-byte limits and one-hour hold apply.
This measurement does not establish capacity for 10,000 Service streams.

Select the manual `independent` input for one connection per stream
(10,000 direct or 5,000 Service) on each
protocol. Each profile ramps for five minutes and holds for one hour. The
client verifies a new connection for every SSE in this profile. Probes are
counted separately. The `resources` artifact samples Unix time and cgroup
`bytes` (anonymous, file, kernel, socket) every 30 seconds, with separate
rows for each process name and open descriptor count (-1 if unavailable).
Kernel counters can overlap. Use `memory.current` for the total. A successful
multiplexed profile does not qualify the independent profile. For pre-dispatch
503 facts, `rejectionReasons` describes the rejection (e.g. queue deadline)
and `rejectionLimits` records the resource under pressure at that decision.
Zero-byte withdrawals and journal failures are counted separately.

For a failed measurement, compare client.probe_exceptions with
admissionTimings and the two cgroups' *.stats samples. Exceptions include
failed uploads and successful probes with first body latency of at least
250 ms. Start times are Unix milliseconds. Elapsed fields use the unit in
their suffix. Missing or zero timestamps can indicate an unobserved step.
A withdrawal is a pre-dispatch outcome. Its presence alone cannot establish
a disk stall or an admission deadline. Compare journal_ms with the event
duration and look for concurrent I/O or memory stalls. The reports omit
transaction IDs, payloads and raw logs. Selecting one background protocol
keeps all four upload cases and the same thresholds. It only measures that
protocol. Use both protocols for the full qualification.

The last five arguments select flows, connection pools, hold time, ramp time
and protocol. Use one pool per flow for independent connections. Each output
directory must be new. Keep the fixture data private. The client, authority
and test upstream are outside the 1 CPU, 967 MiB, zero-swap Edge cgroup.
The simulated control plane returns the installed Edge identity and workload
mode. The client waits for a heartbeat with an explicit inactive drain flag.
This prevents withdrawal signals from closing pooled connections during a
reuse measurement.
This measures one route with authorized direct HTTP/2 origin multiplexing.
Report the actual number of connections, live and completed streams,
rejections, resets, memory including shutdown, POST latency distribution
and per-transaction reconciliation. The probe uses 1,456,108 bytes and
checks time to first body byte separately on new and reused H2/H3
connections. The lab records connection acquisition, client write completion,
origin headers and full body read, along with datagram drops for the paired
sockets. These timestamps share a monotonic clock. The client write callback
is not proof that the server has received the request. For diagnostic runs
only, set `PROBE_INTERVAL` to at least `1s` (default `15s` between rounds).
Qualification requires P99 under one second, maximum under two
seconds and zero unexpected loss or duplicate dispatch. These tests cannot
establish whole-machine capacity, WAN throughput or Service gateway capacity.

## Prepositioning the first host generation

Use an enrolled manager and the previously prepared inactive service.
Install updater v62 or newer with the `operate-edge-host` capability.
The manager must match the qualified Linux package. Advance the existing
`hosts.json` generation for each operation. The signing job checks the
current main commit, release digests, bound pair, current updater, boot
and independent machine observations before issuing a command. Only
the node derives local credentials and launch files.

* Use `inspect-inputs` to derive a launch configuration from the bound
  gateway and local node identity. Pin the service address, an independent
  API bootstrap IP, gateway pair digest, manager and host identity,
  engine, generation and qualified source. Check the actual observation,
  configuration and gateway hashes in the completed receipt.
* Use `stage` on the next generation of the declaration with identical
  inputs. Check the prior task result against the successful inspection
  artifact. The updater rejects a different receiver or configuration
  before writing a generation. It stores a root-owned HTTPS resolver
  pin for management independently of the proxy. It neither claims
  public ports nor restarts cluster services.
* For shared TLS, bind `platform.certificate` to the SHA-256 of the DER
  leaf and `platform.source` to the current Worker Pod UID. The updater
  validates the actual local activation and binding, pins one Kubelet
  tmpfs revision and verifies the key locally. Keep the private material
  in the root-controlled generation. For an engine change on the detached
  host, select `selected` and the already observed fingerprint. A rotation
  during inspection invalidates the operation.
* Before reporting a staged version, run its `check-host` entrypoint with
  the service account, an empty private cache, no bind permission and
  a 96 MiB cgroup. Check the signed publication, allowlisted certificates
  and each eligible Service target. Compare the observed listener owner
  before and after. This check never sends a tenant request. If it fails
  the generation can exist on disk without an activation or a receipt.
  Check the actual signed generation and private gateway before proceeding.
  A successful check still requires fresh withdrawal and public evidence.
* After fencing, the updater accepts only signed host management tasks.
  It uses the pinned API address with the original certificate hostname.
  Delivery and claim both check the advertised ownership. Existing queued
  cluster operations stay blocked. A lost acknowledgement requires
  observation of the task, files and service before issuing a new change.

## First host enrollment

The native publisher holds its Ed25519 command key under
`keys/host.pem` on the management machine. Only its SPKI belongs in the
API release. Check the issuer at the API, in the installed updater and
on the machine before issuing a command. Verify that the dedicated API
credential is available to the publisher. Keep enrollment disabled if
any of these checks fail. The initial enrollment path cannot replace
a running manager or change a machine identity.

1. Publish the API and verify its installer advertises the expected SPKI.
   Raise the selected node's updater floor (v59 or later). Check the
   actual registration, boot and heartbeat. Enrollment is off by default.
   Advance `deploy/edge-host/package.json` one generation on the source
   push. Wait for the isolated Linux qualification, signed publication
   and verified marker. Confirm both package assets on the TLS origin
   from the intended network. Check that the target updater supports the
   native package origin before any ownership change.
2. Advance `deploy/environments/production/edge-fleet/enrollment.json` one
   generation to `inspect` with the machine ID, Node UID, SHA-256 of the
   boot ID, verified publication digest, source revision and the two
   SHA-256 digests of its manifest and Linux archive. The signer verifies
   the exact build, qualification and both public assets.
   The registered updater verifies the signed, expiring command and the
   archive and checks local ownership. It makes no persistent changes.
3. Check the verified invocation and matching updater result. Advance one
   generation to `enroll` with all other inputs unchanged. Both records
   must agree on the previous command and the current node must still match.
   Registration installs only the machine ID, public key and host manager.
   If completion is uncertain inspect the task, boot, hashes and actual
   predecessor before deciding how to recover. Never synthesize a receipt.

Before either role is selected, the same two steps can replace only the
manager. Set `predecessor` in both declarations to the installed binary's
exact SHA-256. The updater checks the existing issuer, machine, boot and
absence of any selected role or fence again before an atomic replacement.
It preserves the previous binary by digest. Omit this field for the first
enrollment. An absent-predecessor command never replaces an installed file.

The inventory may still report a DNS or SSH handoff dependency during
enrollment. Registration neither resolves it nor enables traffic, assigns
ports, modifies DNS or stops a cluster process. Host selection and the
event-plane rollout retain their own release and live predecessor gates.

## Disabled units

After registration, pin the same machine and installed manager digest.
Raise its updater floor to v60 or later. Use `check-role` then
`prepare-role` on separate main revisions. Supply `role` (edge or dns),
`budget` (a finite MemoryMax in bytes) and `predecessor` (SHA-256 of the
installed manager). The first operation refuses an unmanaged account,
conflicting unit, changed boot or selected role. The second consumes the
verified package and sets up only an inactive, disabled role with an
isolated system user. It does not grant cluster exit. Read back the exact
unit, service identity, memory ceiling, port owners and unchanged K3s
invocation. A mismatched existing unit or credential requires recovery
before proceeding.

## Private Service route publication

An existing cluster Worker may project its signed group reader over
the same private, mutually authenticated gateway. Configure `route_host`
as a reserved DNS identity on both peers. The listener requires a separate
`route-signing.seed`. Only its Ed25519 public key belongs on the host.
Pin the gateway IP, CA and server name in the route source. The sender
authenticates with its paired leaf alone. Do not install a cluster token
on the host. The receiver rejects incoming bearer tokens and derives the
exact managed reader for that peer from its local inventory authority.
Only the configured reader and group can fetch committed publications on
the private name. No control credentials reach an application. The receiver verifies the
original group signature, scope, generation and validity before signing
a projection for the exact recipient. It preserves the reader's ETag for
held rollouts. No response can extend the original lease. Network or
authorization failures never cause a fallback to a different reader.
This path does not select a Worker, publish a network Service or grant
a direct endpoint lease.

Each scheduled route or public-proof read opens a fresh authenticated
connection to the same pinned Service address. The receiver is selected
when TCP connects. A keep-alive connection can keep reaching the previous
Worker after the EndpointSlice changes, even if it returns 503 on every
poll. An unsuccessful read waits for the next normal interval. Application
HTTP/2 pools and in-flight uploads are independent.

## Pairing a dedicated host with an existing receiver

An explicitly selected group can reuse its existing cluster Worker.
Use the production `edge-fleet/pairing.json` declaration only after the
sender has an enrolled manager and both updaters advertise `pair-edge-gateway`.
One node is a dedicated sender. The other retains cluster service access.
Their members bind the machine, Node UID and current boot hash. The pair
binds the group, a generation, two node IDs, their distinct private IPs
and one unprivileged TCP port. Neither node can instruct the other to
select a new address or supply an executable command.

1. Use `create-identity` with the declaration's next generation as the
   pair generation. Each updater verifies the local overlay IP and managed
   node identity and creates a private, self-signed Ed25519 leaf with one
   role-specific SAN for 90 days. The receiver generates the independent
   route projection key. Only public facts return to CI.
2. Inspect both receipts. Advance the declaration generation by one for
   `bind-peer`, retaining the entire pair and its generation. The signer
   checks the preceding successful main run, live tasks and both identities
   before binding. Each node keeps only the exact peer leaf in its trust
   pool. A different key requires a new pair generation. If either result
   is unknown, read back both tasks and immutable files before proceeding.

The role accounts cannot modify these root-owned files. Publication of
the staged pair does not attach a volume, create a Service, bind the
planned port, restart a Worker, detach K3s or change traffic selection.
Those changes require their own release and live checks. Rotate before
expiry using a fresh pair, preserving the previous authorized generations
for the full rollback window.

## Using a paired Service receiver

The two peers retain distinct signing identities. Only the receiver needs
an existing cluster reader. The sender presents the exact client leaf and
needs no copy of its peer's bearer credential. A receiver mount exposes
only that pair's directory to the Edge process. A changed gateway digest,
a non-private Pod address or a different node fails admission.

1. Check the current group, node UID, address, pair digest and configuration
   against both completed binding receipts. Include the receiver in
   `rollout.gateways` in the next Fleet policy and select the verified
   image. Keep serving versions compatible on all other nodes. Fleet prepares
   the idle slot and uses the normal Guardian handoff. Verify the active
   Worker, its binary, process, boot, activation, proof of service and drain.
2. Advance `gateway-access.json` alone on main. Pin the observed Worker
   and the bound pair. Fleet dry-runs an ingress grant limited to the
   sender and a Local TCP Service limited to the private receiver address.
   It archives the plan and checks the live release again before creating
   anything. The grant and Service belong to that exact controller.
3. Compare the created UIDs and selected EndpointSlice with the observation.
   If delivery is interrupted, read back both resources and their owners.
   A private Service is insufficient to authorize a cluster exit. Check
   independent TLS, signed publication, route parity, actual dispatch and
   metering from the paired sender before withdrawing traffic. Preserve the
   current receiver while any sender depends on it.

A Worker slot also serves private requests. Once a private Service is
published, Fleet defers the receiver handoff until the latest successful
`verify-host` for the paired sender records an isolated, idle listener,
a withdrawn announcement and expired discovery leases. A verification
that still admits traffic cannot qualify. A same-push host change must
finish its own lane first. Fleet includes the receipt digest in its
decision and checks again before dispatch. Missing observations remain
blocked. A pending private selection protects the old slot from reclamation.
The planner reports `gateway_sender_draining` for a valid busy observation.
Read back activity on the same invocation before requesting a fresh
`verify-host`. A missing or invalid observation still blocks rotation.
After a host engine change, obtain a fresh withdrawn verification before
rotating its paired receiver again.

If a container restarted within the selected Pod, the recorded process
digest no longer authorizes a rotation. After sender withdrawal and expiry,
advance only `gateway-access.json`. Increment its generation, retain the
pair and Worker identity except for the observed process digest, and pin
the current Service and NetworkPolicy UIDs from the last selected receipt
in `replace`. Fleet reconstructs the prior digest from the current and
last terminated container IDs. It checks the pinned images, verified
release, listener proofs, original ingress restriction and single ready
endpoint at planning and again at execution. This operation only records
`gateway-selected.json`. It makes no Kubernetes changes. Missing history,
a different Pod, or another restart during the operation blocks this path.
Recheck the selected receipt before requesting a separate rotation.

When an enrolled receiver rotates, first withdraw the dependent sender and
verify its DNS and Alt-Svc deadlines and drain. Keep the existing private
Service and its controller intact. Verify the next public Worker through
Guardian, including its predecessor and completed drain. With the sender
still withdrawn, advance only `gateway-access.json` to the new active Worker.
Include `replace.serviceUID` and `replace.networkPolicyUID` from the last
selected gateway and keep the same pair. Compare the previous Worker with
the immutable journal, the live Service, its EndpointSlice and grant.

The new ingress grant stays limited to the same sender address and the new
controller. Fleet moves the Service selector and owner together after a
server-side dry run and a fresh check of both processes. A concurrent
Service update invalidates the write. The Service name, UID, address and
port stay fixed. Keep the old controller and its grant for existing flows.
After a lost reply inspect the archived plan, live Service UID, owner, grant
and EndpointSlice before any new change. Verify a single ready endpoint,
then check signed publication, both protocols and real origin dispatch from
the sender before restoring traffic. The public Worker activation alone
does not transfer the private address.

### Paired requests during a DNS handoff

The public listener can remain on a confirmed full publication while the
paired host already serves its gray successor. The receiver keeps one
verified host publication in memory, separate from its public index. Only
an exact predecessor in the same group and recovery epoch may overlap.
Both versions must keep the application's ownership, canonical Service,
port, routing and request policy. A direct Service can change deployment
generation and the associated cache namespace without acquiring a release
ID. For weighted routes, only a single active, stable, full-weight
release may be replaced. Switching between these forms requires the
two readers to converge first.
The receiver checks the selected proof before queuing and again before
the Service dial. Neither a request header nor a private publication can
advance public selection, announce HTTP/3 or renew a lease.

On a cold start the receiver first forwards the original conditional read.
If the authority confirms a newer host checkpoint missing locally, it can
obtain the signed body with one additional authenticated management GET.
A 304 alone never supplies routes. Revocation, exclusion, a changed
activation or expiry prevent dispatch on a retired proof.

The host may move a completely spooled POST to the verified successor
before its first send. The new origin must have dispatch capacity. The
tenant keeps the existing memory and upload reservation. No request is
retried after the first send, including one with an idempotency key.
During a real switch, correlate the two route generations with the
authority's held-reader and DNS confirmation times, application dispatch
and completed transfer records. A public health probe alone cannot
verify that the changed Service worked during the hold.

## Request history from a standalone sender

The host still writes the local completion log and sends its existing
heartbeat totals. A cluster log collector cannot see the host journal.
The selected paired receiver advertises a process session on a verified
group read. Only then can the host send closed measurements to the same
private mutual TLS listener. No public route, cluster credential or
additional socket is needed. Older peers continue serving without this
diagnostic stream.

The receiver resolves each record against the current or immediately
preceding verified projection. It checks the decision, generation, path
prefix, tenant, application and selected release before reconstructing
the ordinary request fact. It takes the Edge identity from the pairing.
A platform route retains its platform ownership. A request that outlives
both projections cannot be assigned to a newer tenant. Bodies, client
addresses, raw paths, headers and error text stay on the sender. A
relayed row carries no rollout epoch or slot.

A standalone Worker's connection to the receiver does not establish
whether an application returned an error. For paired Service failures,
inspect `service_outcome`. A response from the selected Service is marked
`service`. A failed transport, a refused admission or a withdrawn route
is marked by the receiver before it writes the status. Missing or
unrecognized attribution remains unknown. The private header is removed
before Service dispatch and before the client response.

Preserve the raw three-digit status in each diagnostic record. A value
above 599 alone establishes neither a successful dispatch nor an
application 5xx. A direct stream still completes its byte accounting
with status zero (unknown). This keeps valid receipts in the same batch
deliverable, including when the durable journal is reopened. The same
ownership checks apply to all records.

At startup the sender sizes the queue from the shared memory limit and
the same measured headroom used for admission. Allow one maximum-size
encoded record per 64 KiB Worker reservation. Limit this to one eighth of
free headroom and half the receiver's two-minute receipt window. Round
down to whole batches, including the sending batch. Keep a minimum of
one pending and one sending batch if memory is tight or unknown.
A batch holds up to 64 measurements or 256 KiB. At 512 MiB with at least
256 MiB of measured headroom, the encoded payload limit is 32 MiB across
8,192 records. Only channel slots are allocated in advance. The queue
never retains a request or a reference to its body. These are diagnostic
limits. Admission and the resource contract are unchanged.

After a cold start on a signed checkpoint, the host holds unsent
measurements until the first verified group read provides a receiver
session. A full batch pauses consumption while the
session is absent. The sender drops expired measurements after one minute
and counts the waiting batch in the queue depth. A full queue drops new
diagnostics without delaying any application request. On an available
link the sender flushes at least once per second. Only the original
encoded batch can be retried, at most three times in the same session.
The receiver stores up to 1,024 receipts for two minutes and refuses
new batches if full. Receipt loss, shutdown, a changed receiver or a
stale projection can leave gaps. Never replay application requests to
fill them. This stream is not an input to billing.

The collector records a delivery acknowledgement for the timestamp
boundary only when the export or durable local spool accepted every
admitted occurrence for the source. A restart still reads retained logs
to verify that boundary. It skips only the acknowledged occurrences at
that exact timestamp, including their multiplicity. An earlier collector
has no such marker. When upgrading from it, rolling back, or recovering
an uncertain write, allow for repeated observations. A spool receipt
establishes local durability. Verify delivery to ClickHouse separately.
Neither the diagnostic queue nor the log collector retries a business
request.

For verification, compare the following over a closed time window.

1. Count local completions by Edge request ID, method and generation.
   Compare the sender's per-minute accepted, dropped and queued counts
   with its reported capacity, including the sending batch.
2. Check the receiving pod's request facts. An accepted count confirms
   a write to the receiver log only. Check the collector and query
   ClickHouse independently. Filter by the **sender** Edge ID, with
   `summary_json.host_completed_at` for window boundaries. The table
   timestamp belongs to the receiving log. Allow for the transfer and
   collector delay. Check duplicates and compare tenant attribution,
   bytes and status. Compare heartbeat deltas at their own boundaries.
3. For an incomplete, known-length buffered upload, compare
   `final_read_wait_ms` with `max_read_gap_ms`. The network report
   takes the longer interval. Older rows use a lower bound on the final
   read wait. A completed upload never inherits response latency. Run
   `TestClickHouseUploadGaps` with `FUGUE_TEST_CLICKHOUSE` set to a
   local ClickHouse binary to exercise the report on synthetic rows.

## Discovery after leaving the cluster

Set `publicPeer` on the paired receiver's assignment to the sender's
verified public address. The host staging declaration must name this same
address. The selected receiver can then verify UDP 443 independently of
the sender and its local network rules. Its egress must permit this
destination. The probe uses no tenant credential and follows no redirect.
Only active, authorized root routes from the current group are eligible.

The host requests a signed report over its existing mutual TLS route
reader. The receiver limits each round to six simultaneous probes and
30 seconds. A fresh nonce links each HTTP/3 response to the sender's
current systemd invocation. The receiver checks the TLS chain and
hostname, negotiated protocol, edge, group, route proof and expiry.
It rechecks activation and the live root route before signing. The
sender independently checks the signature, release, invocation, leaf,
route and time limit. Any missing tuple withholds Alt-Svc for that
domain. A failed refresh cannot extend a report's 100-second lifetime.

Draining suppresses Alt-Svc and pauses scheduled peer observation rounds.
A round that already started can still finish within its existing deadline.
Wait for the process to report zero TCP, QUIC and in-flight requests before
handoff. The independent release verifier still checks the public listener
over both protocols. Existing proofs keep their original expiry time.
After admission resumes, the host resumes periodic observation.

Check both the HTTP/3 root proof and an HTTP/2 response after a launch
or certificate rotation. The client-facing protocol survives the local
HAProxy hop. Early responses and failed, fallback or unauthorized
requests must never create new public readiness evidence. A successful
probe cannot authorize a Service dispatch or a cluster exit.

## Transferring a dedicated Edge

Use one transition per main push in
`deploy/environments/production/edge-fleet/hosts.json`. Increase the
document generation for each action. Keep the active package, manager,
machine, Node UID and boot binding from the accepted preparation. Archive
the successful source run, host inventory, `registration.json` and any
Service transfer report. The signing job checks the previous main
transition and reads the corresponding task back from the updater.
A successful build alone grants no listener authority.

1. Check `preflight` against current addresses, roles, volume owners, SSH
   routes, DNS authorities, certificate coverage and the paired receiver.
   Keep a host with DNS in the cluster until DNS ownership has been
   transferred independently. A mixed workload or unknown writer blocks
   the move. Save the original traffic control and cache lifetimes.
2. Use `withdraw` to drain and verify that discovery stopped. Publish the
   maintenance exclusion through the separate offline configuration lane
   with its own producer predecessor. Use `verify-withdrawal` to confirm
   the exclusion in the active answers and observe the alternate. Keep
   the old listener until both DNS and Alt-Svc lifetimes have elapsed.
3. Use `isolate` to hand off just the witnessed public Service bindings.
   Check the transfer result against all UIDs and the inventory. The old
   host still runs K3s at this point. Require fresh DNS receiver evidence
   on both transports and zero residual activity, including SSH and QUIC,
   before `detach`. A rejected DNS successor can leave old answers working
   while preventing a safe handoff. Inspect the selected release, consumer
   generation and probe status as well as the public responses.
4. The updater verifies the same predecessor under its ownership lock.
   It installs a K3s startup condition and records the fence. Acknowledged
   completion permits the controlled restart. Match the fence digest,
   machine and updater to a **new** boot from the independent management
   path. Check for residual runtimes, network rules, mounts and listeners.
   Keep the recoverable installation. The old cluster Node's Ready flag
   cannot prove what is running on the host.
5. Use `start-worker` with the exact staged Worker, detachment commit and
   returned fence digest. Verify the selected invocation, H2 and H3 public
   response and matched origin on the alternate. With selection still
   withdrawn, use `switch-engine` for an update or a return to a previously
   qualified build. Advance the runtime generation by one each time.
   Retain the installed manager, architecture and unit. Use the selected
   platform certificate if one was provisioned. Exercise the Worker
   upgrade and return before selecting HAProxy.
6. Use `resume-host` only with the same verified selection. Check the
   original canary control and a fresh, per-domain HTTP/3 announcement.
   Publish removal of the maintenance exclusion separately. Verify both
   authoritative servers, positive and negative answers, normal client
   selection, actual origin dispatch and usage attribution. Keep a
   recoverable predecessor through peak load and a configuration change.

### Retaining SSH recovery slots after a verified exit

Moving the public address leaves each node-pinned SSH Deployment with
its own desired replica count. On old templates an unreachable node can
cause a new Pending Pod on every eviction cycle. A missing heartbeat
cannot authorize a scale change.

After the independent host passes `resume-host` or an admitted
`verify-host`, change only `edge-fleet/cluster-ssh.json` in a fresh push.
Increment its generation and set `action` to `suspend`. Pin the exact
successful host declaration in `hostRevision`. For each staged platform
SSH Deployment on that node, record its name, UID and the SHA-256 of the
canonical JSON spec at one replica. Include the selected and former
slots. The host fence, SSH coverage, current runtime, retained Service
identities, slot ownership and exact templates must all agree. The
alternate public SSH Service must still select a ready Pod that
acknowledged the handoff, including its live EndpointSlice and ports.
If the peer changed, first obtain a fresh admitted `verify-host` receipt.

Fleet previews every write, archives the plan and rechecks the live
predecessors under the writer lock. It scales the pinned Deployments to
zero with an ownership marker. Verify the selected SSH peer, ReplicaSet
counts and absence of new Pods over an eviction interval. Old terminating
Pods may remain until the kubelet returns. Leave their records, host paths,
templates and Node identity intact. A partial operation needs a fresh
observation and a new declaration generation. Matching completed slots
are preserved.

For a cluster rollback, wait for the successful `return-cluster` and
the same Node UID to be Ready on the new boot. Submit `restore` with
that host revision and the original pins. Check each slot and the
restored projection before requesting `reattach`. This step restores
only the old slot assignments. The public Service addresses remain
withdrawn until the separate address transfer.

### Retaining recovery evidence across updates

A detached host may outlive its initial qualification and registration
artifacts. Preserve the initial cluster exit for as long as that host
can serve or roll back. On `detach` and each standalone operation the existing signer
also signs a domain-separated checkpoint. It carries the original exit,
the present operation and the small qualification files for the installed
manager and the requested package. It contains no executable, signing
key or new dispatch authority. The enrollment job checks the public key
against the API installer and the declared API issuer before using it.

The native publisher compares the signed checkpoint to the exact
registration and invocation, stores one ConfigMap per machine in the
Fleet namespace, then reads it back. A checkpoint update leaves Service
ownership unchanged. Updates require the
current main revision, a matching owner, ancestry, UID and resource version.
Include these ConfigMaps in control-plane backups. They are unnecessary
for a serving host to restart from its verified local generation.

Fleet and the signer verify the checkpoint independently. For new host
declarations use the SHA-256 of the signed `publication.json` with its
`sha256:` prefix in `publication`. Pin `revision`, `manifest` and `archive`
separately. Require the source record, successful qualification and
verified package marker before contacting an updater. For new receipts,
compare the invocation and registration digest with
`records/<commit>/fleet/result.json` and both verified markers. Historical
`run` and `attempt` references remain tied to their successful main runs,
original tag, qualification bytes and hashes. Keep this read path until
no live exit or rollback depends on it. Never combine both proof formats.

For a detached host, provision a tenantless API key with the sole scope
`fleet.host:<machine_id>:<node_updater_id>:<sender_edge_id>:<receiver_edge_id>`.
Use the verified machine, active registration and paired sender and receiver,
with canonical lowercase Edge IDs. Only the platform owner can grant it.
Keep the credential in the publisher's root-only `keys/host-api` file.
Disable a retired key through the API key lifecycle. Never copy an operator's
administrator credential into the publisher. A change to the pairing or
registration requires a fresh grant. This scope does not enroll new machines.

Before a host declaration, read back the exact updater, confirm there is
no other active registration for its node or machine, and check a known
completed operation. Verify both Edge observations and authority evidence.
A grant can request sender withdrawal or restore its original dynamic
weight-one canary only while the signed fence and listener still verify.
It cannot change a peer, update cluster software or sign commands.
An expired heartbeat or changed selection requires fresh evidence.

The command issuer must match the API, updater and host. The separate
publication key authorizes package distribution only. For a change of
issuer, first pin the exact completed fence and selection tasks, verify
the old signed checkpoint and prove that the installed manager can still
restart and restore the prior selection. Preserve all original signed
bytes. Stop before withdrawal if enrollment, the API credential, launch
trust or the recovery path is missing. Checkpoint retention grants no
new command or lease.

Before moving a paired Worker, verify a withdrawn sender, zero active
requests and connections, and expiry of cached discovery. Both explicit
and scheduled handoffs check the same receiver window. Keep the old
slot until the private Service selects the confirmed successor. A missing
Guardian response after journal sealing leaves ownership unresolved.
Read the original operation by commit and declaration digest. The older
`resumeUnsubmitted` archive applies only to pre-seal historical attempts.
Never submit a replacement based on an absent status alone.

For an already detached node, use an admitted `verify-host` while the
original evidence is still available. This also seeds retention without
a listener change. If evidence is missing or inconsistent, preserve the
current owner. Read back the operation and restore the exact authenticated
evidence from a backup before another transition. Do not regenerate
receipts or repeat a completed handoff just to populate the record.

### Updating an admitted host

Use the same Fleet declaration and package qualification for later updates.
Never repeat the cluster handoff on an independent host. Preserve the
versioned manager, gateway, fence, binding and role.

1. If a restart changed the boot or listener invocation, use `verify-host`
   for the installed generation. On an admitted host this rechecks the
   live public receiver, process identity, paired origin, original weight,
   authoritative DNS and discovery. It does not change traffic control.
2. Use `withdraw-host` with the unchanged admitted generation. Fleet checks
   the exact preceding admission or admitted verification, observed owner
   and current main head. It captures the longest affected DNS lifetime,
   requests one drain and checks that this invocation stopped advertising.
   Publish the maintenance exclusion separately. An already excluded
   receiver must prove both authoritative DNS paths omit it even while
   admitted. Use the maximum DNS lifetime in that case and retain the
   original maintenance hold. Keep the listener running.
3. With the exclusion effective, use `verify-host` to observe both DNS
   authorities, the drained listener and its alternate. The receipt records
   fresh DNS and HTTP/3 expiry times. Without a verified pre-drain TTL,
   the observation covers the maximum supported TTL. Inspect both deadlines
   before staging. A prior cluster exit cannot supply deadlines after admission.
   A withdrawn node still reports heartbeats and passive network samples.
   The API skips the additional TLS probes normally triggered by those
   samples. The signed handoff and listener checks still run.

   The standalone proxy asks clients to retire persistent connections.
   HTTP/1.1 uses [connection close](https://www.rfc-editor.org/rfc/rfc9112.html#section-9.6)
   for the next exchange. [HTTP/2](https://www.rfc-editor.org/rfc/rfc9113.html#section-6.8)
   and [HTTP/3](https://www.rfc-editor.org/rfc/rfc9114.html#section-5.2)
   use an advisory GOAWAY as traffic continues. The
   first notification deliberately leaves room for racing requests. It
   never closes the listener, resets a stream, or retries a POST. Resume
   restores reuse on new connections. Notifications already sent cannot
   be withdrawn. An unconfirmed setting is retried on the next sync.

   A streaming request or a client ignoring the notification can remain
   active. Wait for the actual counts. Neither the local setting nor time
   spent out of DNS is evidence that a host can be replaced.

4. Once both leases have expired and clients have drained, use
   `switch-engine` for the next generation. Another switch or rollback
   while still withdrawn retains those deadlines and checks fresh activity.
   If a verified listener is still draining with nonzero activity, the
   coordinator may take up to two additional signed observations in the
   same window. This covers a peer sweep in progress. An identity change,
   invalid count, lost task, missing time reserve or continued activity
   stops the switch. Only observation repeats, never staging or activation.
   Use `resume-host` only for the proven selection. Remove maintenance in
   its own declaration and check normal selection and dispatch again.

### Rejoining a serving publication

Both standalone engines terminate public TLS directly. Their route and
certificate probes use the installed socket, system roots and exact host
identity. The PROXY preamble and trusted proxy ranges apply only to a
cluster Caddy listener. An incomplete serving observation logs the stage,
publication fence, failed route and TLS counts, and acknowledged negative
reports. These counts do not change serving state.

During a global pool expansion, check the public record on both
authorities over UDP and TCP. Compare the retained and pending stages of
a captured decision and match their observation IDs to the serving and
retained sweep logs. A new address cannot supply quorum before activation.
If neither publication has quorum and the shared paths are split between
two exact live releases, the retained sweep rechecks lagging paths within
its original deadline. Paths also used by a record outside this split keep
their original schedule. A later exact observation can complete a pending
record only after the assignment recheck. Missing or stale evidence,
changed authority or a still split pool cannot promote a publication or
extend an existing lease.

During a withdrawal, compare the larger pool with the surviving addresses
in the smaller one. Compare unchanged declarations intact, even when an
address is no longer eligible. Each surviving endpoint must keep its
identity, path requirements and weight. The record must keep the same
owner, health quorum, failure domains and traffic constraints. A swap
fails this comparison. Use the successor's own selector and live proof
set when the old record cannot answer. A removed endpoint contributes
no evidence to that answer. An incomplete publication cannot replace
the durable checkpoint or renew its expiry. Verify the selected listener
and actual public answers separately before handing off the Edge.

A confirmed host can request a shadow observation when it has no serving
assignment. The API verifies the registered boot, invocation and updater
receipt and returns the complete route and TLS pair. The shadow credential
can only report staging for that release. The host checks the signed
projection, route index and TLS readiness policy. It keeps the serving cache,
cursor and last known good evidence separate. A partial or changing serving
assignment fails the observation. Gray and full each require a fresh check
of the applied group bundle, durable cache and the actual listener.

When a maintenance removal is waiting for reader capability, compare the
active producer, last verified full and latest gray before changing policy.
If the selected receiver supports shadow observation, check both staged
records for that receiver and the exact shadow. If maintenance must be
restored before an upgrade, `edge_maintenance_recovery` in the normal offline
lane is limited to the immediate successor of that full's producer. Pin the
pending policy, current verified full and evidence hash with `baseline_mode`
set to `declared`. Reissue the verified DNS source with only a fresh generation.

The original full can remain in place. If a gray failed, wait for the producer
to roll back to that exact artifact at the next full fence and for the rollback
to earn its own verified LKG. The removal must still match its original
activation. The store checks the single failed gray, signed candidate, rollback
message and both full releases again when inheriting hosted reservations.
A newer gray at activation, changed custody, different hold, stale evidence
or additional producer prevents recovery. Confirm a new full with the original
membership before proceeding with maintenance.

### Recovering an interrupted transition

* After a failed `detach`, first read the updater's task history and the
  actual boot. A new declaration of the same detachment is supported only
  when the preceding isolated state is intact. The verifier walks back
  to the original isolation receipt. Each interrupted declaration must
  match a completed maintenance window and at most one inspection in
  the same ordered updater history. Missing evidence, an unknown operation or a fence write blocks
  this path. Resolve the first failed prerequisite before proceeding.
* A release can turn over between reading the DNS inventory and either
  backend checkpoint. Fleet rechecks the selected addresses, Pods and
  assignments after the last checkpoint. A 503 during these reads, a
  changing assignment or a pending heartbeat discards the whole sample.
  The shared deadline reserves time for later handoff operations. No
  write or earlier stage is retried by the DNS reader.
* Before opening a `switch-engine` window, Fleet waits for a newer,
  different global gray to promote or roll back. This preflight has at
  most nine reads of the maintenance state and 330 seconds of scheduled
  waits. A rollback of the same artifact still needs serving evidence for
  the new full release. Only a matching, suspended maintenance declaration
  with `not_evaluated` evidence can wait for that proof. A different
  identity, address, drain state or hold stops the operation.
  The updater window starts separately. Fleet checks exclusion again
  before staging, rechecks it with every DNS snapshot and requires an
  immediate proof after inspecting the listener. Insufficient time or
  missing proof at handoff leaves the current selection intact. Read
  back the latest committed owner before issuing another declaration.
* If staging succeeded and handoff has not begun, check the task history
  and the running invocation against the last committed selection. Submit
  `verify-host` for that live revision and generation. After a successful
  observation, a fresh `switch-engine` can select the staged target.
  Existing generation contents must verify against the exact new request.
* After a handoff loses its public confirmation, read the current
  transaction and process identity. Use `verify-host` for a matching
  selection. Use `restore-host` with the live transaction and observation
  for an unconfirmed or stopped handoff. Check public service again on
  the recovered version. A confirmed change requires a new generation
  to return to the older package.
* For a cluster return, require an unassigned or restored, inactive host
  with proven free ports. Use `return-cluster` to request the restart.
  Confirm the original cluster and all retained Services before
  `reattach`. Verify actual address ownership and traffic independently.
  Do not replay a drain, an admission or an uncertain fence write.
