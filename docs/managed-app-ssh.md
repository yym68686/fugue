# Managed application SSH

Status: API, schema, SSH controller, independent keyrings, and a restricted
runtime are deployed through CI. Three synthetic applications have separate
managed identities and public bindings. Native SSH, forced PTY, SCP/SFTP,
forwarding isolation, current-key revocation, actual VS Code Remote SSH,
candidate promotion, and reviewed rollback passed production canary acceptance.
Both Argus endpoints now serve their separately prepared managed identities
after explicit user approval. Their source, images, startup commands, original
Pods, and container IDs remain unchanged. This Mac's two matching trust records
were backed up and updated after all four public fronts matched the reviewed
keys. Four independent fronts now serve the managed bindings with verified
instance-bound ACKs and public session evidence. A newly created synthetic app's
port was added automatically to all four ingress Services. A retained old
backend refused new connections, preserved an existing session, and retired
only after it closed. See `argus-managed-ssh-migration-review.md` for the identity
cutover and `managed-ssh-front-rollout.md` for ingress and retirement evidence.

## Outcome

Fugue owns application SSH identity, authorization, serving configuration, and
session execution independently of application images and releases. Existing
applications must not need source changes or image rebuilds to migrate.
Migration uses the independent managed server and does not depend on application
OpenSSH configuration.

This extends the scope of `native-app-ssh-plan.md`: the managed implementation
terminates standard SSH in a Fugue component and uses an explicitly authorized
runtime execution adapter. A client-side HTTP or WebSocket terminal is not a
substitute for standard SSH protocol support.

## Invariants

- One stable identity belongs to one tenant and logical application, not to a
  Pod, container, node, image, public port, or release.
- Normal reconciliation, rollout, migration, disable/enable, and rollback do
  not regenerate keys. Missing or corrupt existing key material is an error.
- Concurrent identity creation selects one durable identity. Keys already
  present in application images are never automatically adopted.
- Private keys do not appear in ordinary API responses, logs, diagnostic
  bundles, route artifacts, or source control. Their protected storage and
  backup policy are independent of executable releases.
- Intent, admission policy, immutable signed artifacts, observations, and
  executable components remain separate. Private material is referenced by
  artifacts, never embedded in publicly readable routing state.
- A failed candidate preserves the previous positive serving configuration.
  Expired or revoked authorization is not extended by LKG fallback.
- Existing applications and SSH routes are not silently switched to new host
  identities. Activation requires verified candidate evidence and an explicit
  migration operation with a recorded trust transition.
- SSH readiness is evidence with a scope and timestamp, not an inference from
  port allocation. Server readiness does not assert that every client trusts
  the server or possesses a valid user key.
- Operations never match a particular project, hostname, app name, or incident
  fixture. Compatibility depends on explicit runtime capabilities and schema.

## Phase 1: managed identity and evidence

- [x] Define the identity, observation, migration, and public trust contracts.
- [x] Implement durable, encrypted, independently recoverable host identities.
      All four prepared records and ownership anchors passed an isolated restore
      using the separately retained keyring; both affected public identities
      matched their authenticated inventory after recovery.
- [x] Verify idempotency, concurrent creation, corruption handling, and tenant
      isolation for persistent storage implementations.
- [x] Add a read-only, bounded SSH handshake probe for a selected expected host
      identity. It verifies possession during key exchange and stops before
      user authentication. Inventory across all supported algorithms remains
      part of observation integration.
- [x] Report route configuration, host identity, observation freshness, and
      client trust separately; preserve the deprecated legacy readiness alias.
- [x] Serve the managed identity independently of existing application sshd,
      preserving application image, command, environment, and data.
- [x] Add candidate validation and activation with retained serving state;
      avoid app restarts for access changes where the runtime supports it.
- [x] Expose authenticated fingerprints and a reviewable client trust update.
      Do not disable strict host checking or overwrite unrelated host entries.
- [x] Synchronize API consumers, CLI diagnostics, and generated web contracts.
- [x] Pass targeted tests, generated contract checks, and repository tests.
- [x] Validate migration, reload, rollback, and active-session behavior in an
      isolated environment using synthetic applications.
- [x] Review a concrete production migration with impact and rollback evidence.
- [x] Execute the approved normal release and migration path and verify the
      affected endpoints without changes to application source or images.

## Phase 2: platform-managed sessions

- [x] Define and validate the managed SSH service/runtime executor boundary.
- [x] Implement standard SSH authentication and bind each connection to its
      tenant, application identity, authorized user, and exact workload target.
- [x] Implement interactive PTY, resize, stdin/stdout/stderr, exit status,
      cancellation, signal delivery, and bounded resource consumption.
- [x] Implement SFTP and modern native SCP in the target filesystem, without
      relying on an application-provided SSH daemon. Legacy SCP remains a limit.
- [x] Implement explicitly authorized forwarding needed by supported clients;
      prevent access to other tenants, node management, and cluster credentials.
- [x] Ensure helper/runtime compatibility is explicit and generic. Unsupported
      images must report precise limitations rather than falsely claim success.
- [x] Reconcile signed serving configuration and authorization separately from
      the SSH component executable; retain verified state on failed updates.
- [x] Implement revocation, authorization expiry, session limits, and audit
      records without exposing command output or secrets by default.
- [x] Ship deployment manifests, narrow runtime permissions, health checks,
      metrics, and component release integration.
- [x] Verify native OpenSSH, file transfer, and the promised remote development
      client workflows with synthetic workloads.
- [x] Verify tenant isolation, authorization races, restart/recovery, partial
      rollout, bad configuration, missing identity, and rollback behavior.
- [x] Canary the platform-owned serving path before migrating existing routes;
      drain established connections rather than claim seamless process recovery.
- [x] Complete reviewed production migration, trust enrollment, and runbook.

## Evidence and release boundaries

The reported incident establishes an identity mismatch and image-shared host
keys. It does not establish the complete historical sequence of earlier key
replacement. Current defects and acceptance tests must be grounded in observed
behavior rather than an invented historical sequence.

The compatibility path may use an existing globally included SSH configuration
file. Configuration rendering must verify the effective host-key list and must
not silently leave image-baked keys active. Secret propagation and successful
server reload require independent observations; changing a Secret is not proof
of either. Adding a mount or modifying a Pod template can require a workload
rollout and is not automatically a zero-disruption operation.

Changing the public host identity may require one reviewed client trust
transition. No attempt will be made to manufacture the old private key from a
saved public key or to preserve a known shared key as the managed identity.

All production component releases follow `AGENTS.md` and the declarative CI
pipeline. Local implementation and test success do not authorize manual live
patches, workload restarts, or client trust edits.

## Implemented identity foundation

`GET /v1/apps/{id}/ssh/identity` reads prepared public identity metadata.
`POST /v1/apps/{id}/ssh/identity` explicitly prepares one identity, idempotently,
without creating routes, changing app specs, or scheduling deployments. The CLI
exposes these as `fugue app ssh identity show` and `identity prepare`. Preparation
does not imply activation, observed readiness, or client trust.

The identity uses Ed25519. Private seed material is encrypted with AES-256-GCM;
associated data binds the ciphertext to all public identity metadata and its
storage encryption key identifier. Public API responses exclude ciphertext and
encryption key details. Corruption and unavailable encryption keys fail closed.

PostgreSQL stores identities in the independently migrated
`fugue_app_ssh_identities` table and retains public ownership in
`fugue_app_ssh_identity_anchors`. A missing encrypted row with an existing
ownership record requires restoration and cannot trigger key regeneration.
The schema migration is additive and does not cascade identity deletion from
compute deletion. Losing both ownership and encrypted records requires
recovery from the independent backup.
Retained records are inaccessible through app APIs after compute deletion.
The explicit retention policy keeps encrypted identities, ownership anchors,
and backup keys until separately reviewed decommission; see
`managed-ssh-identity-maintenance.md`. No background destruction is enabled.

Configure `FUGUE_SSH_IDENTITY_KEYRING_FILE` with a protected JSON file readable
only by its owner. It has schema `fugue.ssh-identity-keyring/v1`, an
`active_key_id`, and a `keys` map of key identifier to base64-encoded 32-byte
random encryption key. No development fallback or release-signing key reuse is
allowed. The file is reread for private operations, so restoring configuration
does not require changing or restarting API code. Back up the encrypted identity
records and the encryption keyring independently. Safe storage-key rewrapping
is available through the independent, exact-plan maintenance CLI and CI lane.

Validation completed for this foundation: encryption roundtrip and metadata
tampering, missing keys, stable identity under encryption-key rotation,
unchanged workload state, tenant isolation, corruption/restoration,
PostgreSQL concurrent preparation and
independent schema retry, API scope checks, CLI method selection, and bounded
SSH key-exchange probing without user authentication. Tests use synthetic
workloads and a disposable loopback PostgreSQL database.

The backend `make test` suite passed after the initial foundation. Subsequent
ownership-record changes passed focused PostgreSQL integration, race detection,
and generated contract checks. The frontend OpenAPI snapshot and generated
types are synchronized. Its full `contract:check` currently reaches
TypeScript errors in pre-existing source archives under
`docs/investigations/2026-10-11-server-feature-audit/historical`; no source archive
or compiler exclusion was changed for this work. A separate typecheck excluding
those historical files in memory passed, without changing `tsconfig.json`.

## Remaining migration design constraint

An existing included SSH configuration file is a compatibility entry point,
not proof that its ownership is independent from application reconciliation.
Before using it, verify that current and rollback renderers cannot overwrite
the managed host-key configuration or delete referenced key material. Adding
keys to an app-owned Secret without addressing that ownership would violate
the release-independence invariant. A separate serving component avoids this
coupling, but must have a verified runtime executor before public cutover.

## Observation and client trust

`POST /v1/apps/{id}/ssh/identity/observe` probes only the server-allocated public
endpoint, with an identity-ID precondition, a five-second deadline, concurrency
limits, and no user authentication. Results are recorded independently of
serving intent. The observation names its observer, target, identity, route
digest, result, and expiry. It represents that observer's path, not every edge
replica. A later failure replaces older positive evidence for readiness.

`identity_verified` requires fresh matching host identity evidence.
`route_configured` states separately that a route is publishable. The deprecated
`ready` field preserves its legacy routing meaning for already installed CLI
versions; changing it to require new identity metadata prevented those clients
from invoking SSH even when the existing route was unchanged. New clients use
the explicit route and identity fields. The native SSH client continues its own
host and user authentication, including strict known-hosts checks.

`fugue app ssh identity observe <app>` records evidence. `identity trust-plan`
requires a fresh verified observation, compares the identity with the selected
local known-hosts file, and displays matching line numbers, old fingerprints,
and a proposed entry. It does not edit the file, silently accept a new key, or
disable strict host checking.

## Managed execution implementation

`cmd/fugue-managed-ssh` runs a platform-owned SSH server outside the application.
Its signed serving artifact and host identity are separately mounted. Candidate
validation, monotonic generations, persisted verified state, explicit key
expiry, and revocation are independent of its binary. Invalid candidates retain
the prior state. Authorization expiry still closes sessions; retaining a config
does not extend grants. Revocation of an existing grant does not require a
successful application runtime probe. Shutdown stops acceptance and drains
existing connections for a bounded window before cancellation.

The Kubernetes executor binds tenant and app labels, namespace, Pod name and
UID, container name and container ID before and after opening the execution
transport. Runtime credentials have named-Pod `get` and `pods/exec` permission
only. Host namespaces and privileged containers are rejected. The current
adapter requires Linux, a compatible static helper architecture, the configured
account login shell, a POSIX bootstrap shell, basic bootstrap utilities, and a
writable executable temporary directory.
It runs as the target container's current user; changing to another Unix user is
not silently emulated.

The bootstrap shell only stages the helper. The helper resolves the bound
account's login shell and home from the target container's account database;
both SSH `exec` and `shell` requests use that shell. A `shell` request supplies
the normal login `argv[0]`. `HOME`, `USER`, `LOGNAME`, and `SHELL` reflect that
account rather than inherited container defaults or client environment values.
Missing, ambiguous, substituted, or unusable account metadata fails closed.
Only an explicitly empty account shell uses the conventional `/bin/sh` default.

The platform helper is streamed into a private temporary directory, checked
against its digest, executed for a session, and removed after normal completion.
It is never put in an application image or used to replace PID 1. Its framed
protocol carries stdin, stdout, stderr, EOF, terminal resize, and signals, with
bounded frames and input acknowledgement so blocked stdin cannot suppress a
signal. SFTP runs in the target filesystem. TCP forwarding is restricted by
explicit loopback port or port-range policy and originates in the target
container network namespace. The supplied process executor is for that helper;
it is not used to run tenant commands in the platform server process.

The deployment renderer emits a separate candidate Deployment, Service,
ServiceAccount, named-target Role/RoleBinding, and restricted NetworkPolicy.
Host keys, signed config, trust roots, and persisted serving/audit state are
separate inputs. Its single-instance Deployment is a candidate slot, not an
in-place zero-downtime upgrade mechanism: a second independently validated slot,
route activation, and old-session draining must be completed before production
rollout. Application Deployments are not emitted or edited by this renderer.

### Session establishment and optional node-side execution

The default adapter prepares one bound helper stream per SSH channel: two
exact Pod reads and one logical `pods/exec` upgrade on the successful path.
Capabilities and user dispatch share that stream. One bounded, jittered retry
is available only for transient preparation failures, before the user command
has been sent. Audit events distinguish admission and execution failure.
`/healthz` remains lightweight; `/readyz` limits expensive verification to one
at a time and can reuse recent evidence without advancing its observation or
expiry timestamps.

The opt-in `fugue-ssh-node` transport uses a private TLS 1.3 endpoint with
mutual authentication. A platform-owned policy pins one gateway leaf
certificate to one exact target and an expiry. A fresh, named Pod read is
required to open a channel; the node then checks containerd metadata and
opens the local CRI stream by full container ID. The node cannot forward
arbitrary CRI requests, and the gateway has no Kubernetes token or
`pods/exec` permission in this mode. No Kubernetes API request is required to
carry bytes on an established channel. Revoked or expired user grants are
still enforced by the SSH gateway; revoked or expired node bindings end the
corresponding node stream. A node/container failure is not masked or migrated.

Production activation is a separate release decision. A node needs a
platform-owned executor service, local containerd socket, a private listener
reachable only from managed SSH, and a scoped Pod-read credential. Treat the
service and its socket as part of the trusted node, not as a tenant deployment.
Provision the private CA, server certificate with the exact DNS SAN, and
per-target client leaf; pin that leaf and exact Pod/container identity in the
node policy. Do not commit private keys. The gateway slot's namespaced TLS
Secret contains `ca.pem`, `tls.crt`, and `tls.key`. The optional
`node_executors` runtime declarations bind `target`, `node`, literal private
`address` (including port), `tls_identity`, and `tls_secret`. An enrolled
workload with a different container incarnation requires fresh enrollment;
it cannot fall back to Kubernetes exec. For credential rotation, overlap the
two exact leaf bindings through drain, and remove the old one only when
intended. Never enroll wildcard targets or use the general cluster CA as an
execution authority.

The runtime publisher checks live Pod UID, container ID, tenant/app and node
before modifying any resources. It requires a Ready Linux containerd node and
valid, distinct gateway client certificates in the named TLS Secrets. This
check does not deploy the node service, renew credentials, or prove that a
gateway can reach the agent. Stage the platform-owned listener and credential
rotation first. A private address on a worker does not by itself establish
either reachability or network isolation from the gateway Pod.

For platform-managed K3s enrollment, use the reserved
`unix:/run/fugue/node-transport/exec.sock` address and the separately verified
`local_node_releases` image. The controller stages a node-affined gateway and
agent. Only the agent sees the K3s CRI socket and the named-Pod read token.
Its network namespace is used to reach the CRI server's loopback stream;
neither a Service nor a TCP listener exposes the agent. The gateway mounts
only its own socket directory read-only and has no Kubernetes token or network
egress. A slot-specific CA stays in controller-owned issuer state, the
controller renews short-lived leaf certificates on the slot's pinned public
keys, and the agent's binding deadline is capped by the signed serving
artifact. Asynchronous Secret projection cannot change which key is
authorized. Replace a CA or private key with an independently staged
successor slot; a lost issuer Secret cannot silently replace the slot's CA.

Publish the new exact enrollment without `activate_slot` first. This may
create credentials and a candidate but does not let it obtain evidence used
for public activation. Test its actual SSH execution in place. Then publish
the exact observed candidate ID as `activate_slot` in a successor runtime
generation. The publisher verifies the candidate's live image, placement
and credential, and the controller repeats runtime verification before
selection. Stage a new enrollment on Pod replacement rather than altering a
running slot's target. Stop a retiring agent only after its gateway has
drained and stopped.

The agent binding and gateway authorization are projected independently.
Refresh both ahead of expiry, including when a staged local slot intentionally
has no activation evidence. A local candidate needs a full projection window
plus one sweep of unexpired authorization before automatic promotion. Renewal
does not extend the grant lifetime or relax exact workload verification.

Use only the declarative release lane: artifact receipt with 60-second API
outage continuity, compatible SSH controller release, independent enrollment
and candidate verification, then route activation and drain. Treat publication
of a direct enrollment for an already active binding as a cutover request:
the controller can select a verified successor automatically. Verify the
active route and actual SSH dispatch through the node agent after publication;
a successful Actions run or a Ready Pod does not prove cutover. In
isolation, `TestNodeSSHIsolatedContainerd` runs native SSH against a real
containerd target, denies a new exec while API reads are unavailable, sends
bidirectional heartbeats for 60 seconds, and checks that user revocation
still terminates the stream during the outage.

## Isolated acceptance evidence

The managed implementation passed race tests for authentication, rejected config
and identity changes, generation replay, persisted restart recovery, audit
failure, command exit codes, terminal resize, signals, active-session revocation,
forward authorization and revocation, and bounded runtime framing.

The opt-in `TestManagedSSHIsolatedKubernetes` runs against an explicit loopback
kind cluster whose context name must start with `kind-fugue-ssh-`. Its fixture is
an unchanged Alpine container without `sshd`, and it verifies:

- Execution in the target filesystem/user, real PTY size, and SFTP transfer.
- Native OpenSSH plus default native SCP upload/download using strict host-key
  checking and temporary synthetic credentials.
- Forwarding to a workload-local test service.
- A scoped ServiceAccount that cannot read another Pod or list Secrets.
- Unchanged Pod UID, container ID, image, and zero application restarts.
- No abandoned completed helper binary after sessions finish.

The native SCP test covers the modern SFTP transport; legacy `scp -O` is not
supported. Subsequent acceptance recorded below verifies actual VS Code Remote
SSH, abnormal-client cleanup, workload restart identity continuity, cross-edge
migration, and production canary/rollback. It does not promise live-session
survival after loss of the workload process or node.

The integration test intentionally requires `FUGUE_SSH_TEST_KUBECONFIG` and
`FUGUE_SSH_TEST_HELPER`; it never uses the default Kubernetes context. Static
helper and managed-server binaries have also been cross-compiled for Linux.

## Working checkout and release work still required

Implementation moved from an older local branch into the isolated
`fugue-managed-ssh` checkout based on `origin/main` at
`6daf35ea` after incorporating current main changes. Work before the latest
refresh is retained in stash `74e6315dfb80df202b8b1a5ba2c8e761effafaf1`; the
prior refresh is retained in stash `f35cae77ee783ad4ef9e05f9f09d221e33f9e1b1`; the
initial transfer is also retained in stash
`0f8d4866d47dc2c20e55712a9908725ac7015f42`. Initial code was pushed as
`46be3447`; `54a5cd76` enrolled independent keyring recovery and `8b938942`
fixed the bounded prepush scheduling failure and retried component deployment.

Before production release, enroll exact production edge consumers and tokens,
complete signing/identity key provisioning and backup, enforce network isolation,
finish image/release registry integration, and the production
rollback/monitoring runbook. Do not deploy the candidate controller as if these
remaining serving and release operations were already complete.

## Latest verification checkpoint

On the rebased checkout, the full `make test` command completed successfully,
including generated OpenAPI drift checks, all Go packages, static Caddy race
tests, and the Windows CLI cross-build. The SFTP dependency is v1.13.11, which
bounds extended-attribute preallocation; its required crypto dependency updates
are reflected in both root and static-Caddy module metadata. The static Caddy
source patch pins were not changed.

The isolated Kubernetes acceptance test also passed under the named-Pod-only
ServiceAccount, including native SSH/SCP and unchanged application execution.
PostgreSQL identity and observation roundtrips passed with race detection.
Focused tests verify that revocation still applies when runtime validation is
unavailable and that a bad candidate preserves prior serving state.

The frontend was regenerated from this checkout using
`FUGUE_OPENAPI_SOURCE=/Users/yanyuming/Downloads/GitHub/fugue-managed-ssh/openapi/openapi.yaml`.
Its snapshot/generation checks passed. Full TypeScript validation remains
blocked only by the historical source archives described earlier; an in-memory
exclusion check passed without editing the compiler configuration.

## Independent intent and candidate controller

`GET` and `PUT /v1/apps/{id}/ssh/managed` expose independent intent. Updates
require the exact prior generation; initial creation requires generation zero.
The API accepts existing tenant key IDs, a prepared identity ID, an explicit
application container, runtime user and directory, capability policy, and
bounded connection/channel limits. It does not edit the application spec,
allocate or switch a public route, or update client trust. The CLI provides
`app ssh managed show` and `managed apply --file ... --expected-generation ...`.

Intent, control state, and immutable signed artifacts have separate PostgreSQL
tables, outside the general application state writer. Publication checks both the intent
generation and control revision. Reusing an artifact generation with different
contents fails without changing the previous state. Identity replacement and
cross-tenant publication fail. The controller persists artifacts before applying
them to runtime resources.

`cmd/fugue-ssh-control` periodically reconciles configured intents. It reads
independent runtime and signing configuration files on reconciliation. It
compiles five-minute grants from the current key inventory, with no fallback
to the public keys copied into an old application spec. Deleted keys are omitted;
disabled intent emits no grants. A failed target lookup does not prevent
publishing revocation to an existing slot. Serving processes recheck loaded
authorization promptly; controller delivery additionally depends on the
reconciliation loop and Kubernetes Secret projection. The tested 100 ms server
revocation interval is not a claim about end-to-end control-plane propagation.
An unavailable control plane cannot extend grants beyond their signed expiry.

Target discovery uses the current application Service selector and positively
ready EndpointSlices owned by that Service UID. It verifies the endpoint's Pod
UID, tenant/app labels, Pod readiness, and the explicitly selected container ID.
It retains the previous selected replica while it remains a valid endpoint.
Host namespaces and privileged targets fail validation. Sidecars are never
selected by guessing a container name.

The Kubernetes publication adapter requires a dedicated namespace labeled
`fugue.pro/managed-ssh-control=true`. Each immutable executable/target combination
gets its own slot. Secrets, persistent LKG/audit state, narrow named-Pod roles,
and network policy precede the candidate Deployment. Application ownership labels
are deliberately absent from these resources, so application cleanup cannot
adopt them. SSA never forces another field manager's ownership, and existing
resources must carry the exact SSH slot and tenant labels. Identity Secrets are
immutable; artifact updates fence stale generations using resource versions.

Candidate observation binds the loaded digest, serving Pod UID, exact target
Pod/container, a fresh runtime capability probe, and actual SSH key exchanges
through both the Pod address and its Service. Real-cluster testing reproduced
the gap between Pod readiness and Service propagation; a Pod-only handshake is
therefore insufficient to admit traffic. Initial public promotion requires
explicit reviewed preconditions. Later verified candidates for an already
activated identity can promote automatically, unless a rollback hold is set.
Do not start this controller in production until exact edge enrollment,
network-policy enforcement, and release integration have passed acceptance.

## Additional verification and production findings

Focused race tests cover independent file and PostgreSQL intent CAS, tenant
isolation, immutable artifact history, failed activation, generation replay,
revocation during target-discovery failure, guarded Kubernetes Secret updates,
and preservation of application specs. The CLI requires an explicit generation
and preserves the reviewed JSON spec. Frontend generated types are synchronized.
The complete backend `make test` passed again after these additions. An initial
run hit the unchanged node-journal fixture's ten-second timeout; that fixture
passed in isolation, and the subsequent full suite passed. Full frontend
`contract:check` still reports the historical archive errors; a current-source
typecheck excluding that archive only in memory passed.

The edge SSH proxy now prepares new listeners before committing a route set.
A target change updates the existing listener, preserving established streams;
new connections use the new target. An occupied new port or a duplicate public
port rejects the candidate without disturbing prior listeners. Loopback tests
verify both old and new connections during the switch. Edge persistence failure,
loaded-route acknowledgement, and safe binary handoff still require acceptance.

Public endpoint reservation now has an independent persistent binding. Preparing
a binding preserves the reviewed legacy hostname/port and route digest, or
allocates a separate address for a new managed endpoint without enabling app SSH.
Application spec changes and legacy disable cannot destroy that reservation.
The PostgreSQL migration installs a bounded port-reservation guard that rejects
an older writer stealing a managed port or rotating its owner through the legacy
table. New native and managed allocators share the same transaction-scoped lock.
Concurrent mixed allocation is covered on PostgreSQL.

`managed/status`, `managed/binding`, `managed/activate`, and `managed/rollback`
expose review and mutation as distinct authenticated API operations. The CLI
submits reviewed request files without inventing preconditions or changing
client trust. Activation requires exact control revision, intent generation,
artifact digest, fingerprint, binding, and legacy route digest. The transaction
rechecks current intent and tenant authorization. Failed or stale requests cannot
publish a route. New native SSH mutations reject a managed binding.

Production public activation requires PostgreSQL. A separate
`fugue_managed_ssh_routes` record and immutable route history commit atomically
with serving state. The legacy endpoint table is a guarded compatibility
projection for older API readers, not the owner of serving configuration.
Triggers preserve the managed target and fingerprint across old application
updates, disable operations, and live-resource cleanup. Tests exercise old SQL
writes and the unchanged legacy bundle producer after activation. Public port
allocation and route projection remain independent from the application spec.

Rollback selects a retained, freshly verified slot and revalidates current
authorization; it does not restore revoked keys or expired grants. It retains
the same host identity and places automatic promotion on hold. A new candidate
can still be prepared, but explicit activation is needed to clear the hold.
PostgreSQL tests verify two activations, retained old slots, rejected revoked-key
rollback, successful reviewed rollback, and complete transactional route history.

`TestCandidatePublicationIsolatedKubernetes` additionally runs the real
Kubernetes publication adapter against a disposable kind cluster with the
managed SSH image pinned by its local manifest digest. It verifies idempotent
SSA publication, Secret projection, candidate startup under named-Pod RBAC,
Pod and Service handshakes, execution in the unchanged target filesystem,
authorization hot-reload, and zero application restarts or spec edits. The
separate native SSH/SCP/PTY/SFTP integration also passed on the refreshed helper.
Kind's default CNI does not prove NetworkPolicy enforcement; deny-path network
tests must run with an enforcing CNI before production acceptance.

The subsequent Calico v3.33.0 acceptance run enabled an enforcing CNI in a
task-owned kind cluster. Its network tests require positive controls first,
then verify that another namespace cannot reach SSH or health, the edge front
cannot reach controller health, and the managed server cannot connect to an
arbitrary tenant endpoint. The allowed API path, runtime helper execution,
revocation, and retirement are tested in the same run. The upstream Calico
manifest is content-hash pinned by the CI verifier; its Pod CIDR is explicitly
set to avoid the local Docker network. This verifies the rendered Kubernetes
policy semantics; production CNI admission still requires a production canary.

Read-only production checks confirmed the affected workload remains on its
original Pod UID and image, with zero container restarts. Its selected business
container supports the helper prerequisites, runs as root on x86_64, has writable
temporary storage, and uses `/workspace`. No helper was installed, no file was
changed, and no application process was restarted by this preflight.

The live SSH front consists of two DaemonSets with one German and two US replicas.
They are absent from the current declarative component registry, although their
binary is included in `Dockerfile.edge`. Building a new edge image therefore
does not establish that the live SSH fronts update. Add explicit release lanes
and verify session draining before upgrading these host-network listeners.

## Route publication verification checkpoint

After refreshing the backend checkout to `origin/main` at `779eb55f`, the full
`make test` suite passed with these route changes, including contract generation,
all Go packages, static-Caddy verification, and Windows CLI cross-compilation.
The real PostgreSQL integration passed activation/rollback, transactional audit,
old-producer projection, independent port reservation, and stale authorization
checks. Real candidate publication and native SSH/SCP acceptance passed in the
task-owned kind cluster; that cluster and the disposable PostgreSQL container
were removed after verification. No production resources were created or changed.

Frontend OpenAPI snapshots/types were regenerated from the refreshed backend.
Current application sources passed typechecking with the historical archive
excluded only in memory. The full frontend contract check still fails on the
pre-existing archive; no compiler configuration or archived source was altered.

## Edge acknowledgement and safe slot retirement

The SSH front now prepares all new listeners, atomically writes and fsyncs its
route cache, and only then commits the new listener targets. Failed persistence
retains existing listener targets and emits no successful acknowledgement.
An instance UID supplied through the Pod downward API is required for ACKs.
`POST /v1/edge/ssh/ack` requires the exact node-scoped token, not just membership
in the same edge group. The API checks the current authorized route-set digest
and version, then stores bounded evidence separately from serving intent.
Replayed timestamps cannot refresh old evidence. Front status exposes loaded
digest and ACK freshness separately from route synchronization.

ACKs include established connections grouped by their original target. Counts
start synchronously at acceptance, before dispatch to the connection goroutine;
an older stream is not misattributed to the new target after route activation.
These records are runtime observations, not permission to publish configuration.
The control plane derives the exact expected instances from declared edge Pod
selectors and node identity; absence or ambiguity prevents retirement. It also
probes each declared edge public address against the expected SSH host key,
requiring that address to belong to the declared Kubernetes node.

Retirement requires a fresh verified active slot, matching ACKs from every
declared consumer after activation, no old-target edge connections, and an
explicit rollback retention interval of at least one hour (default 24 hours).
It first publishes a signed draining configuration to the old SSH server.
Draining refuses new transports but retains existing authenticated sessions.
Only observed zero connections and the exact draining digest permit a
resource-version-fenced scale to zero. Pod disappearance is verified separately.
Subsequent reconciliation does not reset replicas to one. Secrets, roles, PVCs,
LKG, audit files, and retired metadata are retained; no storage destruction is
performed. Retiring slots cannot be selected for direct rollback, and reuse
requires a new signed generation plus candidate validation.

Unit/race tests cover failed route persistence, exact node identity, expired and
replayed ACKs, wrong route/instance, retained old streams, zero-connection drain,
and retirement metadata preservation. PostgreSQL integration verifies ACK and
retirement roundtrips. The real candidate-publication test now also hot-loads a
draining artifact, scales the candidate down, verifies Pod disappearance, and
checks that later SSA reconciliation does not restart it or modify the workload.
That isolated test passed, including the stricter Service EndpointSlice ownership
check. Secret projection took approximately one minute during this run; it is
not represented as instantaneous revocation or instantaneous retirement.

## Independent keyring recovery lane

The existing `ci.yml` entrypoint has a separate `managed_ssh_keyrings` job that
does not depend on code compilation or deployment. It is inert until an explicit
`deploy/environments/production/managed-ssh/keys.json` declaration exists.
The declaration contains generation/predecessor digests and Secret references,
never private material. Material is read from the independently retained
`FUGUE_MANAGED_SSH_KEYRINGS_JSON` CI secret and must match those digests.
Encryption and signing keys cannot reuse material. Updates retain old keys,
validate both resources before mutation, use resource-version preconditions,
and retry safely after a partial write. Missing existing material is never
regenerated; `restoreMissing: true` restores only the exact reviewed predecessor
keyring from backup and cannot simultaneously rotate it. Five local tests cover
replay, partial update, forbidden recreation, exact restoration, and key reuse.
The CI contract verifies current-main selection, production scope, explicit
declaration, and independence from code-release jobs.

The generation-one keyring declaration was pushed as `54a5cd76`. CI restored
both keyrings successfully; read-only Kubernetes metadata checks matched the
reviewed generations and digests. Private material is retained in the production
GitHub environment Secret and an owner-only local backup outside the repository.
No application identity has been prepared from these keys. Database/identity
backup restoration and storage-key rewrapping/retention procedures still need
acceptance before production identity preparation.

Read-only production inspection found the US SSH-front DaemonSet references the
same token Secret across multiple node instances. Its Secret name does not prove
the token's actual principal, so production enrollment must verify each node's
credential binding and provide distinct node-scoped credentials where needed,
rather than weaken the exact-node evidence check. Current fronts also lack the
instance-UID environment projection. Both gaps must be resolved through the
reviewed release path before retirement is enabled.

The final `make test` run after ACKs, retirement, and keyring recovery passed,
including the expanded declarative CI contract and the five keyring tests.
The disposable retirement-test kind cluster and PostgreSQL container were
removed. Frontend generated-contract checks passed; full frontend typechecking
still reports the existing historical archive errors. Current application
sources passed the in-memory archive-exclusion check. No production keyrings,
routes, application Pods, client trust, commits, or pushes were changed by this
verification checkpoint.

## Staged production release enrollment

The release registry now includes `ssh-control`, built by the existing
declarative component machinery. Its first Deployment is deliberately limited
to Kubernetes reads of namespaces, nodes, Pods, Services, and EndpointSlices.
It has no Secret-read, workload-write, RBAC-write, or exec authority. Optional
configuration/keyring mounts allow the observer to start before independent
configuration is provisioned. No managed intent exists merely because this
component is installed. Its health endpoint distinguishes loop counters from
individual reconciliation failures. Runtime mutation authority will be enrolled
separately with explicit namespace constraints after canary acceptance.

The API manifest independently mounts the optional SSH identity encryption
keyring file. Preparing keys remains unavailable until reviewed material is
provisioned. The schema release is additive and precedes API/controller rollout.
At this checkpoint the selected component plan is API, schema, and the new SSH
controller. Existing SSH fronts and application Deployments are not enrolled
for a code rollout by this first stage; no public endpoint activation is part
of the build or controller install.

The independent `managed_ssh_artifact` CI job builds the digest-addressed runtime
image, verifies its OCI source label and helper digest, and runs both real
candidate publication/retirement and native SSH/SCP acceptance. The verifier
also installs the pinned enforcing CNI and requires the network allow/deny
checks to run rather than skip. Its public receipt records the immutable image,
source commit, helper digest, architecture, and verification results. That
receipt is not serving intent: runtime configuration must explicitly select it.

The first release run stopped before deployment: affected tests and vet passed,
but warming all affected packages before compilation left only 10.5 seconds for
the release-tool suite within the unchanged 240-second CI budget. The fix warms
only the identified large API package; remaining packages run with compilation
under the same concurrency bound. No test or timeout gate was removed. Tests
verify overlap, exactly-once execution, and preservation of warm-phase failures.
The retry passed prepush and built API, schema, and SSH-control images; production
rollout and the separate immutable SSH-image acceptance job remain monitored.

Frontend generated contracts were pushed as `d58f3cce` after integrating current
frontend main; its GitHub contract-drift check passed. Existing historical source
archive errors still prevent an unfiltered local TypeScript check.

The independent runtime publisher is prepared for the next stage. It requires
the exact successful artifact job, source commit, receipt digest, immutable
image, and network-isolation evidence. Runtime configuration is published only
after explicit namespace-scoped authority and default-deny policy resources.
Tenant authority excludes application Deployment writes and Secret reads;
foreign resource ownership, stale predecessor versions, image substitution,
and unreviewed namespace changes fail closed. No production runtime declaration
or mutation-authority enrollment has been published yet.

## Production canary enrollment

The `3f46f8c6` CI run completed successfully, including immutable-image acceptance
with enforced network policy. The previous candidate startup failure was traced
to containerd retaining an unresolved temporary import alias when kind loaded a
digest-only Docker archive. The verifier now pulls the exact digest through CRI
inside its disposable node and checks the resulting image identity. This change
does not alter production image handling.

Runtime generation one enrolls only the separately created acceptance tenant.
The normal Fugue API deployed an Alpine fixture with no sshd or application SSH
configuration. Its managed identity and user key are dedicated test credentials.
The selected image and helper come from the successful CI receipt. Only the
fixture namespace receives exec delegation; no customer tenant is enrolled.
Host-network front addresses are explicit ingress peers. Edge retirement remains
disabled until exact instance acknowledgements are enrolled. The canary uses
node-local persistent state; it does not establish production backup or node-loss
recovery acceptance.

The API, schema, and read-only SSH controller were released successfully at
`8b938942`. Read-only checks confirmed both original Argus container identities
and restart counts remained unchanged. No Argus managed identity, public route
activation, image rebuild, or client known-hosts update has occurred.

The isolated production candidate exposed an idempotency defect before public
activation: each reconciliation serializes the same decrypted Ed25519 key into
an OpenSSH envelope with a fresh check integer. Comparing PEM bytes therefore
mistook stable key material for an identity replacement. A regression test using
two reads of the same encrypted identity reproduced the failure. The publisher
now compares the decoded private key in constant time for its exact immutable
identity Secret and retains the existing serialized data. Different keys,
unexpected Secret ownership, and malformed keys still reject publication. The
real Kubernetes acceptance test now reserializes the key between publications.

The `e107c7ba` CI run completed successfully and released the key-comparison and
legacy-readiness fixes. The original CLI again renders its native SSH command;
`identity_verified` still distinguishes trustworthy current observations. The
synthetic candidate passed bound Pod and Service handshakes without a restart of
the candidate or application. Its reserved public port was activated through the
reviewed API. The first public probe reached the legacy front but its upstream
connection was rejected. A bounded packet observation at the candidate and a
read-only route inspection proved that the US front's host-network traffic is
translated to `10.42.2.0`, rather than its public node address. Runtime generation
two admits that exact source only on the SSH port. Other node egress paths still
require equivalent observations; health access is unchanged.

The production encrypted identity and anchor tables were exported with a
read-only transaction, bounded statement and lock timeouts, and no other table
selection. The 6,307-byte custom PostgreSQL dump has SHA-256
`8dd08694e3304be8002e880d8340808059676b1b3998a78e8acf4d09b4a6b453`.
It was restored into a disposable local PostgreSQL database. The opt-in
`TestRestoredSSHIdentityMatchesAuthenticatedInventory` used an independently
retained owner-only keyring backup and compared the decrypted identity with the
authenticated API inventory. The identity and its ownership anchor matched.
The temporary database was removed; protected backup material remains outside
the repository. This proves the logical identity restore path, not a complete
physical control-plane restore. The latest observed physical backup attempt had
failed after its instance manager restarted; that is separate recovery evidence
and must not be described as a successful current physical backup.

Repeat the identity recovery check only against a restored disposable loopback
database whose name contains `fugue_test`. Set
`FUGUE_TEST_SSH_RESTORED_DATABASE_URL`, `FUGUE_TEST_SSH_KEYRING`, and
`FUGUE_TEST_SSH_EXPECTED_IDENTITY` (an authenticated `identity show` JSON response),
then run `go test ./internal/sshidentity -run TestRestoredSSHIdentityMatchesAuthenticatedInventory -count=1 -v`.
The check opens a read-only transaction and never restores or modifies a live
database. Retain the encrypted tables and keyring separately.

The first runtime configuration update exposed a publisher defect before its
ConfigMap commit. A Role and its RoleBinding shared a mutable metadata map;
reading the binding's resourceVersion overwrote the Role precondition. The
initial creation path was unaffected, while subsequent updates conflicted.
The fake Kubernetes adapter now enforces resource versions and reproduced this
failure. Each resource now has separate metadata, and failed publication names
the resource and expected version without emitting request data. Version fences
remain enforced and the configuration is still committed last.

Runtime generation two published successfully after that fix. Native OpenSSH
then authenticated the canary's independently prepared key and executed inside
the unchanged Alpine application at `/workspace`; no sshd exists there. The
API's public handshake observation also matched the retained fingerprint.
Equivalent bounded SYN observations for the other three currently running
front instances found sources `10.42.8.0`, `10.42.4.0`, and `10.42.1.0`.
Kubernetes node inventory matched them to the respective front nodes. Generation
three adds these exact addresses on port 2222, preserving health isolation.
Further client acceptance found that a forced native PTY with unspecified
dimensions is rejected; that compatibility defect remains under repair. One
exec request was also rejected without a sufficiently precise diagnostic; a
successful repeat does not establish its cause.

PTY requests now accept unspecified zero dimensions, retain the last known
nonzero dimensions during resize, and use initial 80-column/24-row defaults.
This follows [RFC 4254 section 6.2](https://www.rfc-editor.org/rfc/rfc4254#section-6.2).
A regression test reproduced the previous rejection and now passes, including
partial and all-zero resize requests. The isolated native-client acceptance
also forces a PTY from a process without a local terminal. An omitted TERM uses
the generic `dumb` terminal; resource bounds and terminal-mode validation remain.

The unexplained exec rejection is being investigated through additional
observability. Rejected program requests record a bounded stage and reason,
connection/session identities, and the exact target in the existing protected
audit. Runtime checks distinguish target reads, capability execution, empty or
malformed responses, user/architecture mismatch, timeouts, authorization errors,
and nonzero probe exits. Underlying command output and exception text are never
copied into the diagnostic; privacy tests cover malicious labels and wrapped
errors. This does not presume or change the cause of the unexplained rejection.

The updated immutable image passed the full isolated acceptance, including the
native forced-PTY regression, with receipt source `6d301547`. Runtime generation
four selects that image for the canary. All four existing public front addresses
have already authenticated the same canary identity and executed in its original
container. A negative ingress check from the synthetic workload to the managed
Service was rejected while its positive local TCP control succeeded.

Production revocation acceptance removed only a synthetic user key. A held
authenticated session closed 42.72 seconds after the removal request, subsequent
connections using that key were rejected, and a separately authorized key still
worked. The intent retained the deleted key reference during this test, proving
that current key inventory, rather than copied stale intent material, governs
authorization. The canary and both Argus application Pod/container identities
remain unchanged with zero restarts. The original public Argus fingerprint
remains unchanged; its managed migration has not been activated.

The next canary image passed native exec, exit status 37, forced PTY, a 1 MiB
SCP/SFTP upload/download, allowed workload-loopback forwarding, and rejected
forwarding to an undeclared port and the Kubernetes API. These checks used a
controlled SSH tunnel directly to the candidate while public routing retained
the older active slot. This is candidate acceptance, not evidence of a public
upgrade. A separate Python/Debian fixture with no sshd is used for actual VS Code
Remote SSH acceptance; it has an independent host identity and explicit limited
loopback port range.

Candidate promotion initially failed without a precise cause. The `126f5f40`
diagnostic release preserved all admission checks and reported the exact failed
predicate. Production logged `observation_after_verification_clock` with
`observed_after_check_ms=8123`: reconciliation compared a newly completed
observation with the timestamp captured before Kubernetes publication and
probes. A deterministic test advancing the fake clock during observation
reproduced the same rejection. Verification, promotion, and retirement now use
the clock at their decision point. The five-second future-evidence bound and
expiry checks are unchanged; a separate test still rejects actual future
observations. Old public serving state stayed available throughout diagnosis.

## Public canary acceptance checkpoint

The clock fix `1fa92136` completed CI and deployed successfully. The original
Alpine canary promoted the verified newer image automatically, preserving its
logical identity and the application Pod/container. A native connection opened
before promotion continued emitting five-second timestamps across the switch.
The complete command, exit-status, PTY, 1 MiB SCP/SFTP, allowed forwarding, and
denied forwarding suite then passed through the public US SSH front.

Actual VS Code 1.115.0 with Remote SSH 0.124.0 installed its server through
managed SFTP into the independent Python/Debian fixture. Its 91,598,824-byte
archive transferred through the candidate tunnel and the server listened only
within the explicitly allowed loopback range 45000-45010. VS Code opened the
remote `/workspace` and its terminal returned the fixture hostname, `PTY_OK`,
and `NO_APP_SSHD`. The client then reconnected through the public binding and
returned `PUBLIC_VSCODE_SSH_OK`, the same workload hostname, and `PTY_OK`.
Acceptance used an isolated local VS Code user-data directory and separate SSH
config/known-hosts files; the user's normal SSH trust and editor settings were
not changed. Alpine remains valid for generic managed SSH but is not claimed
as a supported VS Code Remote SSH server platform.

Reviewed rollback selected the retained older canary slot with fresh evidence
and current authorization. The API set route generation three and rollback hold;
the deleted test key remained rejected while the independent current key worked.
A truncated HTTP response was followed by a read-only status check, not a repeated
write. Reviewed reactivation returned to the newer slot at route generation four
and cleared the hold. The original connection continued across both operations.

Production edge retirement remains deliberately unenrolled: current legacy
fronts do not provide exact-instance ACKs. The old slot is retained and the
controller reports that missing prerequisite. Finish a parallel front release
and proven connection-preserving traffic handoff, exact node credentials/ACKs,
retirement, recovery/retention tooling, and the concrete Argus trust migration
before claiming completion of the two-phase goal. An occasional earlier exec
request rejection remains unexplained; the new bounded diagnostics are in place
and subsequent acceptance has not reproduced it. No speculative behavioral fix
was applied to that unexplained event.

## Argus candidate preparation

Both affected applications retain their existing active registered RSA user key,
which matches the local SSH client key. The platform prepared different encrypted
host identities for the two logical applications without changing either route
or workload during preparation. After private verification and explicit user
approval, these identities were activated at the original ports. Public checks
and this Mac's client trust transition are recorded in the migration review.

The updated identity/anchor dump has SHA-256
`ddd2f2cdf500ffd6ae5052bfc3f48c7719b6316f4585e21ae52705980838fbfa`.
Its isolated restore verified all four encrypted identities and compared each
affected Argus application's public metadata with its authenticated API response.
Runtime generation five enrolls their existing tenant namespace and runtime so
private candidates can be prepared with named-Pod exec delegation. It does not
enroll application Deployment writes, switch ports, or modify client trust.

## Current production acceptance

Both affected applications now use the platform-owned SSH server and all four
new ingress fronts, retaining their prepared identities, original business
images, original Pod/container IDs, and zero business restarts. The reviewed
client trust transition happened once; the subsequent ingress migration did not
change the key or client records. Held read-only sessions survived that migration,
and each front's exact-instance ACK recorded newly opened authenticated sessions.

A fresh synthetic application received port 22006 after ingress policy activation.
The controller added it to all four selected Services without a code or static
port declaration change. A separate workload restart replaced that synthetic
Pod/container; the controller verified a new SSH slot, automatically promoted
route generation 2, and preserved identity
`sshidentity_1791731232_a8097ce7a417` and binding
`sshbinding_1791731414_b95eed473350`. Native clients reused the same pinned host
key and original port to reach the new workload. No production application was
restarted for that test.

Graceful backend retirement was observed while an authenticated session was
held: signed drain denied new transports, retained the old session and replica,
then scaled to zero only after the test client closed. Its identity Secret and
state PVC remain retained. Abrupt termination of a local synthetic SSH client
also removed its remote test process and temporary helper. Race tests cover
admission limits, natural grant expiry, and audit failure refusing an unrecorded
command. Current-key revocation and rollback were previously verified with
synthetic production sessions. These observations complement isolated tests for
tenant boundaries, missing identity, bad artifacts, persisted reload, and
concurrent ownership changes; they do not claim live sessions survive loss of
their workload process or host.

The independent identity backup and reviewed storage-key maintenance workflow
is documented in `managed-ssh-identity-maintenance.md`. Its initial production
operation is read-only. The earlier chronological notes in this document
describe checkpoints; the current status and checklist take precedence over
their historical pending statements.

## Executed helper capability preflight

Metadata-only capability checks could accept an executable shell path whose
actual execution fails. A regression fixture reproduces this distinction with
an executable shell returning an error. Runtime validation now performs a
bounded request through the real, digest-verified helper in the exact selected
workload container. The helper verifies the configured user/directory, executes
a no-op shell command, opens/configures/closes a PTY, checks socket creation,
and verifies signal permission without sending a signal. Probe processes are
bounded and their process groups are cleaned up. Capability responses do not
claim that any particular forwarded destination is listening or that arbitrary
filesystem paths are writable; those operations still enforce target policy
and operating-system permissions when used.

An absent, non-executable, malformed, or unresponsive helper cannot return
positive capability evidence. The controller retains prior serving selection
when a new candidate fails the check. Bounded `helper_probe` diagnostics omit
underlying command output. Unit/race tests cover unusable executable metadata,
real helper probing, missing/unresponsive runtime, and command/connection
boundaries. The isolated Kubernetes/native-client test passed in 19.45 seconds
with the new protocol. The immutable artifact must still pass CI and be selected
through independent runtime configuration before this preflight is live; that
selection and production acceptance are recorded below.

The immutable image from commit
`782b5cfd81f5ea70b7f278af4df5c18955e3b664` passed CI artifact acceptance in run
`38152568257`, including Pod/Service host identity, actual target execution,
authorization refresh, native SSH/SCP, PTY, SFTP, forwarding, enforced network
policy, graceful retirement, and unchanged workload verification. Runtime
generation 8 selects that exact image and helper digest. Candidate creation and
verification precede route selection; old servers remain available for their
existing sessions. Separate read-only poly/argus test sessions span this rollout.

All five applications' selected generation-8 servers passed native authenticated
public sessions through each of the four exact front instances: 20 independent
public paths, with the expected immutable identity and unchanged workload
target. The independent maintenance lane passed in CI run `38155368068`, job
`114517134300`: five identity/anchor pairs decrypted and matched, the exact plan
digest was `sha256:d78c457c0c0d74e9e0847237025c1a320186bc34af6e6f37fc58d5bf5a73e76a`,
and zero storage rewraps were required. The operation was read-only.

## Authorization renewal deadline regression

Longer production observation found a precise renewal gap in an old retained
server. The held Argus acceptance connection closed at
`2026-10-11T16:14:33.116877397Z`. Its loaded signed generation 75 expired at
`16:14:33.052763469Z`; generation 77 was compiled at `16:13:13.173748202Z` but
the server admitted it at `16:14:35.360150247Z`. The old configuration therefore
expired before the replacement loaded. Business Pod/container IDs and server
restart counts did not change. A new authenticated connection succeeded.

The controller renewed only when less than two minutes remained, polled after
bounded but slow reconciliation sweeps, and interleaved retained-slot publication
with workload discovery, resource writes, and capability/handshake checks.
Kubernetes client-side throttling and deadline failures were observed. This
ordering left only about 80 seconds before expiry for that renewal, less than
the observed publication/projection/loading delay. The server's expiry check
correctly refused to extend the expired grant; weakening expiry is not a fix.

Authorization publication now happens immediately after durable artifact
creation, before workload discovery or runtime resource reconciliation. Existing
owned trust/artifact Secrets can be refreshed without recreating an absent
runtime, restarting a server, or rechecking a slow candidate. Renewal begins
after one minute of the existing five-minute lifetime, leaving headroom for the
bounded sweep, Kubernetes Secret projection, and loader polling. Grants are not
made longer-lived. Unchanged resource intent no longer sends repeat PATCH
requests; reads still detect drift, and an intent digest ensures field removal
receives a real apply. Tests verify publication ordering, expiry headroom,
durable-before-runtime ordering, ownership/generation fences, unchanged-write
avoidance, drift repair, and removed configuration. Production acceptance must
span multiple renewal cycles before this regression is considered resolved.

The first renewal fix kept held sessions alive but full resource/retirement
checks still exhausted the Kubernetes client's default request budget. The
controller now accepts an explicitly bounded execution budget; production sets
20 requests/second with burst 40, shared across typed and dynamic clients. This
replaces their independent implicit defaults without creating an unbounded
request path or changing grants, public routes, client trust, or business Pods.

Retirement had the same stale-clock hazard: it captured the validation time
before network policy/transport checks and database ACK reads, so a valid ACK
arriving more than five seconds later could be rejected as coming from the
future. Retirement now collects all ACKs first and uses the completion clock
for their shared freshness check, then rechecks active evidence and retention.
Tests advance the clock during two reads and also ensure truly future evidence
and an ACK expiring during the later read remain rejected. Existing-connection,
exact-instance, identity, route, and rollback-retention requirements are intact.

The authorization renewal regression passed a 631.451-second production witness
across poly, argus, and the isolated allocation fixture. All three authenticated
sessions continued across multiple loaded grant generations; the minimum sampled
remaining authorization lifetime was 107.327 seconds. Their identities, target
Pod/container IDs, and selected slots stayed unchanged. The witness closed only
its own test sessions after completion. A separate Argus witness also survived
the subsequent request-budget controller rollout.
