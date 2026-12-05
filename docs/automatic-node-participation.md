# Automatic participation of intermittent nodes

An authorized intermittent node retains its identity, desired workloads, storage
and resource policy during an outage. No replacement capacity is created.
Kubernetes Ready remains the actual observed state; this mechanism never sets it.

Rolling DaemonSets can declare `nodeParticipation: reachable` in the component
registry. Prepare captures a complete physical Node UID inventory from the
scheduled Pods, separates unavailable nodes, and binds that inventory into the
execution plan. Execute and terminal reconciliation restore the same inventory.
Forward, HTTP probes and rollback verify every participating Pod's owner, unique
physical node, readiness, source and running image. A participating node becoming
unavailable fails the operation; it cannot shrink the set. Missing inventories,
changed UIDs, extra nodes and an empty participating set fail closed. Deferred
nodes retain the shared desired template and Kubernetes catches them up after
reconnection. A later operation requires recovered nodes to prove current code.

`deploy/environments/production/node-participation/policy.json` independently
authorizes automatic Edge release participation for exact Node UIDs. The deployed
API is the only automatic coordinator, independently of GitHub's cadence.
Main → Actions installs the policy and controller; Actions does not apply
ongoing node participation changes. The API replicas serialize reconciliation
using the PostgreSQL advisory lock; the Kubernetes mutation leases still fence
release operations.
Both compatible code-release readers and complete baseline membership are
required before changing a release hold. Release and authority leases plus Node
UID/resourceVersion tests fence writes. Manual maintenance holds are preserved;
managing an existing network/quota hold requires explicit `adopt_hold` intent.

The state is `offline`, `recovering` or `active`. Repeated offline observations
perform no additional write. A Ready Node is not necessarily reachable for
Edge traffic. An authorized member with a UID-bound serving transport can
enter the recovery flow even if its kubelet never became NotReady, when the
online API proves it is suspended and excluded by the signed serving release.
With no fresh Edge heartbeat, this path does not contact its Front or Worker.
Recovery waits for the configured stable interval
and uses the existing member recovery primitive to prove current authority,
Worker executable, Front activation, fresh TLS and paired physical route proofs.
Only an inactive OnDelete Worker can be recreated. Same-slot stale code may
bridge through the retained previous authority, then recover to the current
authority; absent or conflicting history preserves the hold with a bounded
reason. Neither a new global authority nor a new serving bundle is invented.

Readmission additionally requires fresh heartbeat and a recent successful
recovery observation admitted by the existing signed DNS policy. The local
release hold is not removed using an observation from before the current
Ready/recovery interval or before the Worker activation being readmitted. The
controller rechecks physical identity, current code, authority and reader health under both
leases before removing its own hold. It never changes DNS, placement labels,
replicas, billing, volumes or manually maintained pauses. Each run uploads a
bounded evidence artifact; expected outages remain waiting states rather than
failed production releases. Recovery failures preserve the hold and retry on the
next bounded reconciliation.

The historical one-shot hold and member recovery lanes now run only when their
declarations change. Updating shared executor code must not replay old Pod UIDs
or reinstall a superseded manual hold over the automatic controller.

## Node-local Worker and global DNS handoffs

The node-local Worker lane discovers physical peers by group and public Front
Services by selector. Legacy peer pins are accepted for transports without a
node selector. A permanently enrolled peer can be omitted from live checks
only under the current UID-bound participation policy, when its Edge
heartbeat is stale, its public EndpointSlices offer no serving backend,
and the active verified full and signed DNS plan exclude it for the same
policy reason. A Ready kubelet alone does not override those three checks.
The latter proof comes from the single-node API observation, not from the
producer's planned suspension. A missing peer, timeout, conflicting hold,
unverified DNS candidate or changed node identity does not count. Forward
handoff and rollback use the same per-transaction peer witness.

A returning heartbeat (or Kubernetes Ready) is not readmission. An exact,
controller-owned offline/recovering hold can continue to exclude a member
while its signed DNS exclusion and non-serving EndpointSlices both still
hold. If its direct Front is ready to serve, the Worker lane observes that
Front and its Worker as a live peer, even before DNS puts it back in rotation.

The installed API also emits a read-only `node Worker handoff shadow`
observation. It binds the registered node and node-local Service independently
to the verified global DNS exclusion and the selected EndpointSlices. A result
can have `global_dns=excluded` and `front_endpoints=serving` simultaneously;
heartbeat is separate as well. Unknown exclusion, conflicting holds and foreign
transport identities do not imply exclusion. This preview neither proves that
direct or existing connections are fenced nor grants any release, readmission
or retirement. It does not replace the existing handoff gate.

An ongoing producer rollout can retain a previous exclusion only when its
signed candidate and pinned, verified rollback both exclude the node. This
is not sufficient evidence for a new exclusion.

Global hosted publication normally requires fresh predecessor receipts from
its full cohort. A newly effective hold already authorized by the same signed
producer may instead stage a contraction after verifying surviving consumers.
An online DNS consumer whose old receipt failed only its aggregate probe may
prove this predecessor check with per-route facts from its currently selected
Pod. Every retained route must still have a current proof and satisfy the
original quorum. The withdrawn Edge does not need to respond.
The signed predecessor, its immutable expectations and LKG are not rewritten.
The new release preserves route/TLS behavior and cannot add DNS addresses or
combine unrelated DNS edits with the contraction. Affected DNS orders keep
surviving members in order. If the entire order is withdrawn, only a surviving
fallback already authorized by the signed DNS policy can be used. The candidate
still needs its own ordinary green receipts and serving proof.

The API's capacity recovery verifier resolves a returned node's actual public
Front and Worker against the latest completed node-local Guardian journal
when one exists, rather than comparing it to the older group slot. A
node-local Worker already at the committed target can be readmitted without
recreating legacy workloads. Guardian indexes completed results by physical
Node UID before releasing a handoff fence and backfills existing groups under
the same mutation lease. The API reads only the named index and the exact
immutable archive and receipt; it does not list namespace ConfigMaps.
When checking the index again, the reader fences its UID and this physical
node's exact head (including its absence), not updates to unrelated node heads.
A replaced or invalid index or a change to the observed node's head remains
an identity conflict; the whole index's resource version alone is not one.
If the node-local code differs from the committed
target, the hold remains; the legacy recovery primitive cannot write that
activation. The installed API's reconciliation uses its loopback observation
endpoint and existing Kubernetes release leases. Where configured, the external
capacity sampler still depends on its separately deployed observation path; a
missing external sample cannot be replaced with in-cluster proof.
Node-local handoffs do not need a CI tick to install a redundant hold when
all independent isolation checks already pass.

A Worker's re-enrollment is not a code or serving receipt. When an offline
policy has a separate Worker enrollment but uses HTTPS route checks rather
than capacity rounds, recovery binds those checks to its enrolled physical
Node and exact running Front, Worker and Guardian authority. A changed
activation or replaced process starts a new series of successful checks.
The live projection rechecks this binding before dropping the DNS hold;
historical signed releases still replay their own pinned evidence.

An offline recovery policy may additionally pin `recovery.worker_target`
in the signed DNS policy. It names the physical `node_uid`, public
`service_uid`, immutable Worker `release_digest`, `worker_source_sha`,
and `worker_image_digest`. The release digest is the ordinary monitored
artifact receipt digest, not a branch SHA, journal digest, or image tag.
With this pin, route and capacity recovery require a verified terminal
Guardian result on that Node/Service for the exact release, and the live
Front and Worker must still match it at candidate compilation. A reverted
handoff does not attest its candidate, and a later desired release needs
new recovery evidence. The pin is a readmission condition; it does not
stage a Worker's inactive slot or grant an isolated activation.

## Guardian node Worker transaction readback

`node-worker-status <group> <sha256:journal-digest>`, run in the existing
Guardian container, reads the exact live claim or immutable archive. A claim
without a cutover result is not evidence that the Front never switched. The
result, when present, describes this transaction, not the currently selected
revision after subsequent operations. Retrying the exact sealed claim returns
the same operation, including after archival; it does not start another switch.

New claims record the mutation scope and exact public/probe Service contract.
Retirement, if declared before claiming, pins the old slot DaemonSet identity
and generation. A late or changed retirement declaration cannot authorize old
Worker removal. A planned claim cannot fall back to a missing or different
plan. This does not establish any DNS exclusion or permit ignoring the legacy
peer gate.

For new retain-old-slot bounded drains, Guardian persists its Front completion
observation against the journal, Front UID, serving generation and original
deadline before releasing the claim. This is a count of forced connections and
proof that this Front drained, not proof about another Front or permission to
retire the old Worker. Absence on archived older operations is not a failure
or a fresh receipt. Independent runner connection evidence and separately
authorized old-slot retirement still use the existing protocol.

The canary Pod can run `node-worker-probe-readonly <group> <front-pod> <uid>`
to verify two distinct pinned ingress sockets, signed route proof and the
expected response on the same sockets over two rounds. The probe uses the
installed canary profile and refuses ambiguous or NAT-translated source
tuples. It does not arm, retain a socket across a cutover, or grant a release.

The opt-in `independent_canary_v1` protocol is staged for a fixed, node-local
handoff keeping the predecessor. The existing CI lane can submit the exact
release declaration and query it by `node-worker-status <group> <commit>
<declaration-sha256>`; it does not hold TLS sockets or compare peer samples on
that path. Guardian reserves a single journal for that group and submission
commit before claiming. An exact retry may read or resume that journal but
does not refresh its predecessor or deadline. The independent canary holds
the original public TLS socket, opens separate new public and probe sockets,
and signs each phase with its installed key. Guardian checks the signature,
plan and Kubernetes fence, and corroborates the references against live Front
sockets. Unavailable, expired, restarted, or reconnected is not a positive
witness.

The observer also binds the exact route publication it saw before arming.
An unchanged route digest under a different signed publication does not
verify the cutover. A disposable loopback rehearsal exercises the native
Front CAS, real TLS and durable Guardian readback after the submitter process
is killed, with negative cases for a lost original socket and a publication
change. The default rehearsal uses simulated Kubernetes and ingress routing.
An opt-in variant runs the same cases against a disposable local K3s API
server and real Front TCP forwarding. It also observes the real Front's
natural drain and reads the archived receipt from Kubernetes. The two case
inputs share a loopback listener in this variant; Worker TLS responses are
fixtures and the test delivers the signed-transaction projection data
without a kubelet mount. Neither variant qualifies the production ingress
or the publication/commit fence.

To run the opt-in variant, use an isolated K3s Docker container named
`fugue-node-worker-k3s-rehearsal`, labeled
`fugue.test.node-worker=disposable`, with port 6443 published only on
`127.0.0.1`. Ports 18443 and 28443 must be free on loopback for the two
disposable Worker listeners. Run
`FUGUE_TEST_NODE_WORKER_K3S=1 go test ./cmd/fugue-release-guardian -run '^TestIndependentNodeWorkerWitnessSurvivesRunnerTermination$' -count=1`.
The test does not read the user's ambient kubeconfig.

This protocol is not enrolled in production. Do not enable it until the
signed publication and affected-capacity decision is fenced at the action
boundary, and a disposable end-to-end runner-disconnect rehearsal preserves
the original socket and operation. Existing declarations and in-flight operations retain
their original protocol. The current read-only canary does not qualify a
transactional cutover or replacement of the legacy peer gate.
