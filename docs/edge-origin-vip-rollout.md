# Managed-origin VIP rollout gates

Status: one managed application has an admitted Service VIP lease and the
serving overlap Worker receives the signed binding. Dispatch remains in
shadow mode: live metrics show zero direct business dials, so the VIP is not
yet a production transport. An enrolled bundle, a shadow TCP sample, or a
passing HTTP health check is not evidence that production requests use it.

## Isolated evidence

On a Kubernetes 1.32.2 kind cluster, a fresh Worker transport reached a
revision Service with both TCP and UDP DNS blocked in the client's network
namespace. The response identified the expected backing Pod and the DNS
drop counters did not change during the request. This tests the origin
transport, not the entire production startup or rollout.

An identically rendered Deployment can reuse the previous
`pod-template-hash` under a different ReplicaSet UID. A hash-selected VIP
actually reached the reconstructed workload. An admission-protected
ReplicaSet-UID-selected VIP did not: the retired address had no endpoints
and a real request returned 502, never the wrong Pod.

Deleting just one test Pod reproduced a second gap without replacing its
ReplicaSet. The replacement was Ready but did not inherit the UID label, so
the previously reachable VIP returned 502 until attestation and forwarding
converged. A ready EndpointSlice alone did not immediately prove that the
client's node could connect. The fixture used no production workloads.

On local k3s 1.35.10 with MutatingAdmissionPolicy enabled, the same test
observed the expected label on the replacement before waiting on Pod
readiness, and the unchanged VIP reached the replacement without any label
patch. A Worker process in the cluster network, with outbound UDP and TCP
port 53 blocked, then received the replacement's HTTP response and exposed
an authenticated dispatch receipt. The test did not run production Caddy,
the remote authority or the full old-workload retirement loop.

With the same Worker, publication and EndpointSlice still present, dropping
TCP to the VIP produced a 504 and cleared its previous positive receipt.
Restoring forwarding did not restore the receipt by itself. With DNS still
blocked, the next real 200 from the replacement produced a fresh receipt.
Separately, Controller handoff tests cover the initial proof gate and the
last check before scaling and deleting the old Pods. These checks do not
replace a full-stack handoff rehearsal.

Hosted rehearsal at `e6a8986a2` also passed the exact signed-authority,
Worker, production-pinned Caddy TLS and isolated Kubernetes VIP path with
TCP and UDP DNS blocked. The replacement Pod was selected by the unchanged
VIP; loss of forwarding cleared the positive receipt, and a fresh real
response was required to restore it. The Controller retirement gate passed
in the same CI run, using a separate initialized PostgreSQL fixture. This
is not yet evidence that a production Worker has dispatched via a VIP.

The hosted K3s fixture also verifies that a terminating Service holds its
VIP until the lease and clock-skew window expire. The Kubernetes allocator
then assigns the identical address to an isolated workload in a different
tenant namespace. A cold Worker loads its original signed route cache and
rejects the expired grant without a socket dial or a DNS request.

The Controller requires an unexpired receipt for the same VIP identity from
every serving Edge that is not explicitly excluded. Receipts are local to a
Worker, scoped to its current applied publication, and only come from
successful real requests to the promoted 100% stable route. A newer failed
VIP dial invalidates the earlier success, even if its receipt has not yet
expired. A cold slot or an idle Edge has no receipt and will hold
retirement. An Edge proof request
does not send a request to the application. After a clean proof the ordinary
workload identity, drain and compare-and-swap requirements still apply.

Production prerequisite: Kubernetes API discovery must show the mutating
admission policy and binding resources on each API server. Installation
fails when the resource is unavailable. On 2026-12-04, the production K3s
control plane was restarted with the feature gate and API version enabled.
Readiness and discovery passed; no production policy or binding was
installed by that restart. API discovery is not policy enforcement.

Admission `originServiceLeaseAdmission.targets` and the issuer, Controller
and direct Workers' `FUGUE_EDGE_ORIGIN_DIRECT_TARGETS` must name the same
exact tenant/application pairs. With no pairs, the chart does not tag any
new Pods. Previously attested Pods remain protected after unenrollment. The
Controller and Workers must receive a separately provisioned, non-bundle
secret via `FUGUE_EDGE_ORIGIN_DISPATCH_PROOF_KEY`. Keep these disabled by
default. Only enroll independently revisioned safe-rollout applications.
Do not enroll a tenant app while any of its serving Edges cannot supply the
new proof, and do not weaken the gate just to finish a canary.

Admission enrollment is a separate declaration under `deploy/environments/production/origin-vip/enrollment/`.
It pins the cluster UID, ManagedApp UID, tenant/application pair and exact previous target list.
The job admits the label from the trusted ReplicaSet controller first, verifies that admission,
enables automatic injection next, and only then requires injection at creation. Each policy
update uses its observed resource version; an unknown intermediate state is rejected, not overwritten.
This lane does not issue leases, change application capacity or enable Worker direct mode.

## Before enabling any direct target

1. Integrate provenance at Pod creation so a replacement in the same
   ReplicaSet is reachable when it is ready. Show that version, ownership,
   and endpoint provenance remain correct, including after same-name
   Deployment reconstruction and during stale snapshot recovery.
2. For a revision handoff, make the next VIP available before withdrawing
   the old Pod cohort. Reuse the existing authorized release/drain workflow
   only where it can enforce this order. Require positive, current edge
   dispatch evidence for the new VIP, not just a logical release digest or
   an EndpointSlice listing. Do not add replicas or spend capacity outside
   an app's policy. Keep ineligible applications on the legacy transport.
3. Release compatible consumers first. Deliver admission enforcement and
   trusted DNS-independent bootstrap for Worker and route authority through
   the production GitHub Actions lanes. Verify admission on each API
   server, stable/candidate origin evidence, bundle refresh and expiry,
   signed-cache cold start, and the relay's final data-plane hop.
   A serving publication containing a VIP lease needs fresh authenticated
   `origin_service_binding_v1` evidence from every required route Worker,
   not just Workers in the gray cohort. Older Workers reconstruct the signed
   payload without the new field and can reject the entire route bundle.
4. Exercise DNS outage, Pod replacement, release change, address reuse,
   rollback, and request streaming against the complete stack. Check that a
   POST executes exactly once, the wrong release and tenant receive zero
   requests, and no new 502/503 replaces a DNS failure.
5. Use a Guardian A/B rotation for explicit tenant/app targets. Require
   observed traffic on the intended slot and exact revision, zero
   synchronous origin DNS for enrolled dispatch, and no degradation in
   end-to-end success. Shadow mode uses bounded TCP connects without
   duplicating application traffic and is not production activation. The
   isolated prewarm Job can check enrolled signed VIPs with the same dial
   policy and close the sockets without sending HTTP bytes. Its evidence
   is readiness only, never a business dispatch receipt.
