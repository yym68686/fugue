# Platform wildcard certificate lifecycle

The shared platform certificate is not a tenant application certificate. It
has a separate production declaration and CI lane, rather than depending on a
developer workstation's ACME cron job or the tenant TLS issuance policy.

The `platform_wildcard_renewal` job in `ci.yml` runs when its declared inputs
change on main and on the daily scheduled workflow. It checks the exact live
namespace, API Service and TLS Secret identities. A certificate with at least
30 days remaining, the expected names, matching key and valid chain is not
reissued. When renewed, the job uses the authenticated Kubernetes API tunnel
to reach the existing ACME challenge API even if public HTTPS is unavailable.
Only the declared certificate's DNS-01 leases are submitted; both transports
on all declared authorities must serve the exact token. The CA client is
pinned by revision and content digest, and its private account state persists
on the production runner.

A trusted, fresh candidate and its matching key are committed together using
the Secret UID and resourceVersion as preconditions. The release must be
current with respect to its declaration and job, and the Secret is read back.
The job finishes successfully only when the actual declared public edges
present that certificate under normal TLS validation, return a healthy
probe, and the authorities report a declared serving address. If a challenge,
issuance, predecessor, or serving check fails, use its specific failure to
diagnose the next transition; never disable hostname or trust validation.
The ACME account files and key are not workflow artifacts or log output.

An HTTP 201 from the challenge API only means that a lease was stored. The
current publication path compiles it into the signed DNS release; it is not
an independent recovery transport. If the producers cannot advance a
verified baseline or the authorities do not publish the new value, the job
fails without replacing the Secret, even if the Secret is expired. Diagnose
the first missing DNS publication before retrying issuance.

### Independent TXT reader capability

An artifact-backed DNS reader can opt into a separate recovery lease with
`FUGUE_DNS_PLATFORM_ACME_LEASE_FILE` (an absolute path to the projected
document) and `FUGUE_DNS_PLATFORM_ACME_PUBLIC_KEY` (standard Base64 Ed25519 public
key). With neither setting the capability is disabled. No production
declaration currently turns it on.

The outer JSON contains Base64 `payload` and `signature`. The dedicated key
signs the literal bytes `fugue/platform-acme-txt/v1` followed by one NUL byte
and the decoded payload. The payload has `zone`, `release_id`, `parent_hash`,
`fence`, `issued_unix`, `expires_unix`, and `values`. Values are exact
DNS-01 digests. The lease is accepted only for the configured platform zone,
the exact previously verified local serving checkpoint, and the exact apex
challenge TXT question. It expires within 30 minutes and never outlives that
checkpoint. An explicit non-ACME record, conflicting CNAME or more specific
zone prevents the overlay. Other queries and the normal release and readiness
paths do not consult the lease.

This is a reader capability, not a renewal publisher or transport handoff.
An explicit initial `signer.json` declaration selects provisioning alone in
the wildcard lane. It does not order a certificate or write cluster state.
It generates a dedicated Ed25519 key in the runner's private state directory,
or reads the already provisioned generation. Only the public key and workflow
revision are reported, after successful sign/verify on an expired synthetic
lease for a reserved name. Scheduled renewal does not provision or rotate keys.
Before activation, pin that public key in the reader and writer declarations.
Activation still needs a namespace-scoped data projection and a verified
rollout that preserves existing authority and connections. Do not pass a
platform artifact signing key as the lease signer,
rewrite the serving checkpoint, or use the lease as a health check for
selecting a DNS backend.

An unselected reader can be installed in an existing DNS slot during an
incident. For such an installation, kubelet readiness and the slot's
component receipt prove that both listeners and an authenticated, unexpired
checkpoint are present. The live public-Service guard still prohibits
rolling a selected reader. An optional ConfigMap projection admits no lease
until it contains an envelope signed by the pinned key. The slot installation
does not select the Pod, publish a TXT response, or claim business readiness.

A separate first-add `readers-preview.json` can pin the resulting image,
workload, node and projection for each authority. The production runner
authenticates the exact checkpoint and verifies it has no existing Service or
EndpointSlice selection. A single random, non-CA, short-lived TXT lease per
reader is projected and observed directly over UDP and TCP, then removed.
The preview does not change public traffic or start a certificate order. Its
positive receipt is evidence for the TXT mechanism, not a serving receipt.

During an existing authoritative outage, a declared `acme_handoff` uses the
ordinary DNS transport release lane. It does not accept a timeout or a
non-authoritative response as proof of the declared failure. It authenticates
both checkpoints, requires identical signed DNS content, compares protected
wire responses over both protocols, and switches each public Service using its
original UID and a resource-version check. Diagnostic sockets are unchanged.
The job verifies a short signed TXT on the candidate and the public socket,
and reuses an established TCP connection during the change. A failed public
check restores the exact predecessor if it can still be verified.

After a separately verified public handoff, `readers-active.json` may declare
all authorities and the exact live listener Service UIDs and reader images.
The wildcard lane then checks the actual EndpointSlices and authenticated
runtime checkpoints before publishing per-reader leases. The hook checks every
public UDP/TCP authority for all live values in the current ACME order before
returning. The existing trust-chain, certificate names, matching private key,
Secret compare-and-swap and normal public HTTPS checks still apply.

## Shared public ingress reliability contract

Certificate rotation is scheduled maintenance, not disaster recovery. Start
renewal while the current certificate is still valid; verify the next
certificate and key against the platform names and a normal trust chain, stage
it without removing the old valid certificate, and verify the wire identity
from both public ingress sites. Rotation must not interrupt existing traffic.
An expiring or expired shared credential is a shared dependency failure, not
evidence that geographically separate servers provide independent recovery.

The long-term fast path must be preinstalled by the normal release workflow.
A runtime owner-authorized policy may select only already prepared candidates
with a current authenticated predecessor, permitted certificate fingerprints,
unchanged route/tenant authorization, and recent externally observed TLS,
SNI, Host and HTTP success. Selection must retain the existing public address
and existing connections, compare-and-swap the observed active identity,
verify actual dispatch, and otherwise leave the previous selection intact.
Runtime execution must not depend on GitHub, public business DNS, public
business HTTPS, or a new certificate issuance. A missing or unhealthy
candidate is an explicit unavailable state.

Acceptance targets are zero user-visible interruption for healthy certificate
rotation and P99 <= 10 s for new connections when an authorized healthy
alternative has already been staged. Measure from first observed ingress
failure to normal hostname-valid TLS and successful HTTPS on both sites.
Track recursive DNS failure caching separately. Exercise a missing release
runner, broken public DNS and failed business HTTPS in isolated rehearsals;
never use certificate trust bypass or an unverified route as an acceptance
signal. These are design requirements, not yet a measured production SLO.
