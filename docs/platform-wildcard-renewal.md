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
Activation separately needs a protected signer, a namespace-scoped data
projection, and a verified rollout that preserves existing authority and
connections. Do not pass a platform artifact signing key as the lease signer,
rewrite the serving checkpoint, or use the lease as a health check for
selecting a DNS backend.
