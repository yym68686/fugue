# Event-driven Edge qualification

The production Worker continues to serve ordinary HTTP, QUIC, cache and policy traffic. The separate qualification command runs an isolated HTTPS listener on loopback. It never registers itself with Front, emits a production readiness receipt or makes a DNS change. No live Service is moved to this path. Public selection requires a production endpoint issuer, verified certificate lifecycle, live release and consumer evidence, drain and rollback. A Service address alone cannot authorize a persistent origin connection.

## Running the isolated path

Use a finite Linux memory cgroup shared by the policy process and its HAProxy 3.2 child with Lua enabled. The cgroup mount must expose their combined memory and pressure counters. The lab supplies the binary on PATH. The regular production image has no dependency on HAProxy. Mount the usual Edge identity, signed route cache and route verifier keyring. Provide the following private files under a dedicated directory with mode 0600.

| File | Authority |
| --- | --- |
| endpoint.pub | Pinned 32-byte Ed25519 verification key of the independent endpoint authority |
| endpoints.json | Array of signed grants as defined in internal/edge/event_config.go |
| ca.pem | Dedicated trust root for origin instance certificates |
| tls.pem | Listener certificate chain and private key covering the selected route names |

```sh
fugue-edge qualify-event-plane "$private_dir" 127.0.0.1:9443
FUGUE_TEST_HAPROXY_BINARY="$(command -v haproxy)" go test -count=1 ./internal/edge -run TestEvent
```

Both signatures are required. A grant binds the node, group, route proof, route generation, decision, immutable endpoint UID, address, TLS instance name, CA digest, issue time and expiry. The TLS issuer must enforce per-instance names. Do not assign a shared wildcard leaf to the origin. Grant lifetimes and the clock margin follow the existing origin binding policy. Only a current, single-release, streaming HTTPS mesh target without a cache or upload policy is eligible. Direct Service routes, candidate bundles, excluded nodes, hosted reservations, ambiguous paths and internal forwarding headers fail closed. Use disposable, synthetic routes and test data.

HAProxy terminates TLS and multiplexes directly to a verified HTTP/2 backend. Its Lua filter never copies request payloads into the policy socket. The private metadata protocol returns a pool identifier and a unique transaction ID. Resource grants are shared fairly across tenants. Upload completion releases one buffer charge, final origin headers return dispatch capacity and the terminal receipt settles byte usage once. Delivery retries carry only receipt metadata. There is no application retry or fallback after dispatch. On authority changes the old pool stops admitting new work and allows existing work to drain within the Worker deadline. A changed instance or TLS generation needs a fresh process. A lost final receipt remains outstanding and causes drain failure. This in-memory qualification protocol cannot substitute for durable billing or activation evidence.

## Qualification gates

Check the exact command and filters against a real proxy. Verify signed publication replay, endpoint replacement, upload EOM after early response, duplicate receipts, client aborts, isolation of protected headers and no POST replay. For capacity tests measure the policy process and proxy together including transient drain memory. Keep the client and origin synthetic. Record concurrent streams separately from TCP connections. Measure both steady low-rate SSE and synchronized traffic, and account for the production node's existing runtime, kernel, DNS, image, certificate, rollback, and daemon costs before making a capacity claim.

The existing HTTP/3 listener and readiness-gated Alt-Svc remain on the production path. This loopback path strips origin announcements. Its results do not attest HTTP/3 capacity or production multi-domain rollout.
