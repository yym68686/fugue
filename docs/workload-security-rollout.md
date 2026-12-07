# Workload identity and file API rollout gates

This document describes the containment release and its remaining acceptance gates. A Git commit or a green build is not a serving receipt.

## Identity transition

The app identity record is control-plane state, not editable deployment configuration. `self` grants status metadata and, when enrolled, reads from the app's own business volume. `child_manager` additionally grants lifecycle operations for directly created children. The child association and app row are committed together. Child creation can request new app-owned storage but does not confer any grant to attach existing or project-shared storage. Every identity policy update changes the generation; previously issued tokens fail the next authentication after the update commits. Requests already authenticated or operations already accepted are not retroactively cancelled. Credentials have no newly introduced expiry or renewal requirement.

The containment release deliberately rejects all legacy workload tokens. Existing workloads that relied on those tokens will lose control-plane access. Before re-enabling a consumer:

1. Inventory clients that actually consume an injected identity. Verify identities and app relationships by immutable app IDs, tenant/project IDs, and authoritative creation records, not names or name prefixes.
2. Add explicit, audited enrollment for the gateway and any compatibility grants. Existing children must be proven from trusted creation evidence or separately authorized; never adopt arbitrary same-project apps. A template grant should expose only the approved image reference and necessary nonsecret metadata. Template mutation, if required, needs its own explicit authority. A child workspace grant must bind the exact managed child and an authorized business storage root, and must not grant other controller access.
3. Deliver the newly issued token via the consumer's secret configuration. Verify the gateway workflow using only capabilities explicitly granted to it. Do not give a workload a broad tenant or platform key as a workaround.
4. Verify the exact serving revision rejects old credentials. Use disposable fixtures to verify enrollment, same-project sibling denial, single-app revocation, and child creation, restart and deletion without inheriting manager rights.

## Filesystem transition

The API supports read-only enrollment for a platform-selected business directory on an exact running Pod and container. The node executor requires an exclusive whole-volume CSI `ReadWriteOncePod` mount and current evidence for the enrolled container and storage. Legacy `ReadWriteOnce` claims, shared storage and subpath mounts do not qualify. The API will not run commands in an application container to read files, and ordinary file mutations remain unavailable.

The API loads its opt-in configuration at startup from a control-owned Secret volume identified by `FUGUE_APP_FILESYSTEM_READ_PROJECTION`. The projection contains `enrollments.json` (schema `fugue.app-filesystem-read/v1`), `signing.seed` (raw Ed25519 seed), `ca.crt` and the API client's `tls.crt` and `tls.key`. Each enrollment binds the exact target and project, Pod name, container mount path, mount ID, node private address and certificate audience. Node-side policy independently binds the same Pod and mount to the exact storage object. Change or withdraw node-side policy before serving a replacement container; a cached API projection cannot authorize a replacement. An absent or invalid projection leaves reads disabled.

Before activating the projection in production, verify a disposable enrolled workload through the public API and exercise a Pod replacement and policy withdrawal. Use the exact released binaries and confirm audited access to the fixture, denial for a sibling workload and cleanup. Production application enrollments require their own verified storage and identity bindings.

## File audit transition

The API emits a server-generated `X-Request-ID`; `GET /v1/audit-events?request_id=<id>` retrieves matching visible records. A successful read is withheld if its audit cannot be persisted. A write begins only after its durable start record. A lost acknowledgement or unavailable terminal audit returns `filesystem_outcome_unknown`, is not retried, and leaves a request ID for investigation. A start without a terminal record is unresolved. Persisted metadata contains identifiers, authorization basis and outcomes, not payloads or credentials. On audit failure the fallback log records the request ID and result class without backend error strings.

Use the repository's declarative production workflow. Verify the exact live predecessor, schema readiness, rollout, and the observable behavior of that revision separately. A green build or rollout alone does not verify consumer migration or protected file access.
