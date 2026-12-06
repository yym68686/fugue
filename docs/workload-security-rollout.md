# Workload identity and file API rollout gates

This document describes the containment release and its remaining acceptance gates. A Git commit or a green build is not a serving receipt.

## Identity transition

The app identity record is control-plane state, not editable deployment configuration. `self` is metadata-only. `child_manager` grants lifecycle operations only to directly created children. The child association and app row are committed together. Child creation can request new app-owned storage but does not confer any grant to attach existing or project-shared storage. Every identity policy update changes the generation; previously issued tokens fail the next authentication after the update commits. Requests already authenticated or operations already accepted are not retroactively cancelled. Credentials have no newly introduced expiry or renewal requirement.

The containment release deliberately rejects all legacy workload tokens. Existing workloads that relied on those tokens will lose control-plane access. Before re-enabling a consumer:

1. Inventory clients that actually consume an injected identity. Verify identities and app relationships by immutable app IDs, tenant/project IDs, and authoritative creation records, not names or name prefixes.
2. Add explicit, audited enrollment for the gateway and any compatibility grants. Existing children must be proven from trusted creation evidence or separately authorized; never adopt arbitrary same-project apps. A template grant should expose only the approved image reference and necessary nonsecret metadata. Template mutation, if required, needs its own explicit authority. A child workspace grant must bind the exact managed child and an authorized business storage root, and must not grant other controller access.
3. Deliver the newly issued token via the consumer's secret configuration. Verify the gateway workflow using only capabilities explicitly granted to it. Do not give a workload a broad tenant or platform key as a workaround.
4. Verify the exact serving revision rejects old credentials. Use disposable fixtures to verify enrollment, same-project sibling denial, single-app revocation, and child creation, restart and deletion without inheriting manager rights.

## Filesystem transition

The generic Kubernetes exec runner is not an isolated filesystem capability. Until a production executor is wired to a platform-selected business volume and provides kernel-enforced link and mount restrictions for listing, reads, and mutations, all app filesystem API operations return 503 after authorization and are audited. There is no shell fallback. This intentionally makes console/CLI app file browsing and editing unavailable across runtimes; do not narrow the behavior by project or app name.

The tested `workspacefs` read primitive opens a handle under a trusted business volume with kernel-enforced link and mount restrictions, but is not wired to the runtime API and does not yet provide secure listing or mutation operations. It is not sufficient to enable any file API route.

Publish a platform-controlled helper that mounts only allowed business storage, without inheriting the target workload's environment, PID namespace, or credential mounts. Bind its identity and storage layout to the selected live workload at dispatch. Use pinned descriptors for path resolution and the operation itself, including directory listing and mutations. Keep platform state outside the browsable storage root. If the required isolation capability is missing, the affected operation must fail closed; quantify the affected workloads before enforcing that behavior. Ordinary shell execution within an application container must not provide a fallback for the new policy.

## File audit transition

The API emits a server-generated `X-Request-ID`; `GET /v1/audit-events?request_id=<id>` retrieves matching visible records. A successful read is withheld if its audit cannot be persisted. A write begins only after its durable start record. A lost acknowledgement or unavailable terminal audit returns `filesystem_outcome_unknown`, is not retried, and leaves a request ID for investigation. A start without a terminal record is unresolved. Persisted metadata contains identifiers, authorization basis and outcomes, not payloads or credentials. On audit failure the fallback log records the request ID and result class without backend error strings.

Use the repository's declarative production workflow. Verify the exact live predecessor, schema readiness, rollout, and the observable behavior of that revision separately. A green build or rollout alone does not verify consumer migration or protected file access.
