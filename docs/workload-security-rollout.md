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

App filesystem API access enforces separate boundaries for workload credentials and tenant/admin console credentials:

- **Workload credentials (`ActorTypeWorkload`)** execute exclusively through the digest-verified static Linux helper (`cmd/fugue-fs-helper`, backed by `internal/workspacefs`) inside the platform-owned `fugue-workspace` sidecar container, which mounts only the application's non-secret persistent business storage without the workload container's environment variables or secret mounts. Workload credentials never fall back to main-container `exec` and cannot access container rootfs or stateless apps without persistent business storage. `self` credentials may read only their own application's isolated business storage, and `child_manager` credentials may additionally read and mutate isolated business storage on directly created child applications verified through `WorkloadControlsChild`. Same-project sibling access is denied with `403` and recorded in the audit log with `X-Request-ID`.
- **Tenant owner and platform admin credentials** use the isolated `fugue-workspace` `openat2` helper whenever the requested path resolves inside non-secret persistent business storage mounts (including the default root on apps with persistent storage). For stateless apps without persistent business storage or explicit live container rootfs paths outside persistent mounts, tenant/admin requests run against the app's main container with `filesystemProtectedPath` (`/proc`, `/sys`, `/dev`, `/run/fugue`, `/var/run/fugue`, `/run/secrets`, `/var/run/secrets`, SSH keys, reserved platform state dirs, and `secret: true` files/mounts), `filesystemNoLinksGuard`, scope enforcement (`app.write`/`app.deploy` for mutations), and full `X-Request-ID` audit persistence. Containers without a POSIX shell (`sh`) return `422`.

All path resolution, directory listing, file reads, file writes, directory creation, and deletions inside the isolated helper use Linux `openat2` with `RESOLVE_BENEATH | RESOLVE_NO_SYMLINKS | RESOLVE_NO_MAGICLINKS | RESOLVE_NO_XDEV` on pinned directory and inode descriptors, rejecting symbolic links, hard-linked regular files (`nlink != 1`), cross-mount traversal, and reserved platform state directories (`.fugue-workspace-state`, `.fugue-persistent-storage-state`). If the isolated helper binary is absent, all file endpoints fail closed with `503`.

## File audit transition

The API emits a server-generated `X-Request-ID`; `GET /v1/audit-events?request_id=<id>` retrieves matching visible records. A successful read is withheld if its audit cannot be persisted. A write begins only after its durable start record. A lost acknowledgement or unavailable terminal audit returns `filesystem_outcome_unknown`, is not retried, and leaves a request ID for investigation. A start without a terminal record is unresolved. Persisted metadata contains identifiers, authorization basis and outcomes, not payloads or credentials. On audit failure the fallback log records the request ID and result class without backend error strings.

Use the repository's declarative production workflow. Verify the exact live predecessor, schema readiness, rollout, and the observable behavior of that revision separately. A green build or rollout alone does not verify consumer migration or protected file access.
