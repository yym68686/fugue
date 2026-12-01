# Registry rehome admission

This chart hosts Guardian's one-intent HTTPS admission service independently
of the Fugue API. The service checks the exact Deployment update against the
signed claim and owner approval using a dedicated read-only PostgreSQL login.
By default the Pod has no Kubernetes credentials. The chart grants no provider role
and does not register a webhook or alter the protected workload.
The listener does not start without the exact recorded owner approval.
Readiness and an exact provider dry-run verify that the approval is still
current. Neither creates or replaces a claim.

Install the chart with `active=false,standby=false` to reserve an internal Service address.
Use a dedicated namespace with Restricted Pod Security admission. Read back
the assigned ClusterIP and choose the TLS endpoint that the Kubernetes API
server can actually reach. Pin that endpoint and its certificate identity
in the existing Guardian enrollment. Keep `clusterIP` unset for dynamic
allocation, or set it to the reserved address on later renders.

To verify connectivity before collecting an exact owner approval, set
`standby=true,active=false` with the pinned Guardian image, measured
`apiServerPeers` and `databasePeers`, and a separate `inputsSecret`. Use the
same TLS and journal file names as active mode, except replace `admission.json`
with `standby.json` containing only the four file paths, `listenAddress`, and
`admissionEndpoint` described below. The journal profile does not need owner
keys for this probe. Use a dedicated TLS-authenticated PostgreSQL connection;
the login needs schema USAGE and SELECT on `intents`, `approvals`,
`resource_baselines`, `execution_claims` and `execution_results`. It must have
no elevated attributes, role memberships, or grants to modify the journal.

From a permitted API-server source, connect over TLS using the pinned CA and
service name: `/standbyz` must return `standby: no admission authority`; both
`/healthz` and a POST to `/registry-rehome-admission` must return 404. Do not
register a webhook in standby. Standby readiness does not satisfy active
admission, enrollment, writer revocation, or approval gates.

Once an exact intent and approval are recorded, set `active=true` and populate
the digest-pinned Guardian image, `intentDigest`, `approvalDigest` and
`inputsSecret`; explicitly unset `standby`. The values `apiServerPeers` and `databasePeers` are Kubernetes
NetworkPolicy peers. Set them to the measured API-server source and the
enrolled PostgreSQL endpoint. The service DNS egress rule is for K3s CoreDNS.
Use the target node constraints when only some nodes trust the release origin.

Prepare the existing Secret outside GitHub with these six keys. Never put
the Secret or its contents in Git or Helm values.

| Key | Purpose |
| --- | --- |
| `admission.json` | Existing `registry-rehome-admission` profile |
| `journal.json` | Pinned PostgreSQL TLS profile and trusted owner public keys |
| `admission-ca.crt` | Certificate authority for the admission listener |
| `tls.crt` | Serving leaf and any required chain |
| `tls.key` | Serving leaf private key |
| `database-ca.crt` | TLS root referenced by the journal database connection |

In `admission.json`, use `/private/journal.json`, `/private/admission-ca.crt`,
`/private/tls.crt` and `/private/tls.key` for the file inputs. Use
`0.0.0.0:8443` as the listener and the enrolled HTTPS URL as
`admissionEndpoint`. Point the PostgreSQL connection's `sslrootcert` at
`/private/database-ca.crt`. The Secret projection is read by a non-root
init container and staged with mode 0600 into a memory-backed volume.
Use a new Secret name for a new or rotated profile so that the Pod restarts
with the intended inputs.

For a version-2 permissions-companion review, the optional
`permissions.enabled=true` profile uses an independent, statically bound
Kubernetes bearer-token reader. Supply `permissions.apiPeers` and
`permissions.apiPort` for the pinned API endpoint, and a separate
`permissions.archiveSecret` containing the exact sealed-release.json
archive. Both Secret names must be managed outside GitHub. This chart
supports archives that fit the Kubernetes Secret size limit. Larger
archives require a separately provisioned private read-only archive mount.
Add a `permissions.kubeconfig` key to the existing input Secret and use
the following optional object in admission.json:

```json
{
  "permissions": {
    "kubeconfig": "/private/permissions.kubeconfig",
    "context": "permissions-reader",
    "archiveFile": "/private/sealed-release.json",
    "archiveDigest": "sha256:<verified archive digest>"
  }
}
```

The Kubernetes credential must allow only named GETs for the enrolled
namespace, companion objects and corresponding freeze policies/bindings.
The transport refuses non-GET requests. The admission service confirms
the pinned namespace and all static permission objects and freezes before
checking journal authorization for each requested update. This verification
does not itself authorize the version-2 dispatcher or settlement path,
revoke legacy credentials, or establish that all API servers enforce the
same policies.

Keep the plain freeze in force while verifying HTTPS reachability and
webhook invocation by every API endpoint. Only after the existing cutover
gate confirms revocation and drainage should the temporary writer exception
be enabled. Remove the webhook and close the temporary writer's access
before deactivating the service, and retain the settled receipt independently.
