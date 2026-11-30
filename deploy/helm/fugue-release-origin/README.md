# Fugue release artifact origin

This chart provisions an OCI origin for platform release images. It serves
anonymous pulls over verified TLS. Publish only images eligible for all
clients that can reach the reader. The chart provisions a ClusterIP Service.
Configure the site's independent DNS and routing for the final hostname so
both kubelets and Guardian can reach it. Set `clusterIP` when that
configuration pins a reserved Service IP. When adopting an existing
Service, read back its assigned IP and use that same value. Runtime nodes
must resolve the registry from their host network, where containerd runs.

Use a dedicated namespace and retained `ReadWriteOncePod` CSI claim. Verify
the bound volume uses reclaim policy `Retain` and keep an independent copy of
the retained OCI artifacts so recovery can rebuild the registry. Size the
claim for the platform release history. Use `nodeSelector` when the CSI
driver can attach volumes only on selected nodes. The chart mounts a pre-existing
`kubernetes.io/tls` Secret for the final hostname. The certificate chain
must be trusted by kubelets, Guardian and the bootstrap host. The storage
driver must support the configured pod filesystem group (`10000`).

Render or install the chart using the independent bootstrap operator's kubeconfig:

```sh
helm upgrade --install release-origin deploy/helm/fugue-release-origin \
  --namespace release-origin \
  --set tlsSecret=release-origin-tls,existingClaim=release-origin-data \
  --wait
```

The Service accepts reads on port 443. Only the authenticated Kubernetes
intake operator requires `pods/portforward` in this namespace. Keep that
permission and access to pods, the TLS Secret and the volume outside CI.
Open the intake on a trusted operator workstation:

```sh
kubectl -n release-origin port-forward --address 127.0.0.1 \
  deployment/release-origin 5001:5001
```

In that tunnel, the intake listens on `http://127.0.0.1:5001`. Copy sealed
source images by digest, preserving the complete OCI manifest or index and
its platform blobs. Tag each retained copy with its source digest using
`fugue-recovery-sha256-<hex>`. Close the tunnel after intake. The intake
purges abandoned uploads and rejects deletion of completed content. The
HTTPS process mounts the artifact volume read-only. Readiness checks the TLS
listener. Pull each pinned artifact by digest through the published hostname
to check the volume and the full read path.

Use the native control CLI to verify the current and rollback images and
their exact sealed release identities before any production rehome. The
release journal and Guardian still govern approval and execution. The
origin's stored images provide input to that process.

### K3s pulls while GitHub is disconnected

The bootstrapper can render node configuration for legacy GHCR image names
that are still present in workload objects, operator catalogs or saved
recovery inputs. Retain the exact OCI graph under
`runtime-recovery/<GHCR repository path>` on the independent origin first.
For example, `ghcr.io/example/component@sha256:…` resolves to the same digest
under `runtime-recovery/example/component`. K3s rewrites the repository path
and preserves the digest or tag. Inventory both workload templates and their
generating configuration. Replace mutable tags with the running digests
through their approved control paths before disabling GHCR fallback.

```sh
fugue-release-bootstrap render-k3s-registry-mirror REGISTRY NODE_CA_FILE registries
fugue-release-bootstrap render-k3s-registry-mirror REGISTRY NODE_CA_FILE config
```

Pass the independent TLS hostname, with a port if needed, as `REGISTRY`.
`NODE_CA_FILE` is the absolute CA path on each enrolled node. Append the
absolute path of that node's existing `registries.yaml` to both commands
when present. For a direct pull from the origin using the reviewed digest,
the `trust` mode renders only the TLS enrollment into `registries.yaml`
while preserving all existing mirrors. The full renderer preserves TLS
entries outside this enrollment and requires the exact `sha256:<hex>` of the
existing file as a final argument if it already defines other mirrors.
Review the effect on each first because
K3s disables default endpoint fallback for every configured mirror.
Wildcard mirrors require separate configuration. Save generated registry
files with the same access restrictions as the input, which can contain
registry credentials. The first command renders `registries.yaml`.
The second renders the corresponding K3s configuration drop-in. The
commands read local files and write to standard output.

Before applying the pair, verify node DNS and TLS reachability and confirm
the origin can start after node failure without pulling any of its own
dependencies from GHCR. Install both files and the reviewed CA as part of
the authorized node cutover. After reloading K3s, test a cold pull of an
approved digest and verify a missing digest attempts only the independent
origin with GitHub routes blocked. Repeat on each eligible node before
using it in the production disconnection exercise.

For a local check with Helm, Docker, Ruby, jq and OpenSSL, run
`bash deploy/helm/fugue-release-origin/smoke-test.sh`.
