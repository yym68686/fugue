# Fugue release artifact origin

This chart provisions an OCI origin for platform release images. It serves
anonymous pulls over verified TLS. Publish only images eligible for all
clients that can reach the reader. The chart provisions a ClusterIP Service.
Configure the site's independent DNS and routing for the final hostname so
both kubelets and Guardian can reach it.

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

For a local check with Helm, Docker, Ruby, jq and OpenSSL, run
`bash deploy/helm/fugue-release-origin/smoke-test.sh`.
