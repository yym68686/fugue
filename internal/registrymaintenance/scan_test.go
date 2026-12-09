package registrymaintenance

import (
	"fugue/internal/testkit"
	"os"
	"path/filepath"
	"testing"
)

func TestScanCountsManifestReachableAndUnreferencedBlobs(t *testing.T) {
	root := t.TempDir()
	configDigest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	layerDigest := "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	manifestDigest := "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	orphanDigest := "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"

	writeBlob(t, root, configDigest, []byte(`{"architecture":"amd64"}`))
	writeBlob(t, root, layerDigest, []byte("layer"))
	writeBlob(t, root, manifestDigest, []byte(`{"config":{"digest":"`+configDigest+`"},"layers":[{"digest":"`+layerDigest+`"}]}`))
	writeBlob(t, root, orphanDigest, []byte("orphan"))

	revisionPath := filepath.Join(root, "repositories", "fugue-apps", "demo", "_manifests", "revisions", "sha256", manifestDigest[7:], "link")
	testkit.NoErr(t, os.MkdirAll(filepath.Dir(revisionPath), 0o755), "mkdir revision")
	testkit.NoErr(t, os.WriteFile(revisionPath, []byte(manifestDigest), 0o600), "write revision")

	result, err := Scan(root, nil)
	testkit.NoErrf(t, err, "scan: %v", err)
	testkit.Requiref(t, !(result.BlobCount != 4 || result.ReferencedBlobCount != 3 || result.UnreferencedBlobCount != 1), "unexpected scan result: %+v", result)
	testkit.Requiref(t, result.UnreferencedBlobBytes == int64(len("orphan")), "expected orphan bytes %d, got %+v", len("orphan"), result)
}

func TestScanAddsWorkloadDigestToKeepSet(t *testing.T) {
	root := t.TempDir()
	manifestDigest := "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	layerDigest := "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	writeBlob(t, root, layerDigest, []byte("kept-layer"))
	writeBlob(t, root, manifestDigest, []byte(`{"layers":[{"digest":"`+layerDigest+`"}]}`))

	result, err := Scan(root, []string{manifestDigest})
	testkit.NoErrf(t, err, "scan: %v", err)
	testkit.Requiref(t, !(result.KeepDigestCount != 1 || result.MissingKeepDigestCount != 0 || result.UnreferencedBlobCount != 0), "unexpected keep-set result: %+v", result)
}

func TestScanDoesNotTraverseLayerBlobsAsManifests(t *testing.T) {
	root := t.TempDir()
	configDigest := "sha256:1111111111111111111111111111111111111111111111111111111111111111"
	layerDigest := "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	manifestDigest := "sha256:3333333333333333333333333333333333333333333333333333333333333333"
	orphanDigest := "sha256:4444444444444444444444444444444444444444444444444444444444444444"

	writeBlob(t, root, configDigest, []byte(`{"architecture":"amd64"}`))
	writeBlob(t, root, layerDigest, []byte(`{"layers":[{"digest":"`+orphanDigest+`"}]}`))
	writeBlob(t, root, orphanDigest, []byte("orphan"))
	writeBlob(t, root, manifestDigest, []byte(`{"config":{"digest":"`+configDigest+`"},"layers":[{"digest":"`+layerDigest+`"}]}`))

	revisionPath := filepath.Join(root, "repositories", "fugue-apps", "demo", "_manifests", "revisions", "sha256", manifestDigest[7:], "link")
	testkit.NoErr(t, os.MkdirAll(filepath.Dir(revisionPath), 0o755), "mkdir revision")
	testkit.NoErr(t, os.WriteFile(revisionPath, []byte(manifestDigest), 0o600), "write revision")

	result, err := Scan(root, nil)
	testkit.NoErrf(t, err, "scan: %v", err)
	testkit.Requiref(t, !(result.ReferencedBlobCount != 3 || result.UnreferencedBlobCount != 1), "scan should not traverse layer JSON as a manifest: %+v", result)
	testkit.Requiref(t, result.UnreferencedBlobBytes == int64(len("orphan")), "expected orphan bytes %d, got %+v", len("orphan"), result)
}

func TestScanTreatsMissingDistributionRootAsEmptyRegistry(t *testing.T) {
	storageRoot := t.TempDir()
	root := filepath.Join(storageRoot, "docker", "registry", "v2")

	result, err := Scan(root, nil)
	testkit.NoErrf(t, err, "scan missing distribution root: %v", err)
	testkit.Requiref(t, !(result.BlobCount != 0 || result.ManifestRevisionCount != 0 || result.UnreferencedBlobCount != 0), "expected empty registry result, got %+v", result)
	testkit.Requiref(t, result.StorageCapacityBytes != 0, "expected filesystem usage to be populated: %+v", result)
}

func TestScanFailsForMissingNonDistributionRoot(t *testing.T) {
	root := filepath.Join(t.TempDir(), "missing")

	if _, err := Scan(root, nil); err == nil {
		t.Fatalf("expected missing non-distribution root to fail")
	}
}

func writeBlob(t *testing.T, root, digest string, data []byte) {
	t.Helper()
	hexDigest := digest[7:]
	path := filepath.Join(root, "blobs", "sha256", hexDigest[:2], hexDigest, "data")
	testkit.NoErr(t, os.MkdirAll(filepath.Dir(path), 0o755), "mkdir blob")
	testkit.NoErr(t, os.WriteFile(path, data, 0o600), "write blob")
}
