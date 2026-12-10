package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

const testCanonicalImageDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestImageStoreDoesNotAdvertiseAvailableWithoutCanonicalDigest(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "image-integrity")
	testkit.ErrIs(t, testkit.Err(s.UpsertImage(model.Image{TenantID: tenant.ID, ImageRef: "registry.example/app:tag", CanonicalDigest: "", LifecycleState: model.ImageLifecycleAvailable})), ErrCanonicalDigestRequired, "expected canonical digest validation error")
	image := testkit.Must(s.UpsertImage(model.Image{TenantID: tenant.ID, ImageRef: "registry.example/app:tag"}))(t)
	testkit.Requiref(t, image.LifecycleState == model.ImageLifecycleImporting, "expected digest-less image to remain importing, got %+v", image)
}

func TestImageStorePresentReplicaRequiresCanonicalDigest(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "image-integrity")
	image := testkit.Must(s.UpsertImage(model.Image{TenantID: tenant.ID, ImageRef: "registry.example/app:tag", CanonicalDigest: testCanonicalImageDigest, LifecycleState: model.ImageLifecycleAvailable}))(t)
	testkit.ErrIs(t, testkit.Err(s.UpsertImageReplica(model.ImageReplica{ImageID: image.ID, TenantID: image.TenantID, Status: model.ImageReplicaStatusPresent, Digest: "sha256:not-a-real-canonical-digest"})), ErrCanonicalDigestRequired, "expected invalid replica digest to be rejected")
	// A report that omits the digest is enriched from the verified image
	// identity; the resulting Present record is still content-addressed.
	replica := testkit.Must(s.UpsertImageReplica(model.ImageReplica{ImageID: image.ID, TenantID: image.TenantID, Status: model.ImageReplicaStatusPresent}))(t)
	testkit.Requiref(t, replica.Digest == testCanonicalImageDigest, "expected canonical replica digest, got %+v", replica)
}
