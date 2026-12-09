package store

import (
	"errors"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

const testCanonicalImageDigest = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

func TestImageStoreDoesNotAdvertiseAvailableWithoutCanonicalDigest(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "image-integrity")
	if _, err := s.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		ImageRef:        "registry.example/app:tag",
		CanonicalDigest: "",
		LifecycleState:  model.ImageLifecycleAvailable,
	}); !errors.Is(err, ErrCanonicalDigestRequired) {
		t.Fatalf("expected canonical digest validation error, got %v", err)
	}
	image, err := s.UpsertImage(model.Image{
		TenantID: tenant.ID,
		ImageRef: "registry.example/app:tag",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, image.LifecycleState == model.ImageLifecycleImporting, "expected digest-less image to remain importing, got %+v", image)
}

func TestImageStorePresentReplicaRequiresCanonicalDigest(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "image-integrity")
	image, err := s.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		ImageRef:        "registry.example/app:tag",
		CanonicalDigest: testCanonicalImageDigest,
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	if _, err := s.UpsertImageReplica(model.ImageReplica{
		ImageID:  image.ID,
		TenantID: image.TenantID,
		Status:   model.ImageReplicaStatusPresent,
		Digest:   "sha256:not-a-real-canonical-digest",
	}); !errors.Is(err, ErrCanonicalDigestRequired) {
		t.Fatalf("expected invalid replica digest to be rejected, got %v", err)
	}
	// A report that omits the digest is enriched from the verified image
	// identity; the resulting Present record is still content-addressed.
	replica, err := s.UpsertImageReplica(model.ImageReplica{
		ImageID:  image.ID,
		TenantID: image.TenantID,
		Status:   model.ImageReplicaStatusPresent,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, replica.Digest == testCanonicalImageDigest, "expected canonical replica digest, got %+v", replica)
}
