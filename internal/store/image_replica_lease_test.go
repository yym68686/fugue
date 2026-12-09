package store

import (
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestMarkStaleImageReplicasHonorsLeaseBeforeVerifyFallback(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "image-replica-lease")
	image, err := s.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_lease",
		ImageRef:        "registry.example/fugue-apps/lease:current",
		CanonicalDigest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	verifiedAt := now.Add(-time.Hour)
	leaseExpiresAt := now.Add(time.Hour)
	if _, err := s.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        image.TenantID,
		AppID:           image.AppID,
		Digest:          image.CanonicalDigest,
		ClusterNodeName: "worker-lease",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &verifiedAt,
		LeaseExpiresAt:  &leaseExpiresAt,
	}); err != nil {
		t.Fatalf("upsert leased replica: %v", err)
	}

	stale, err := s.MarkStaleImageReplicas(now, now.Add(-10*time.Minute))
	mustNoErr(t, err)
	testkit.Requiref(t, stale == 0, "valid lease must prevent staleness, got %d", stale)
	stale, err = s.MarkStaleImageReplicas(now.Add(2*time.Hour), now.Add(2*time.Hour-10*time.Minute))
	mustNoErr(t, err)
	testkit.Requiref(t, stale == 1, "expired lease should become stale, got %d", stale)
}
