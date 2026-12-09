package controller

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func TestVerifiedReplicaRestoresLostImageWithoutResurrectingRetirement(t *testing.T) {
	st := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, st, "image-recovery")
	im, err := st.UpsertImage(model.Image{TenantID: tenant.ID, AppID: "app_fixture", ImageRef: "registry.example/demo:v1", CanonicalDigest: "sha256:" + strings.Repeat("a", 64), LifecycleState: model.ImageLifecycleLost, RequiredReplicaCount: 1})
	mustNoErr(t, err)
	now := time.Now().UTC()
	lease := now.Add(time.Hour)
	_, err = st.UpsertImageReplica(model.ImageReplica{ImageID: im.ID, TenantID: im.TenantID, Digest: im.CanonicalDigest, RuntimeID: "runtime_fixture", ClusterNodeName: "worker", CacheEndpoint: "http://worker:5000", Status: model.ImageReplicaStatusPresent, LastVerifiedAt: &now, LeaseExpiresAt: &lease})
	mustNoErr(t, err)
	svc := &Service{Store: st}
	mustNoErr(t, svc.ensureImageReplicaPolicyWithEligibility(context.Background(), im, imageReplicationEligibility{}))
	got, err := st.GetImage(im.ID, "", true)
	testkit.Require(t, !(err != nil || got.LifecycleState != model.ImageLifecycleAvailable), "fresh verification did not restore available image", got.LifecycleState, err)
	for _, state := range []string{model.ImageLifecycleDeleting, model.ImageLifecycleDeleted} {
		got.LifecycleState = state
		if _, err = st.UpsertImage(got); err != nil {
			t.Fatal(err)
		}
		svc.restoreLostDistributedImageFromLocations(im, []model.ImageLocation{{TenantID: im.TenantID, Digest: im.CanonicalDigest, Status: model.ImageLocationStatusPresent, LastSeenAt: &now}})
		current, err := st.GetImage(im.ID, "", true)
		testkit.Require(t, !(err != nil || current.LifecycleState != state), "stale lost snapshot resurrected retirement", current.LifecycleState, err)
	}
}
