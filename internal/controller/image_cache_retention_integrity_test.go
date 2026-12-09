package controller

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestControllerImageCachePruneProtectsActiveImageDigestBlob(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Retention Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "Retention Project", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "active", "", model.AppSpec{
		Image:     "registry.pull.example/fugue-apps/demo:current",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	digest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        "registry.push.example/fugue-apps/demo:current",
		CanonicalDigest: digest,
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        tenant.ID,
		AppID:           app.ID,
		Digest:          digest,
		NodeID:          "node-1",
		RuntimeID:       "runtime_managed_shared",
		ClusterNodeName: "worker-1",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  timePointer(time.Now().UTC()),
	}); err != nil {
		t.Fatalf("create active replica: %v", err)
	}
	now := time.Now().UTC()
	cacheNode, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:          "node-1",
		RuntimeID:       "runtime_managed_shared",
		ClusterNodeName: "worker-1",
		ObservedAt:      now,
		UnreferencedBlobs: []model.ImageCachePruneBlobCandidate{{
			Digest:    digest,
			SizeBytes: 1024,
		}},
	}, nil)
	mustNoErr(t, err)
	_ = cacheNode
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageCacheInventoryTTL:           2 * time.Hour,
			ImageStoreOrphanPruneGracePeriod: time.Nanosecond,
		},
		registryPushBase: "registry.push.example",
		registryPullBase: "registry.pull.example",
	}
	_, err = svc.controllerImageCacheProtectedSet(context.Background())
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "live image reference scan incomplete")), "expected incomplete live scan to block protection snapshot, got %v", err)
}
