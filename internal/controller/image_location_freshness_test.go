package controller

import (
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPresentImageLocationsFallsBackWhenAppScopedEvidenceIsExpired(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	stateStore := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant_shared")
	mustNoErr(t, stateStore.Init())
	const imageRef = "registry.example/fugue-apps/shared:current"
	reconcileNow := time.Now().UTC().Add(3 * time.Hour)
	staleSeenAt := reconcileNow.Add(-3 * time.Hour)
	freshSeenAt := reconcileNow.Add(-5 * time.Minute)
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        "tenant_shared",
		AppID:           "app_current",
		ImageRef:        imageRef,
		Digest:          "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		ClusterNodeName: "worker-old",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &staleSeenAt,
	})), "upsert stale app location")
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImageLocation(model.ImageLocation{
		TenantID:        "tenant_shared",
		AppID:           "app_other",
		ImageRef:        imageRef,
		Digest:          "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
		ClusterNodeName: "worker-fresh",
		Status:          model.ImageLocationStatusPresent,
		LastSeenAt:      &freshSeenAt,
	})), "upsert fresh shared location")

	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{ImageCacheInventoryTTL: 2 * time.Hour},
		now:    func() time.Time { return reconcileNow },
	}
	locations := testkit.Must(svc.presentImageLocations(model.App{ID: "app_current", TenantID: "tenant_shared"}, imageRef))(t)
	testkit.Requiref(t, !(len(locations) != 1 || locations[0].ClusterNodeName != "worker-fresh"), "expected fresh tenant-scoped fallback, got %+v", locations)
}
