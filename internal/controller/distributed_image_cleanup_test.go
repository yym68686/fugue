package controller

import (
	"context"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestScheduleDistributedImagePruneUsesDiskLimitDeletePayloadWhenEnabled(t *testing.T) {
	t.Parallel()

	payload := scheduleDistributedImagePruneTestPayload(t, true)
	testkit.Requiref(t, payload["dry_run"] == "false", "dry_run = %q, want false", payload["dry_run"])
	testkit.Requiref(t, payload["allow_delete"] == "true", "allow_delete = %q, want true", payload["allow_delete"])
	testkit.Requiref(t, payload["image_ref"] == "registry.fugue.internal:5000/fugue-apps/demo:git-abc", "image_ref = %q", payload["image_ref"])
	testkit.Requiref(t, payload["digest"] == "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "digest = %q", payload["digest"])
	testkit.Requiref(t, payload["max_delete_bytes"] == "10Gi", "max_delete_bytes = %q, want 10Gi", payload["max_delete_bytes"])
}

func TestScheduleDistributedImagePruneKeepsDryRunWhenDisabled(t *testing.T) {
	t.Parallel()

	payload := scheduleDistributedImagePruneTestPayload(t, false)
	testkit.Requiref(t, payload["dry_run"] == "true", "dry_run = %q, want true", payload["dry_run"])
	testkit.Requiref(t, payload["allow_delete"] == "false", "allow_delete = %q, want false", payload["allow_delete"])
}

func TestApplyDistributedImageRetentionPlanSchedulesSingleReplicaAfterDeletingTransition(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Retention Transition Tenant")
	_, nodeSecret := testkit.Must2(stateStore.CreateNodeKey(tenant.ID, "default"))(t)
	updater, _ := testkit.Must2(stateStore.EnrollNodeUpdater(
		nodeSecret,
		"worker-1",
		"https://worker-1.example.com",
		nil,
		"machine-1",
		"fingerprint-worker-1",
		"v1",
		"join-v1",
		[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache},
	))(t)
	image := testkit.Must(stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		LifecycleState:  model.ImageLifecycleAvailable,
	}))(t)
	now := time.Now().UTC()
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        image.TenantID,
		AppID:           image.AppID,
		Digest:          image.CanonicalDigest,
		NodeID:          updater.MachineID,
		RuntimeID:       updater.RuntimeID,
		ClusterNodeName: updater.ClusterNodeName,
		CacheEndpoint:   "http://worker-1:5000",
		Status:          model.ImageReplicaStatusPresent,
		LastVerifiedAt:  &now,
	})), "upsert image replica")

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreMode:                "distributed",
			ImageStoreMinReplicas:         1,
			ImageStoreTargetReplicas:      1,
			ImageStorePruneEnabled:        true,
			ImageStorePruneMaxDeleteBytes: "10Gi",
		},
	}
	plan := model.DistributedImageRetentionPlan{DropImageIDs: []string{image.ID}}
	mustNoErr(t, svc.applyDistributedImageRetentionPlan(context.Background(), model.App{ID: image.AppID}, []model.Image{image}, plan, now))

	tasks := testkit.Must(stateStore.ListNodeUpdateTasks(image.TenantID, false, updater.ID, model.NodeUpdateTaskStatusPending))(t)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Payload["prune_reason"] != "unpinned-excess-replica" || tasks[0].Payload["image_id"] != image.ID), "expected one targeted retention prune task, got %+v", tasks)
	images := testkit.Must(stateStore.ListImages(model.ImageFilter{TenantID: image.TenantID, AppID: image.AppID}))(t)
	testkit.Requiref(t, !(len(images) != 1 || images[0].LifecycleState != model.ImageLifecycleDeleting), "expected deleting image after retention, got %+v", images)
	replicas := testkit.Must(stateStore.ListImageReplicas(model.ImageReplicaFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(replicas) != 1 || replicas[0].Status != model.ImageReplicaStatusStale), "expected stale replica after retention, got %+v", replicas)
}

func scheduleDistributedImagePruneTestPayload(t *testing.T, pruneEnabled bool) map[string]string {
	t.Helper()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Distributed Image Cleanup Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:git-abc",
		CanonicalDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	now := time.Now().UTC()
	for idx, name := range []string{"worker-1", "worker-2", "worker-3"} {
		updater, _ := testkit.Must2(stateStore.EnrollNodeUpdater(
			nodeSecret,
			name,
			"https://"+name+".example.com",
			nil,
			name,
			"fingerprint-"+name,
			"v1",
			"join-v1",
			[]string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache},
		))(t)
		if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
			ImageID:         image.ID,
			TenantID:        image.TenantID,
			AppID:           image.AppID,
			Digest:          image.CanonicalDigest,
			NodeID:          updater.MachineID,
			RuntimeID:       updater.RuntimeID,
			ClusterNodeName: updater.ClusterNodeName,
			CacheEndpoint:   "http://" + name + ":5000",
			Status:          model.ImageReplicaStatusPresent,
			LastVerifiedAt:  &now,
			SizeBytes:       int64(idx + 1),
		}); err != nil {
			t.Fatalf("upsert replica %s: %v", name, err)
		}
	}
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreMode:                "distributed",
			ImageStoreMinReplicas:         2,
			ImageStoreTargetReplicas:      2,
			ImageStorePruneEnabled:        pruneEnabled,
			ImageStorePruneMaxDeleteBytes: "10Gi",
		},
	}
	mustNoErr(t, svc.scheduleDistributedImagePrune(context.Background(), image))
	tasks := testkit.Must(stateStore.ListNodeUpdateTasks(image.TenantID, false, "", model.NodeUpdateTaskStatusPending))(t)
	testkit.Requiref(t, len(tasks) == 1, "tasks = %d, want 1: %+v", len(tasks), tasks)
	testkit.Requiref(t, tasks[0].Type == model.NodeUpdateTaskTypePruneImageCache, "task type = %q", tasks[0].Type)
	return tasks[0].Payload
}

func TestCleanupDeletedAppDistributedImagesRetiresUnreferencedImage(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	stateStore := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant_deleted_app")
	mustNoErr(t, stateStore.Init())
	image := testkit.Must(stateStore.UpsertImage(model.Image{
		ID:                       "img_deleted_app",
		TenantID:                 "tenant_deleted_app",
		AppID:                    "app_deleted",
		ImageRef:                 "registry.example/fugue-apps/deleted:old",
		CanonicalDigest:          "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd",
		LifecycleState:           model.ImageLifecycleAvailable,
		RequiredReplicaCount:     1,
		MinAvailableReplicaCount: 1,
	}))(t)
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImagePin(model.ImagePin{ImageID: image.ID, TenantID: image.TenantID, AppID: image.AppID, Reason: model.ImagePinReasonCurrentDeploy, MinReplicas: 1})), "upsert image pin")
	now := time.Now().UTC()
	lease := now.Add(time.Hour)
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID: image.ID, TenantID: image.TenantID, AppID: image.AppID,
		Digest: image.CanonicalDigest, ClusterNodeName: "worker-1",
		Status: model.ImageReplicaStatusPresent, LastVerifiedAt: &now, LeaseExpiresAt: &lease,
	})), "upsert image replica")

	svc := &Service{Store: stateStore, Config: config.ControllerConfig{ImageStoreMode: "distributed"}}
	mustNoErr(t, svc.cleanupDeletedAppDistributedImages(context.Background(), model.App{ID: image.AppID, TenantID: image.TenantID}))
	got := testkit.Must(stateStore.GetImage(image.ID, image.TenantID, false))(t)
	testkit.Requiref(t, got.LifecycleState == model.ImageLifecycleDeleting, "deleted app image lifecycle = %q, want deleting", got.LifecycleState)
	pins := testkit.Must(stateStore.ListImagePins(model.ImagePinFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
	testkit.Requiref(t, len(pins) == 0, "deleted app pins should be removed: %+v", pins)
	replicas := testkit.Must(stateStore.ListImageReplicas(model.ImageReplicaFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(replicas) != 1 || replicas[0].Status != model.ImageReplicaStatusStale || replicas[0].LastError != "retention_excess"), "retired image replica should be stale: %+v", replicas)
}

func TestCleanupDeletedAppDistributedImagesPreservesSharedPinnedImage(t *testing.T) {
	t.Parallel()

	const fixture = "image-evidence"
	stateStore := newStoreTestDatabase(t, fixture)
	seedControllerStoreTenant(t, fixture, "tenant_shared_app")
	mustNoErr(t, stateStore.Init())
	image := testkit.Must(stateStore.UpsertImage(model.Image{
		ID:              "img_shared_app",
		TenantID:        "tenant_shared_app",
		AppID:           "app_deleted",
		ImageRef:        "registry.example/fugue-apps/shared:current",
		CanonicalDigest: "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
		LifecycleState:  model.ImageLifecycleAvailable,
	}))(t)
	for _, appID := range []string{"app_deleted", "app_active"} {
		if _, err := stateStore.UpsertImagePin(model.ImagePin{ImageID: image.ID, TenantID: image.TenantID, AppID: appID, Reason: model.ImagePinReasonCurrentDeploy, MinReplicas: 1}); err != nil {
			t.Fatalf("upsert image pin for %s: %v", appID, err)
		}
	}

	svc := &Service{Store: stateStore, Config: config.ControllerConfig{ImageStoreMode: "distributed"}}
	mustNoErr(t, svc.cleanupDeletedAppDistributedImages(context.Background(), model.App{ID: "app_deleted", TenantID: image.TenantID}))
	got := testkit.Must(stateStore.GetImage(image.ID, image.TenantID, false))(t)
	testkit.Requiref(t, got.LifecycleState == model.ImageLifecycleAvailable, "shared pinned image lifecycle = %q, want available", got.LifecycleState)
	pins := testkit.Must(stateStore.ListImagePins(model.ImagePinFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
	testkit.Requiref(t, !(len(pins) != 1 || pins[0].AppID != "app_active"), "active app pin must remain: %+v", pins)
}

func TestDistributedImageRetentionSweepReplaysDeletedAppCleanup(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Deleted App Replay Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "deleted-app-replay", "")
	app := testkit.Must(stateStore.CreateApp(tenant.ID, project.ID, "old-app", "", model.AppSpec{Image: "registry.example/fugue-apps/old-app:current", Replicas: 1, RuntimeID: "runtime_managed_shared"}))(t)
	image := testkit.Must(stateStore.UpsertImage(model.Image{
		ID: "img_deleted_replay", TenantID: tenant.ID, AppID: app.ID,
		ImageRef: app.Spec.Image, CanonicalDigest: "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff",
		LifecycleState: model.ImageLifecycleLost, RequiredReplicaCount: 1, MinAvailableReplicaCount: 1,
	}))(t)
	testkit.NoErr(t, testkit.Err(stateStore.UpsertImagePin(model.ImagePin{ImageID: image.ID, TenantID: tenant.ID, AppID: app.ID, Reason: model.ImagePinReasonCurrentDeploy, MinReplicas: 1})), "upsert current pin")
	deleteOp := testkit.Must(stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDelete, AppID: app.ID}))(t)
	if _, found, err := stateStore.ClaimNextPendingOperation(); err != nil || !found {
		t.Fatalf("claim delete operation: found=%v err=%v", found, err)
	}
	testkit.NoErr(t, testkit.Err(stateStore.CompleteManagedOperation(deleteOp.ID, "/tmp/deleted-app.yaml", "deleted")), "complete delete operation")

	svc := &Service{Store: stateStore, Config: config.ControllerConfig{ImageStoreMode: "distributed"}}
	mustNoErr(t, svc.sweepDistributedImageRetention(context.Background()))
	got := testkit.Must(stateStore.GetImage(image.ID, tenant.ID, false))(t)
	testkit.Requiref(t, got.LifecycleState == model.ImageLifecycleDeleting, "replayed deleted-app image lifecycle = %q, want deleting", got.LifecycleState)
	pins := testkit.Must(stateStore.ListImagePins(model.ImagePinFilter{ImageID: image.ID, PlatformAdmin: true}))(t)
	testkit.Requiref(t, len(pins) == 0, "deleted-app replay must remove obsolete pins: %+v", pins)
	deletedApps := testkit.Must(stateStore.ListDeletedAppsMetadata("", true))(t)
	testkit.Requiref(t, !(len(deletedApps) != 1 || deletedApps[0].ID != app.ID), "deleted app metadata = %+v, want only %s", deletedApps, app.ID)
}
