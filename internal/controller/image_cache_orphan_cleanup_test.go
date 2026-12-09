package controller

import (
	"context"
	"encoding/json"
	"path/filepath"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/controller/internal/imagecacheprune"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestScheduleImageCacheInventoryReportsRequiresCapability(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	for _, item := range []struct {
		node         string
		capabilities []string
	}{
		{"worker-1", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypeReportImageCache}},
		{"worker-2", []string{"heartbeat", "tasks"}},
	} {
		if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, item.node, "https://"+item.node+".example.com", nil, item.node, "fingerprint-"+item.node, "v10", "join-v10", item.capabilities); err != nil {
			t.Fatalf("enroll updater %s: %v", item.node, err)
		}
	}
	svc := &Service{
		Store:  stateStore,
		Config: config.ControllerConfig{ImageCacheInventoryEnabled: true},
	}
	mustNoErr(t, svc.scheduleImageCacheInventoryReports(context.Background()))
	mustNoErr(t, svc.scheduleImageCacheInventoryReports(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Type != model.NodeUpdateTaskTypeReportImageCache || tasks[0].ClusterNodeName != "worker-1"), "unexpected tasks: %+v", tasks)
}

func TestScheduleOrphanImageCachePruneObservePersistsPlanOnly(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache}); err != nil {
		t.Fatalf("enroll updater: %v", err)
	}
	upsertControllerImageCacheManifest(t, stateStore)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeObserve,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	plans, err := stateStore.ListImageCachePrunePlans(model.ImageCachePrunePlanFilter{Mode: model.ImageCachePruneModeObserve})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plans) != 1 || plans[0].CandidateManifestCount != 1), "unexpected plans: %+v", plans)
	if plans[0].PlanHash == "" || len(plans[0].Candidates) != 0 || len(plans[0].ProtectedManifests) != 0 || len(plans[0].SkippedManifests) != 0 || len(plans[0].UnreferencedBlobs) != 0 {
		t.Fatalf("automatic observe plan persisted unbounded detail: %+v", plans[0])
	}
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 0, "observe mode created tasks: %+v", tasks)
}

func TestScheduleOrphanImageCachePruneDryRunCreatesNonDeletingTask(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache}); err != nil {
		t.Fatalf("enroll updater: %v", err)
	}
	upsertControllerImageCacheManifest(t, stateStore)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDryRun,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Type != model.NodeUpdateTaskTypePruneImageCache), "unexpected tasks: %+v", tasks)
	if tasks[0].Payload["dry_run"] != "true" || tasks[0].Payload["allow_delete"] != "false" || tasks[0].Payload["targets_json"] == "" {
		t.Fatalf("unexpected prune payload: %+v", tasks[0].Payload)
	}
	plans, err := stateStore.ListImageCachePrunePlans(model.ImageCachePrunePlanFilter{Mode: model.ImageCachePruneModeDryRun})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plans) != 1 || plans[0].PlanHash == "" || len(plans[0].Candidates) != 0 || len(plans[0].ProtectedManifests) != 0 || len(plans[0].SkippedManifests) != 0 || len(plans[0].UnreferencedBlobs) != 0), "automatic dry-run plan persisted unbounded detail: %+v", plans)
	testkit.Require(t, !(tasks[0].Payload["prune_plan_id"] != plans[0].ID || tasks[0].Payload["plan_hash"] != plans[0].PlanHash), "scheduled task lost its persisted full-plan binding")
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	again, err := stateStore.ListImageCachePrunePlans(model.ImageCachePrunePlanFilter{Mode: model.ImageCachePruneModeDryRun})
	testkit.Requiref(t, !(err != nil || len(again) != 1), "active-task pass appended another plan: %d %v", len(again), err)
}

func TestScheduleOrphanImageCachePruneDeleteCreatesLimitedDeletingTask(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret, fixture := newImageCacheControllerTestStoreWithPath(t)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache}); err != nil {
		t.Fatalf("enroll updater: %v", err)
	}
	upsertControllerImageCacheManifest(t, stateStore)
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID:        "tenant_1",
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
		LifecycleState:  model.ImageLifecycleDeleted,
	}); err != nil {
		t.Fatalf("upsert explicitly deleted image generation: %v", err)
	}
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDelete,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "104857600",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Type != model.NodeUpdateTaskTypePruneImageCache), "unexpected tasks: %+v", tasks)
	if tasks[0].Payload["dry_run"] != "false" ||
		tasks[0].Payload["allow_delete"] != "true" ||
		tasks[0].Payload["max_delete_bytes"] != "104857600" ||
		tasks[0].Payload["prune_reason"] != "image-cache-orphan" {
		t.Fatalf("unexpected prune payload: %+v", tasks[0].Payload)
	}
	// Automatic plan persistence keeps only a summary. The execution request
	// must retain the admitted retirement age after candidate details are dropped.
	if got := tasks[0].Payload["min_manifest_age"]; got != "15m0s" {
		t.Fatalf("retired generation execution age = %q, want 15m0s", got)
	}
	var targets []map[string]string
	mustNoErr(t, json.Unmarshal([]byte(tasks[0].Payload["targets_json"]), &targets))
	testkit.Requiref(t, !(len(targets) != 1 || targets[0]["repo"] != "fugue-apps/demo"), "unexpected targets: %+v", targets)
}

func TestScheduleOrphanImageCachePruneDeleteRefusesUntrackedManifest(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache}); err != nil {
		t.Fatalf("enroll updater: %v", err)
	}
	upsertControllerImageCacheManifest(t, stateStore)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDelete,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 0, "untracked manifest created a destructive prune task: %+v", tasks)
	plans, err := stateStore.ListImageCachePrunePlans(model.ImageCachePrunePlanFilter{Mode: model.ImageCachePruneModeDelete})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plans) != 1 || plans[0].ProtectionSummary["unsafe candidate reason missing_control_plane_image"] != 1), "expected an observable but non-deletable untracked candidate, got %+v", plans)
}

func TestScheduleOrphanImageCachePruneDeleteKeepsUnsafeManifestOutOfBlobOnlyTask(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache}); err != nil {
		t.Fatalf("enroll updater: %v", err)
	}
	upsertControllerImageCacheManifest(t, stateStore)
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:                "machine-1",
		ClusterNodeName:       "worker-1",
		RuntimeID:             "runtime-1",
		ObservedAt:            time.Now().UTC(),
		Status:                "filesystem_pressure",
		FilesystemUsedPercent: 91,
		UnreferencedBlobCount: 1,
		UnreferencedBlobBytes: 1 << 30,
		UnreferencedBlobs: []model.ImageCachePruneBlobCandidate{{
			Digest:             "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
			SizeBytes:          1 << 30,
			PlannedDeleteBytes: 1 << 30,
			Reason:             "unreferenced_blob",
		}},
	}, nil); err != nil {
		t.Fatalf("upsert blob inventory: %v", err)
	}
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDelete,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Payload["allow_delete"] != "true" || tasks[0].Payload["include_unreferenced_blobs"] != "true"), "expected one deleting blob task, got %+v", tasks)
	if tasks[0].Payload["targets_json"] != "[]" {
		t.Fatalf("unsafe manifest leaked into automatic delete targets: %+v", tasks[0].Payload)
	}
}

func TestScheduleOrphanImageCachePrunePrioritizesPressureAndDoesNotLetPendingStallGlobal(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	coldUpdater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-cold", "https://worker-cold.example.com", nil, "machine-cold", "fingerprint-worker-cold", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache})
	mustNoErr(t, err)
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-pressure", "https://worker-pressure.example.com", nil, "machine-pressure", "fingerprint-worker-pressure", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache}); err != nil {
		t.Fatalf("enroll pressure updater: %v", err)
	}
	now := time.Now().UTC()
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:                "machine-cold",
		ClusterNodeName:       "worker-cold",
		RuntimeID:             "runtime-cold",
		ObservedAt:            now,
		Status:                "reported",
		UnreferencedBlobCount: 1,
		UnreferencedBlobBytes: 1 << 30,
		UnreferencedBlobs: []model.ImageCachePruneBlobCandidate{{
			Digest:             "sha256:1111111111111111111111111111111111111111111111111111111111111111",
			SizeBytes:          1 << 30,
			PlannedDeleteBytes: 1 << 30,
			Reason:             "unreferenced_blob",
		}},
	}, nil); err != nil {
		t.Fatalf("upsert cold inventory: %v", err)
	}
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:                "machine-pressure",
		ClusterNodeName:       "worker-pressure",
		RuntimeID:             "runtime-pressure",
		ObservedAt:            now,
		Status:                "filesystem_pressure",
		FilesystemUsedPercent: 91,
		UnreferencedBlobCount: 1,
		UnreferencedBlobBytes: 8 << 30,
		UnreferencedBlobs: []model.ImageCachePruneBlobCandidate{{
			Digest:             "sha256:2222222222222222222222222222222222222222222222222222222222222222",
			SizeBytes:          8 << 30,
			PlannedDeleteBytes: 8 << 30,
			Reason:             "unreferenced_blob",
		}},
	}, nil); err != nil {
		t.Fatalf("upsert pressure inventory: %v", err)
	}
	if _, err := stateStore.CreateNodeUpdateTask(controllerImageCachePrunePrincipal(), coldUpdater.ID, coldUpdater.ClusterNodeName, coldUpdater.RuntimeID, model.NodeUpdateTaskTypePruneImageCache, map[string]string{
		"prune_reason": "image-cache-orphan",
	}); err != nil {
		t.Fatalf("create existing pending prune task: %v", err)
	}
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDelete,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	var pressureTask *model.NodeUpdateTask
	for idx := range tasks {
		if tasks[idx].Type == model.NodeUpdateTaskTypePruneImageCache && tasks[idx].ClusterNodeName == "worker-pressure" {
			pressureTask = &tasks[idx]
			break
		}
	}
	testkit.Requiref(t, pressureTask != nil, "expected a pressure-node prune task despite existing pending task, got %+v", tasks)
	testkit.Requiref(t, !(pressureTask.Payload["candidate_blob_bytes"] != "8589934592" ||
		pressureTask.Payload["include_unreferenced_blobs"] != "true" ||
		pressureTask.Payload["max_delete_bytes"] != "1073741824"), "unexpected pressure prune payload: %+v", pressureTask.Payload)
}

func TestControllerImageCacheProtectsDigestWorkloadRef(t *testing.T) {
	t.Parallel()

	digest := "sha256:570d3b2870631111111111111111111111111111111111111111111111111111"
	protected := controllerImageCacheProtectedSet{
		availableRefs:        map[string]struct{}{},
		lostRefs:             map[string]struct{}{},
		deletedRefs:          map[string]struct{}{},
		pinnedRefs:           map[string]struct{}{},
		liveRefs:             map[string]struct{}{},
		taskRefs:             map[string]struct{}{},
		minReplicaRefs:       map[string]struct{}{},
		replicaCandidateRefs: map[string][]controllerImageCacheReplicaCandidate{},
	}
	addControllerImageKeys(protected.liveRefs, controllerImageReferenceKeys("registry.fugue.internal:5000/fugue-apps/demo@"+digest, "")...)
	created := time.Now().UTC().Add(-48 * time.Hour)
	candidate := (&Service{}).controllerImageCacheCandidate(model.ImageCacheManifest{
		Repo:              "fugue-apps/demo",
		Target:            "fugue-live-570d3b2870631",
		Digest:            digest,
		ManifestSizeBytes: 100,
		TotalBlobBytes:    500,
		CreatedAtObserved: &created,
		LastSeenAt:        created,
		Present:           true,
	}, protected, time.Now().UTC())
	testkit.Requiref(t, !(!candidate.Protected || candidate.SkipReason != "current_workload"), "expected digest workload ref to protect cache manifest, got %+v", candidate)
}

func TestControllerImageCachePrunePlanProtectsAliasesSharingLiveDigest(t *testing.T) {
	t.Parallel()

	stateStore, _ := newImageCacheControllerTestStore(t)
	digest := "sha256:570d3b2870631111111111111111111111111111111111111111111111111111"
	created := time.Now().UTC().Add(-48 * time.Hour)
	now := time.Now().UTC()
	node := model.ImageCacheNodeInventory{
		NodeID:          "machine-1",
		ClusterNodeName: "worker-1",
		RuntimeID:       "runtime-1",
		CacheEndpoint:   "http://worker-1:5000",
		ManifestCount:   2,
		ObservedAt:      now,
		Status:          "reported",
	}
	if _, err := stateStore.UpsertImageCacheInventory(node, []model.ImageCacheManifest{
		{
			ImageRef:          "registry.fugue.internal:5000/fugue-apps/demo:current",
			Repo:              "fugue-apps/demo",
			Target:            "current",
			Digest:            digest,
			TotalBlobBytes:    500,
			ReferencedBlobs:   []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
			LastSeenAt:        now,
			CreatedAtObserved: &created,
			Present:           true,
		},
		{
			Repo:              "fugue-apps/demo",
			Target:            digest,
			Digest:            digest,
			TotalBlobBytes:    500,
			ReferencedBlobs:   []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
			LastSeenAt:        now,
			CreatedAtObserved: &created,
			Present:           true,
		},
	}); err != nil {
		t.Fatalf("upsert image cache inventory: %v", err)
	}
	liveRef := "registry.fugue.internal:5000/fugue-apps/demo:current"
	protected := controllerImageCacheProtectedSet{
		liveRefs:          map[string]struct{}{},
		workloadRefsByRef: map[string][]string{},
	}
	liveKeys := controllerImageReferenceKeys(liveRef, "")
	addControllerImageKeys(protected.liveRefs, liveKeys...)
	addControllerImageDetails(protected.workloadRefsByRef, liveKeys, liveRef)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	plan, err := svc.computeControllerImageCachePrunePlan(context.Background(), node, protected, model.ImageCachePruneModeObserve)
	mustNoErr(t, err)
	testkit.Requiref(t, !(plan.CandidateManifestCount != 0 || plan.ProtectedManifestCount != 2), "expected both digest aliases protected, got %+v", plan)
	testkit.Requiref(t, !(plan.ProtectionSummary["current_workload"] != 1 || plan.ProtectionSummary["shared_digest_protected_alias"] != 1), "unexpected protection summary: %+v", plan.ProtectionSummary)
	var digestAlias *model.ImageCachePruneCandidate
	for idx := range plan.ProtectedManifests {
		if plan.ProtectedManifests[idx].Target == digest {
			digestAlias = &plan.ProtectedManifests[idx]
			break
		}
	}
	testkit.Requiref(t, !(digestAlias == nil || digestAlias.SkipReason != "shared_digest_protected_alias" || len(digestAlias.MatchedWorkloadRefs) != 1), "expected digest alias to inherit live workload protection, got %+v", digestAlias)
	if targets := imagecacheprune.Targets(plan.Candidates, 10); len(targets) != 0 {
		t.Fatalf("protected digest group produced prune targets: %+v", targets)
	}
}

func TestControllerImageCacheDoesNotProtectSameRepoHistoryWithCurrentTag(t *testing.T) {
	t.Parallel()

	currentDigest := "sha256:570d3b2870631111111111111111111111111111111111111111111111111111"
	oldDigest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	protected := controllerImageCacheProtectedSet{
		availableRefs:        map[string]struct{}{},
		lostRefs:             map[string]struct{}{},
		deletedRefs:          map[string]struct{}{},
		pinnedRefs:           map[string]struct{}{},
		liveRefs:             map[string]struct{}{},
		taskRefs:             map[string]struct{}{},
		minReplicaRefs:       map[string]struct{}{},
		imageIDsByRef:        map[string][]string{},
		pinIDsByRef:          map[string][]string{},
		taskIDsByRef:         map[string][]string{},
		workloadRefsByRef:    map[string][]string{},
		replicaIDsByRef:      map[string][]string{},
		replicaCandidateRefs: map[string][]controllerImageCacheReplicaCandidate{},
	}
	addControllerImageKeys(protected.liveRefs, controllerImageReferenceKeys("registry.fugue.internal:5000/fugue-apps/demo@"+currentDigest, "")...)
	created := time.Now().UTC().Add(-48 * time.Hour)
	candidate := (&Service{}).controllerImageCacheCandidate(model.ImageCacheManifest{
		Repo:              "fugue-apps/demo",
		Target:            "old",
		Digest:            oldDigest,
		ManifestSizeBytes: 100,
		TotalBlobBytes:    500,
		CreatedAtObserved: &created,
		LastSeenAt:        created,
		Present:           true,
	}, protected, time.Now().UTC())
	testkit.Requiref(t, !(candidate.Protected || candidate.Reason == ""), "expected same-repo historical tag to be a prune candidate, got %+v", candidate)
}

func TestScheduleOrphanImageCachePruneDeleteAllowsStaleReplicaCandidateReasons(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret, fixture := newImageCacheControllerTestStoreWithPath(t)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	if _, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache}); err != nil {
		t.Fatalf("enroll updater: %v", err)
	}
	digest := "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        "tenant_1",
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: digest,
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        image.TenantID,
		AppID:           image.AppID,
		Digest:          digest,
		NodeID:          "machine-1",
		RuntimeID:       "runtime-1",
		ClusterNodeName: "worker-1",
		Status:          model.ImageReplicaStatusStale,
	}); err != nil {
		t.Fatalf("upsert stale replica: %v", err)
	}
	now := time.Now().UTC()
	for _, node := range []string{"worker-2", "worker-3"} {
		if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
			ImageID:         image.ID,
			TenantID:        image.TenantID,
			AppID:           image.AppID,
			Digest:          digest,
			ClusterNodeName: node,
			Status:          model.ImageReplicaStatusPresent,
			LastVerifiedAt:  &now,
		}); err != nil {
			t.Fatalf("upsert healthy replica: %v", err)
		}
	}
	upsertControllerImageCacheManifestWithDigest(t, stateStore, digest)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDelete,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "104857600",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	plans, err := stateStore.ListImageCachePrunePlans(model.ImageCachePrunePlanFilter{Mode: model.ImageCachePruneModeDelete})
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plans) != 1 || plans[0].CandidateSummary["stale_replica"] != 1), "expected persisted unsafe plan, got %+v", plans)
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, len(tasks) == 1, "expected stale replica candidate to create one prune task, got %+v", tasks)
}

func TestScheduleOrphanImageCachePruneSkipsWhenPruneAlreadyActive(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	updater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache})
	mustNoErr(t, err)
	upsertControllerImageCacheManifest(t, stateStore)
	if _, err := stateStore.CreateNodeUpdateTask(controllerImageCachePrunePrincipal(), updater.ID, "", "", model.NodeUpdateTaskTypePruneImageCache, map[string]string{
		"prune_reason": "manual-canary",
	}); err != nil {
		t.Fatalf("create active prune task: %v", err)
	}
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDelete,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "104857600",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	tasks, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(tasks) != 1 || tasks[0].Payload["prune_reason"] != "manual-canary"), "expected only existing prune task, got %+v", tasks)
}

func TestScheduleOrphanImageCachePrunePausesAfterControllerFailure(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret, fixture := newImageCacheControllerTestStoreWithPath(t)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	updater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache})
	mustNoErr(t, err)
	upsertControllerImageCacheManifest(t, stateStore)
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID: "tenant_1", AppID: "app_1",
		ImageRef:       "registry.fugue.internal:5000/fugue-apps/demo:old",
		LifecycleState: model.ImageLifecycleDeleted,
	}); err != nil {
		t.Fatal(err)
	}
	task, err := stateStore.CreateNodeUpdateTask(controllerImageCachePrunePrincipal(), updater.ID, "", "", model.NodeUpdateTaskTypePruneImageCache, map[string]string{
		"prune_reason": "image-cache-orphan",
	})
	mustNoErr(t, err)
	if _, err := stateStore.ClaimNodeUpdateTask(task.ID, updater.ID); err != nil {
		t.Fatalf("claim prune task: %v", err)
	}
	if _, err := stateStore.CompleteNodeUpdateTask(task.ID, updater.ID, model.NodeUpdateTaskStatusFailed, "failed", "post inventory failed"); err != nil {
		t.Fatalf("fail prune task: %v", err)
	}
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneMode:                  model.ImageCachePruneModeDelete,
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxTargetsPerNode:     10,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "104857600",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	mustNoErr(t, svc.scheduleOrphanImageCachePrune(context.Background()))
	pending, err := stateStore.ListNodeUpdateTasks("", true, "", model.NodeUpdateTaskStatusPending)
	mustNoErr(t, err)
	testkit.Requiref(t, len(pending) == 0, "failed controller prune did not halt automation: %+v", pending)
}

func TestControllerImageCachePruneDoesNotHaltAfterPreExecutionRefusal(t *testing.T) {
	t.Parallel()

	stateStore, nodeSecret := newImageCacheControllerTestStore(t)
	updater, _, err := stateStore.EnrollNodeUpdater(nodeSecret, "worker-1", "https://worker-1.example.com", nil, "machine-1", "fingerprint-worker-1", "v10", "join-v10", []string{"heartbeat", "tasks", model.NodeUpdateTaskTypePruneImageCache})
	mustNoErr(t, err)
	task, err := stateStore.CreateNodeUpdateTask(controllerImageCachePrunePrincipal(), updater.ID, "", "", model.NodeUpdateTaskTypePruneImageCache, map[string]string{
		"prune_reason": "image-cache-orphan",
	})
	mustNoErr(t, err)
	if _, err := stateStore.FailNodeUpdateTask(task.ID, updater.ID, controllerImageCacheRefusedBeforeExecutionResult, "task is stale"); err != nil {
		t.Fatalf("refuse prune task: %v", err)
	}
	svc := &Service{Store: stateStore}
	failed, err := svc.controllerImageCacheAutomaticPruneFailedTasks()
	mustNoErr(t, err)
	testkit.Requiref(t, len(failed) == 0, "pre-execution refusal permanently halted automation: %+v", failed)
}

func TestControllerImageCachePrunePlanClassifiesStaleReplica(t *testing.T) {
	t.Parallel()

	stateStore, _, fixture := newImageCacheControllerTestStoreWithPath(t)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	digest := "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        "tenant_1",
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: digest,
		LifecycleState:  model.ImageLifecycleAvailable,
	})
	mustNoErr(t, err)
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         image.ID,
		TenantID:        image.TenantID,
		AppID:           image.AppID,
		Digest:          digest,
		NodeID:          "machine-1",
		RuntimeID:       "runtime-1",
		ClusterNodeName: "worker-1",
		Status:          model.ImageReplicaStatusStale,
	}); err != nil {
		t.Fatalf("upsert stale replica: %v", err)
	}
	now := time.Now().UTC()
	for _, node := range []string{"worker-2", "worker-3"} {
		if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
			ImageID:         image.ID,
			TenantID:        image.TenantID,
			AppID:           image.AppID,
			Digest:          digest,
			ClusterNodeName: node,
			Status:          model.ImageReplicaStatusPresent,
			LastVerifiedAt:  &now,
		}); err != nil {
			t.Fatalf("upsert healthy replica: %v", err)
		}
	}
	upsertControllerImageCacheManifestWithDigest(t, stateStore, digest)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	protected, err := svc.controllerImageCacheProtectedSet(context.Background())
	mustNoErr(t, err)
	node := model.ImageCacheNodeInventory{NodeID: "machine-1", RuntimeID: "runtime-1", ClusterNodeName: "worker-1"}
	plan, err := svc.computeControllerImageCachePrunePlan(context.Background(), node, protected, model.ImageCachePruneModeObserve)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plan.Candidates) != 1 || plan.Candidates[0].Reason != "stale_replica"), "expected stale replica candidate, got %+v", plan)
}

func TestControllerImageCacheActiveAppDoesNotProtectDeletingGeneration(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Active App Retention Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "demo", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:            "registry.fugue.internal:5000/fugue-apps/demo:current",
		ImageMirrorLimit: 1,
		Replicas:         1,
	})
	mustNoErr(t, err)
	currentDigest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	oldDigest := "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:current",
		CanonicalDigest: currentDigest,
		LifecycleState:  model.ImageLifecycleAvailable,
	}); err != nil {
		t.Fatalf("upsert current image: %v", err)
	}
	oldImage, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenant.ID,
		AppID:           app.ID,
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: oldDigest,
		LifecycleState:  model.ImageLifecycleDeleting,
	})
	mustNoErr(t, err)
	if _, err := stateStore.UpsertImageReplica(model.ImageReplica{
		ImageID:         oldImage.ID,
		TenantID:        tenant.ID,
		AppID:           app.ID,
		Digest:          oldDigest,
		NodeID:          "machine-1",
		RuntimeID:       "runtime-1",
		ClusterNodeName: "worker-1",
		Status:          model.ImageReplicaStatusStale,
	}); err != nil {
		t.Fatalf("upsert stale replica: %v", err)
	}
	upsertControllerImageCacheManifestWithDigest(t, stateStore, oldDigest)

	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "10Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	protected, err := svc.controllerImageCacheProtectedSet(context.Background())
	mustNoErr(t, err)
	if _, ok := protected.protectedBlobDigests[currentDigest]; !ok {
		t.Fatal("active app current image digest was not protected")
	}
	if _, ok := protected.protectedBlobDigests[oldDigest]; ok {
		t.Fatal("active app deleting image digest was over-protected")
	}
	node := model.ImageCacheNodeInventory{NodeID: "machine-1", RuntimeID: "runtime-1", ClusterNodeName: "worker-1"}
	plan, err := svc.computeControllerImageCachePrunePlan(context.Background(), node, protected, model.ImageCachePruneModeObserve)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plan.Candidates) != 1 || plan.Candidates[0].Reason != "deleted_image_generation" || plan.Candidates[0].Protected), "expected deleting generation candidate, got %+v", plan)
}

func TestControllerImageCachePrunePlanClassifiesDeletedGeneration(t *testing.T) {
	t.Parallel()

	stateStore, _, fixture := newImageCacheControllerTestStoreWithPath(t)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	digest := "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID:        "tenant_1",
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: digest,
		LifecycleState:  model.ImageLifecycleDeleted,
	}); err != nil {
		t.Fatalf("upsert deleted image: %v", err)
	}
	upsertControllerImageCacheManifestWithDigest(t, stateStore, digest)
	svc := &Service{
		Store: stateStore,
		Config: config.ControllerConfig{
			ImageStoreOrphanPruneGracePeriod:           time.Hour,
			ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
			ImageStoreOrphanPruneMinReplicaCount:       1,
			ImageCacheInventoryTTL:                     2 * time.Hour,
		},
	}
	protected, err := svc.controllerImageCacheProtectedSet(context.Background())
	mustNoErr(t, err)
	node := model.ImageCacheNodeInventory{NodeID: "machine-1", RuntimeID: "runtime-1", ClusterNodeName: "worker-1"}
	plan, err := svc.computeControllerImageCachePrunePlan(context.Background(), node, protected, model.ImageCachePruneModeObserve)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(plan.Candidates) != 1 || plan.Candidates[0].Reason != "deleted_image_generation"), "expected deleted generation candidate, got %+v", plan)
}

func TestControllerImageCachePrunePlanRetiresAuthorizedManifestGraph(t *testing.T) {
	t.Parallel()

	stateStore, _, fixture := newImageCacheControllerTestStoreWithPath(t)
	seedControllerStoreTenant(t, fixture, "tenant_1")
	const (
		parentDigest = "sha256:1111111111111111111111111111111111111111111111111111111111111111"
		childDigest  = "sha256:2222222222222222222222222222222222222222222222222222222222222222"
	)
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID:        "tenant_1",
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/graph:parent",
		CanonicalDigest: parentDigest,
		LifecycleState:  model.ImageLifecycleDeleting,
	}); err != nil {
		t.Fatalf("upsert deleting graph root: %v", err)
	}
	created := time.Now().UTC().Add(-48 * time.Hour)
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID: "machine-1", ClusterNodeName: "worker-1", RuntimeID: "runtime-1",
		ObservedAt: time.Now().UTC(), Status: "reported", ManifestCount: 2,
	}, []model.ImageCacheManifest{
		{
			Repo: "fugue-apps/graph", Target: "parent", Digest: parentDigest,
			ReferencedManifests: []string{childDigest}, CreatedAtObserved: &created,
			LastSeenAt: time.Now().UTC(), Present: true,
		},
		{
			Repo: "fugue-apps/graph", Target: childDigest, Digest: childDigest,
			CreatedAtObserved: &created, LastSeenAt: time.Now().UTC(), Present: true,
		},
	}); err != nil {
		t.Fatalf("upsert manifest graph: %v", err)
	}
	svc := &Service{Store: stateStore, Config: config.ControllerConfig{
		ImageStoreOrphanPruneGracePeriod: time.Hour, ImageStoreOrphanPruneMaxDeleteBytesPerNode: "1Gi",
		ImageStoreOrphanPruneMinReplicaCount: 1, ImageCacheInventoryTTL: 2 * time.Hour,
	}}
	protected, err := svc.controllerImageCacheProtectedSet(context.Background())
	mustNoErr(t, err)
	plan, err := svc.computeControllerImageCachePrunePlan(context.Background(), model.ImageCacheNodeInventory{
		NodeID: "machine-1", ClusterNodeName: "worker-1", RuntimeID: "runtime-1",
	}, protected, model.ImageCachePruneModeObserve)
	mustNoErr(t, err)
	testkit.Requiref(t, len(plan.Candidates) == 2, "expected root and child candidates, got %+v", plan)
	for _, candidate := range plan.Candidates {
		testkit.Requiref(t, !(candidate.Protected || candidate.Reason != "deleted_image_generation"), "manifest graph member was not authorized with its root: %+v", candidate)
	}
}

func newImageCacheControllerTestStore(t *testing.T) (*store.Store, string) {
	t.Helper()
	stateStore, nodeSecret, _ := newImageCacheControllerTestStoreWithPath(t)
	return stateStore, nodeSecret
}

func newImageCacheControllerTestStoreWithPath(t *testing.T) (*store.Store, string, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "postgres-fixture")
	stateStore := newStoreTestDatabase(t, path)
	tenant := mustCreateTenant(t, stateStore, "Image Cache Controller Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	return stateStore, nodeSecret, path
}

func upsertControllerImageCacheManifest(t *testing.T, stateStore *store.Store) {
	t.Helper()
	upsertControllerImageCacheManifestWithDigest(t, stateStore, "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa")
}

func upsertControllerImageCacheManifestWithDigest(t *testing.T, stateStore *store.Store, digest string) {
	t.Helper()
	created := time.Now().UTC().Add(-48 * time.Hour)
	if _, err := stateStore.UpsertImageCacheInventory(model.ImageCacheNodeInventory{
		NodeID:          "machine-1",
		ClusterNodeName: "worker-1",
		RuntimeID:       "runtime-1",
		CacheEndpoint:   "http://worker-1:5000",
		ManifestCount:   1,
		ObservedAt:      time.Now().UTC(),
		Status:          "reported",
	}, []model.ImageCacheManifest{{
		Repo:              "fugue-apps/demo",
		Target:            "old",
		Digest:            digest,
		ManifestSizeBytes: 100,
		TotalBlobBytes:    500,
		ReferencedBlobs:   []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
		CreatedAtObserved: &created,
		LastSeenAt:        time.Now().UTC(),
		Present:           true,
	}}); err != nil {
		t.Fatalf("upsert image cache inventory: %v", err)
	}
}
