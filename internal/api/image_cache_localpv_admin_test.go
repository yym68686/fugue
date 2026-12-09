package api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/localpvsafety"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestImageCacheInventoryAndDryRunPrunePlanAPI(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Image Cache Admin Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	_, adminSecret := mustCreateAPIKey(t, stateStore, tenant.ID, "platform-admin", []string{"platform.admin"})
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	updaterToken := enrollImageCacheTestUpdater(t, server, nodeSecret)

	old := time.Now().UTC().Add(-48 * time.Hour).Format(time.RFC3339)
	report := performJSONRequest(t, server, http.MethodPost, "/v1/node-updater/image-cache/inventory", updaterToken, map[string]any{
		"endpoint":             "http://worker-1:5000",
		"cluster_node":         "worker-1",
		"manifest_total_count": 1,
		"disk": map[string]any{
			"total_bytes": 1000,
			"free_bytes":  200,
			"cache_bytes": 300,
		},
		"manifests": []map[string]any{{
			"repo":                       "fugue-apps/demo",
			"target":                     "old",
			"digest":                     "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			"manifest_size_bytes":        50,
			"total_blob_bytes":           500,
			"referenced_blobs":           []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
			"referenced_manifests":       []string{"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
			"created_at_observed":        old,
			"present":                    true,
			"unique_blob_bytes_observed": 500,
		}},
	})
	mustStatus(t, report, http.StatusOK)

	forbidden := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory", updaterToken, nil)
	mustStatus(t, forbidden, http.StatusForbidden)

	inventory := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, inventory, http.StatusOK)
	var inventoryResponse struct {
		Nodes     []model.ImageCacheNodeInventory `json:"nodes"`
		Manifests []model.ImageCacheManifest      `json:"manifests"`
	}
	mustDecodeJSON(t, inventory, &inventoryResponse)
	testkit.Requiref(t, !(len(inventoryResponse.Nodes) != 1 || inventoryResponse.Nodes[0].ManifestCount != 1 || len(inventoryResponse.Manifests) != 1), "unexpected inventory response: %+v", inventoryResponse)
	if len(inventoryResponse.Manifests[0].ReferencedManifests) != 1 ||
		inventoryResponse.Manifests[0].ReferencedManifests[0] != "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc" {
		t.Fatalf("manifest graph edges were not persisted: %+v", inventoryResponse.Manifests[0])
	}

	planRequest := performJSONRequest(t, server, http.MethodPost, "/v1/admin/image-cache/prune-plan", adminSecret, map[string]any{
		"cluster_node_name": "worker-1",
		"mode":              "dry-run",
		"max_delete_bytes":  100,
	})
	mustStatus(t, planRequest, http.StatusCreated)
	var planResponse struct {
		Plan model.ImageCachePrunePlan `json:"plan"`
		Task model.NodeUpdateTask      `json:"task"`
	}
	mustDecodeJSON(t, planRequest, &planResponse)
	testkit.Requiref(t, planResponse.Plan.CandidateManifestCount == 1, "candidate count = %d, want 1: %+v", planResponse.Plan.CandidateManifestCount, planResponse.Plan)
	testkit.Requiref(t, !(planResponse.Task.Type != model.NodeUpdateTaskTypePruneImageCache || planResponse.Task.Payload["allow_delete"] != "false" || planResponse.Task.Payload["dry_run"] != "true"), "unexpected prune task: %+v", planResponse.Task)
	if got, want := planResponse.Task.Payload["min_manifest_age"], planResponse.Plan.MinManifestAge; got != want || got != defaultImageCacheOrphanGracePeriod.String() {
		t.Fatalf("prune task min_manifest_age = %q, want plan value %q", got, want)
	}
	testkit.Requiref(t, !(planResponse.Plan.MaxDeleteBytes != 100 || planResponse.Plan.PlannedDeleteBytes != 100 || !planResponse.Plan.BudgetExhausted || planResponse.Task.Payload["max_delete_bytes"] != "100"), "prune task byte-budget override was not applied consistently: plan=%+v task=%+v", planResponse.Plan, planResponse.Task)
}

func TestImageCacheInventoryPreservesBoundedGraphFailureEvidenceWithoutPruneCandidates(t *testing.T) {
	t.Parallel()

	_, adminSecret, updaterToken, server := newImageCacheAdminAPITest(t, "Image Cache Graph Evidence Tenant")
	digest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	report := performJSONRequest(t, server, http.MethodPost, "/v1/node-updater/image-cache/inventory", updaterToken, map[string]any{
		"endpoint":             "http://worker-1:5000",
		"cluster_node":         "worker-1",
		"manifest_total_count": 1,
		"manifests": []map[string]any{{
			"repo":                       "fugue-apps/demo",
			"target":                     "image-incomplete",
			"digest":                     digest,
			"graph_status":               "incomplete",
			"graph_failure_reason":       "missing_blob",
			"manifest_size_bytes":        999,
			"total_blob_bytes":           999,
			"referenced_blobs":           []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
			"referenced_manifests":       []string{"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
			"unique_blob_bytes_observed": 999,
			"present":                    true,
		}},
	})
	mustStatus(t, report, http.StatusOK)

	inventory := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, inventory, http.StatusOK)
	var response struct {
		Nodes     []model.ImageCacheNodeInventory `json:"nodes"`
		Manifests []map[string]any                `json:"manifests"`
	}
	mustDecodeJSON(t, inventory, &response)
	testkit.Requiref(t, !(len(response.Nodes) != 1 || response.Nodes[0].ManifestCount != 1 || len(response.Manifests) != 1), "unexpected incomplete inventory response: %+v", response)
	manifest := response.Manifests[0]
	testkit.Requiref(t, !(manifest["graph_status"] != "incomplete" || manifest["graph_failure_reason"] != "missing_blob"), "graph failure evidence not preserved: %+v", manifest)
	for _, field := range []string{"manifest_size_bytes", "total_blob_bytes"} {
		if value, ok := manifest[field]; ok && value != float64(0) {
			t.Fatalf("incomplete graph retained countable %s: %+v", field, manifest)
		}
	}
	if refs, ok := manifest["referenced_blobs"].([]any); ok && len(refs) > 0 {
		t.Fatalf("incomplete graph retained referenced blobs: %+v", manifest)
	}
	if refs, ok := manifest["referenced_manifests"].([]any); ok && len(refs) > 0 {
		t.Fatalf("incomplete graph retained referenced manifests: %+v", manifest)
	}

	planRequest := performJSONRequest(t, server, http.MethodPost, "/v1/admin/image-cache/prune-plan", adminSecret, map[string]any{
		"cluster_node_name": "worker-1",
		"mode":              "dry-run",
	})
	mustStatus(t, planRequest, http.StatusCreated)
	var planResponse struct {
		Plan model.ImageCachePrunePlan `json:"plan"`
	}
	mustDecodeJSON(t, planRequest, &planResponse)
	testkit.Requiref(t, !(planResponse.Plan.CandidateManifestCount != 0 || planResponse.Plan.PlannedDeleteBytes != 0), "incomplete evidence changed prune candidates: %+v", planResponse.Plan)
}

func TestImageCacheInventoryUnreferencedBlobsUseBlobListTotals(t *testing.T) {
	t.Parallel()

	_, adminSecret, updaterToken, server := newImageCacheAdminAPITest(t, "Image Cache Unreferenced Blob Tenant")
	modified := time.Now().UTC().Add(-2 * time.Hour).Format(time.RFC3339)
	report := performJSONRequest(t, server, http.MethodPost, "/v1/node-updater/image-cache/inventory", updaterToken, map[string]any{
		"endpoint":     "http://worker-1:5000",
		"cluster_node": "worker-1",
		"node": map[string]any{
			"cluster_node_name":           "worker-1",
			"unreferenced_blob_count":     99,
			"unreferenced_blob_bytes":     99_999,
			"filesystem_total_bytes":      1000,
			"filesystem_free_bytes":       300,
			"filesystem_used_percent":     70,
			"cache_bytes":                 500,
			"manifest_count":              0,
			"blob_count":                  2,
			"reported_by_node_updater_id": "ignored",
		},
		"unreferenced_blobs": []map[string]any{
			{
				"digest":      "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
				"size_bytes":  123,
				"modified_at": modified,
			},
			{
				"digest":      "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
				"size_bytes":  456,
				"modified_at": modified,
			},
		},
	})
	mustStatus(t, report, http.StatusOK)

	inventory := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, inventory, http.StatusOK)
	var inventoryResponse struct {
		Nodes []model.ImageCacheNodeInventory `json:"nodes"`
	}
	mustDecodeJSON(t, inventory, &inventoryResponse)
	testkit.Requiref(t, len(inventoryResponse.Nodes) == 1, "expected one node, got %+v", inventoryResponse.Nodes)
	node := inventoryResponse.Nodes[0]
	testkit.Requiref(t, !(node.UnreferencedBlobCount != 2 || node.UnreferencedBlobBytes != 579 || len(node.UnreferencedBlobs) != 2), "unreferenced blob totals should come from blob list once, got %+v", node)

	planRequest := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/prune-plan?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, planRequest, http.StatusOK)
	var planResponse struct {
		Plan model.ImageCachePrunePlan `json:"plan"`
	}
	mustDecodeJSON(t, planRequest, &planResponse)
	testkit.Requiref(t, !(planResponse.Plan.CandidateBlobCount != 2 || planResponse.Plan.CandidateBlobBytes != 579), "expected prune plan candidate blobs to match inventory blob list, got %+v", planResponse.Plan)
}

func TestImageCacheInventoryCorrectsUnderreportedFilesystemPressure(t *testing.T) {
	t.Parallel()

	_, adminSecret, updaterToken, server := newImageCacheAdminAPITest(t, "Image Cache Pressure Accounting Tenant")
	report := performJSONRequest(t, server, http.MethodPost, "/v1/node-updater/image-cache/inventory", updaterToken, map[string]any{
		"endpoint":     "http://worker-1:5000",
		"cluster_node": "worker-1",
		"disk": map[string]any{
			"total_bytes":  1_000,
			"free_bytes":   100,
			"used_percent": 70,
		},
	})
	mustStatus(t, report, http.StatusOK)

	inventory := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, inventory, http.StatusOK)
	var inventoryResponse struct {
		Nodes []model.ImageCacheNodeInventory `json:"nodes"`
	}
	mustDecodeJSON(t, inventory, &inventoryResponse)
	testkit.Requiref(t, !(len(inventoryResponse.Nodes) != 1 || inventoryResponse.Nodes[0].FilesystemUsedPercent != 90), "expected corrected 90%% filesystem usage, got %+v", inventoryResponse.Nodes)

	plan := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/prune-plan?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, plan, http.StatusOK)
	var planResponse struct {
		Plan model.ImageCachePrunePlan `json:"plan"`
	}
	mustDecodeJSON(t, plan, &planResponse)
	testkit.Requiref(t, planResponse.Plan.NodePressure, "expected corrected capacity evidence to set node pressure: %+v", planResponse.Plan)
}

func TestImageCacheInventoryAndLocalPVAdminListsReturnEmptyArrays(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Empty Storage Admin Tenant")
	_, adminSecret := mustCreateAPIKey(t, stateStore, tenant.ID, "platform-admin", []string{"platform.admin"})
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})

	imageInventory := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory?cluster_node_name=missing-node", adminSecret, nil)
	mustStatus(t, imageInventory, http.StatusOK)
	var imageResponse struct {
		Nodes     []model.ImageCacheNodeInventory `json:"nodes"`
		Manifests []model.ImageCacheManifest      `json:"manifests"`
	}
	mustDecodeJSON(t, imageInventory, &imageResponse)
	testkit.Requiref(t, !(imageResponse.Nodes == nil || imageResponse.Manifests == nil || len(imageResponse.Nodes) != 0 || len(imageResponse.Manifests) != 0), "expected empty arrays, got %+v", imageResponse)

	localPVInventory := performFormRequest(t, server, http.MethodGet, "/v1/admin/localpv/inventory?cluster_node_name=missing-node", adminSecret, nil)
	mustStatus(t, localPVInventory, http.StatusOK)
	var localPVResponse struct {
		Inventories []model.LocalPVInventory `json:"inventories"`
	}
	mustDecodeJSON(t, localPVInventory, &localPVResponse)
	testkit.Requiref(t, !(localPVResponse.Inventories == nil || len(localPVResponse.Inventories) != 0), "expected empty inventories array, got %+v", localPVResponse)
}

func TestLocalPVInventoryAPIRecomputesEligibility(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "LocalPV Admin Tenant")
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	_, adminSecret := mustCreateAPIKey(t, stateStore, tenant.ID, "platform-admin", []string{"platform.admin"})
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	updaterToken := enrollImageCacheTestUpdater(t, server, nodeSecret)

	report := performJSONRequest(t, server, http.MethodPost, "/v1/node-updater/localpv/inventory", updaterToken, map[string]any{
		"inventory": map[string]any{
			"cluster_node_name":    "worker-1",
			"vg_name":              "fugue-vg",
			"image_path":           "/var/lib/fugue/lvm-localpv/fugue-vg.img",
			"image_size_bytes":     1024,
			"loop_device":          "/dev/loop9",
			"loop_backing_file":    "/var/lib/fugue/lvm-localpv/fugue-vg.img",
			"lv_count":             1,
			"active_lv_count":      1,
			"bound_pv_count":       1,
			"bound_pvc_refs":       []string{"tenant/demo-db"},
			"safe_to_decommission": true,
			"observed_at":          time.Now().UTC().Format(time.RFC3339),
		},
	})
	mustStatus(t, report, http.StatusOK)

	list := performFormRequest(t, server, http.MethodGet, "/v1/admin/localpv/inventory?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, list, http.StatusOK)
	var response struct {
		Inventories []model.LocalPVInventory `json:"inventories"`
	}
	mustDecodeJSON(t, list, &response)
	testkit.Requiref(t, !(len(response.Inventories) != 1 || response.Inventories[0].SafeToDecommission || response.Inventories[0].BoundPVCount != 1), "expected unsafe LocalPV inventory, got %+v", response.Inventories)

	if _, err := stateStore.LocalPVInventoryReporter().Report(model.LocalPVInventory{
		NodeID:          "machine-stale",
		ClusterNodeName: "worker-stale",
		VGName:          "fugue-vg",
		ImagePath:       "/var/lib/fugue/lvm-localpv/fugue-vg.img",
		LoopDevice:      "/dev/loop9",
		LoopBackingFile: "/var/lib/fugue/lvm-localpv/fugue-vg.img",
		ObservedAt:      time.Now().UTC().Add(-2 * localpvsafety.DefaultInventoryTTL),
	}, model.NodeUpdater{}, nil, nil); err != nil {
		t.Fatalf("upsert stale LocalPV inventory: %v", err)
	}
	staleList := performFormRequest(t, server, http.MethodGet, "/v1/admin/localpv/inventory?cluster_node_name=worker-stale", adminSecret, nil)
	mustStatus(t, staleList, http.StatusOK)
	var staleResponse struct {
		Inventories []model.LocalPVInventory `json:"inventories"`
	}
	mustDecodeJSON(t, staleList, &staleResponse)
	testkit.Requiref(t, !(len(staleResponse.Inventories) != 1 ||
		staleResponse.Inventories[0].SafeToDecommission ||
		!containsString(staleResponse.Inventories[0].UnsafeReasons, "inventory_stale")), "stale LocalPV inventory must not remain eligible for decommission: %+v", staleResponse.Inventories)
}

func TestImageCachePrunePlanClassifiesStaleReplicaAPI(t *testing.T) {
	t.Parallel()

	stateStore, adminSecret, updaterToken, server := newImageCacheAdminAPITest(t, "Stale Replica API Tenant")
	tenants, err := stateStore.ListTenants()
	testkit.Requiref(t, !(err != nil || len(tenants) != 1), "list tenants: tenants=%+v err=%v", tenants, err)
	digest := "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"
	reportImageCacheTestManifest(t, server, updaterToken, digest)
	image, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenants[0].ID,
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

	planRequest := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/prune-plan?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, planRequest, http.StatusOK)
	var response struct {
		Plan model.ImageCachePrunePlan `json:"plan"`
	}
	mustDecodeJSON(t, planRequest, &response)
	testkit.Requiref(t, !(len(response.Plan.Candidates) != 1 || response.Plan.Candidates[0].Reason != "stale_replica"), "expected stale replica candidate, got %+v", response.Plan)
}

func TestImageCachePrunePlanProtectsDigestWorkloadRefAPI(t *testing.T) {
	t.Parallel()

	digest := "sha256:570d3b2870631111111111111111111111111111111111111111111111111111"
	protected := imageCacheProtectedSet{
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
		replicaCandidateRefs: map[string][]imageCacheReplicaCandidate{},
	}
	addKeys(protected.liveRefs, exactImageReferenceKeys("registry.fugue.internal:5000/fugue-apps/demo@"+digest, "")...)
	created := time.Now().UTC().Add(-48 * time.Hour)
	candidate := imageCachePruneCandidateForManifest(model.ImageCacheManifest{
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

func TestImageCachePrunePlanDoesNotProtectSameRepoHistoryWithCurrentTagAPI(t *testing.T) {
	t.Parallel()

	currentDigest := "sha256:570d3b2870631111111111111111111111111111111111111111111111111111"
	oldDigest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	protected := imageCacheProtectedSet{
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
		replicaCandidateRefs: map[string][]imageCacheReplicaCandidate{},
	}
	addKeys(protected.liveRefs, exactImageReferenceKeys("registry.fugue.internal:5000/fugue-apps/demo@"+currentDigest, "")...)
	created := time.Now().UTC().Add(-48 * time.Hour)
	candidate := imageCachePruneCandidateForManifest(model.ImageCacheManifest{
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

func TestImageCachePrunePlanClassifiesDeletedGenerationAPI(t *testing.T) {
	t.Parallel()

	stateStore, adminSecret, updaterToken, server := newImageCacheAdminAPITest(t, "Deleted Generation API Tenant")
	tenants, err := stateStore.ListTenants()
	testkit.Requiref(t, !(err != nil || len(tenants) != 1), "list tenants: tenants=%+v err=%v", tenants, err)
	digest := "sha256:dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd"
	reportImageCacheTestManifest(t, server, updaterToken, digest)
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID:        tenants[0].ID,
		AppID:           "app_1",
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: digest,
		LifecycleState:  model.ImageLifecycleDeleted,
	}); err != nil {
		t.Fatalf("upsert deleted image: %v", err)
	}

	planRequest := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/prune-plan?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, planRequest, http.StatusOK)
	var response struct {
		Plan model.ImageCachePrunePlan `json:"plan"`
	}
	mustDecodeJSON(t, planRequest, &response)
	testkit.Requiref(t, !(len(response.Plan.Candidates) != 1 || response.Plan.Candidates[0].Reason != "deleted_image_generation"), "expected deleted generation candidate, got %+v", response.Plan)
}

func TestImageCachePrunePlanActiveAppDoesNotProtectDeletingGenerationAPI(t *testing.T) {
	t.Parallel()

	stateStore, adminSecret, updaterToken, server := newImageCacheAdminAPITest(t, "Active App Deleting Generation API Tenant")
	tenants, err := stateStore.ListTenants()
	testkit.Requiref(t, !(err != nil || len(tenants) != 1), "list tenants: tenants=%+v err=%v", tenants, err)
	project := mustCreateProject(t, stateStore, tenants[0].ID, "default", "")
	currentDigest := "sha256:eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee"
	oldDigest := "sha256:ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff"
	app, err := stateStore.CreateApp(tenants[0].ID, project.ID, "demo", "", model.AppSpec{
		Image:     "registry.fugue.internal:5000/fugue-apps/demo@" + currentDigest,
		Replicas:  1,
		RuntimeID: model.DefaultManagedRuntimeID,
	})
	mustNoErr(t, err)
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID:        app.TenantID,
		AppID:           app.ID,
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:current",
		CanonicalDigest: currentDigest,
		LifecycleState:  model.ImageLifecycleAvailable,
	}); err != nil {
		t.Fatalf("upsert current image: %v", err)
	}
	if _, err := stateStore.UpsertImage(model.Image{
		TenantID:        app.TenantID,
		AppID:           app.ID,
		ImageRef:        "registry.fugue.internal:5000/fugue-apps/demo:old",
		CanonicalDigest: oldDigest,
		LifecycleState:  model.ImageLifecycleDeleting,
	}); err != nil {
		t.Fatalf("upsert deleting image: %v", err)
	}
	reportImageCacheTestManifest(t, server, updaterToken, oldDigest)

	planRequest := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/prune-plan?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, planRequest, http.StatusOK)
	var response struct {
		Plan model.ImageCachePrunePlan `json:"plan"`
	}
	mustDecodeJSON(t, planRequest, &response)
	testkit.Requiref(t, !(len(response.Plan.Candidates) != 1 || response.Plan.Candidates[0].Reason != "deleted_image_generation"), "expected active app's deleting generation to remain eligible, got %+v", response.Plan)
}

func TestImageCachePrunePlanProtectsAliasesSharingDigestAPI(t *testing.T) {
	t.Parallel()

	digest := "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	candidates := protectImageCacheSharedDigestAliases([]model.ImageCachePruneCandidate{
		{
			Repo:                "fugue-apps/demo",
			Target:              "current",
			Digest:              digest,
			Protected:           true,
			SkipReason:          "current_workload",
			MatchedWorkloadRefs: []string{"registry.fugue.internal:5000/fugue-apps/demo:current"},
		},
		{
			Repo:   "fugue-apps/demo",
			Target: digest,
			Digest: digest,
			Reason: "missing_control_plane_image",
		},
	})
	testkit.Requiref(t, !(len(candidates) != 2 || !candidates[1].Protected || candidates[1].SkipReason != "shared_digest_protected_alias" || candidates[1].Reason != ""), "expected digest alias protection, got %+v", candidates)
	if len(candidates[1].MatchedWorkloadRefs) != 1 {
		t.Fatalf("expected inherited workload evidence, got %+v", candidates[1])
	}
}

func TestImageCacheInventoryChunkedSnapshotMarksMissingManifestsAbsent(t *testing.T) {
	t.Parallel()

	_, adminSecret, updaterToken, server := newImageCacheAdminAPITest(t, "Image Cache Chunked Snapshot Tenant")
	firstObserved := time.Now().UTC().Add(-time.Hour).Format(time.RFC3339Nano)
	secondObserved := time.Now().UTC().Format(time.RFC3339Nano)
	oldCreated := time.Now().UTC().Add(-48 * time.Hour).Format(time.RFC3339)

	report := func(body map[string]any) {
		t.Helper()
		mustJSONRequest(t, server, http.MethodPost, "/v1/node-updater/image-cache/inventory", updaterToken, body, http.StatusOK)
	}
	manifest := func(target, digest string) map[string]any {
		return map[string]any{
			"repo":                "fugue-apps/demo",
			"target":              target,
			"digest":              digest,
			"manifest_size_bytes": 50,
			"total_blob_bytes":    500,
			"created_at_observed": oldCreated,
			"present":             true,
		}
	}
	base := func(observedAt string, total, chunkIndex, chunkCount int, manifests []map[string]any) map[string]any {
		return map[string]any{
			"endpoint":             "http://worker-1:5000",
			"cluster_node":         "worker-1",
			"observed_at":          observedAt,
			"manifest_total_count": total,
			"chunk_index":          chunkIndex,
			"chunk_count":          chunkCount,
			"disk": map[string]any{
				"total_bytes": 1000,
				"free_bytes":  200,
				"cache_bytes": 300,
			},
			"manifests": manifests,
		}
	}

	report(base(firstObserved, 3, 0, 1, []map[string]any{
		manifest("keep-a", "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
		manifest("keep-b", "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
		manifest("gone", "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"),
	}))
	report(base(secondObserved, 2, 0, 2, []map[string]any{
		manifest("keep-a", "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"),
	}))

	var inventoryResponse struct {
		Nodes     []model.ImageCacheNodeInventory `json:"nodes"`
		Manifests []model.ImageCacheManifest      `json:"manifests"`
	}
	inventory := performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, inventory, http.StatusOK)
	mustDecodeJSON(t, inventory, &inventoryResponse)
	testkit.Requiref(t, len(inventoryResponse.Manifests) == 3, "first chunk should not mark old manifests absent: %+v", inventoryResponse.Manifests)

	report(base(secondObserved, 2, 1, 2, []map[string]any{
		manifest("keep-b", "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"),
	}))
	inventory = performFormRequest(t, server, http.MethodGet, "/v1/admin/image-cache/inventory?cluster_node_name=worker-1", adminSecret, nil)
	mustStatus(t, inventory, http.StatusOK)
	inventoryResponse = struct {
		Nodes     []model.ImageCacheNodeInventory `json:"nodes"`
		Manifests []model.ImageCacheManifest      `json:"manifests"`
	}{}
	mustDecodeJSON(t, inventory, &inventoryResponse)
	testkit.Requiref(t, len(inventoryResponse.Manifests) == 2, "expected current snapshot manifests only: %+v", inventoryResponse.Manifests)
	for _, manifest := range inventoryResponse.Manifests {
		testkit.Requiref(t, manifest.Target != "gone", "missing manifest still returned as present: %+v", manifest)
	}
}

func newImageCacheAdminAPITest(t *testing.T, tenantName string) (*store.Store, string, string, *Server) {
	t.Helper()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, tenantName)
	_, nodeSecret, err := stateStore.CreateNodeKey(tenant.ID, "default")
	mustNoErr(t, err)
	_, adminSecret := mustCreateAPIKey(t, stateStore, tenant.ID, "platform-admin", []string{"platform.admin"})
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	updaterToken := enrollImageCacheTestUpdater(t, server, nodeSecret)
	return stateStore, adminSecret, updaterToken, server
}

func reportImageCacheTestManifest(t *testing.T, server *Server, updaterToken, digest string) {
	t.Helper()
	old := time.Now().UTC().Add(-48 * time.Hour).Format(time.RFC3339)
	report := performJSONRequest(t, server, http.MethodPost, "/v1/node-updater/image-cache/inventory", updaterToken, map[string]any{
		"endpoint":             "http://worker-1:5000",
		"cluster_node":         "worker-1",
		"manifest_total_count": 1,
		"disk": map[string]any{
			"total_bytes": 1000,
			"free_bytes":  200,
			"cache_bytes": 300,
		},
		"manifests": []map[string]any{{
			"repo":                       "fugue-apps/demo",
			"target":                     "old",
			"digest":                     digest,
			"manifest_size_bytes":        50,
			"total_blob_bytes":           500,
			"referenced_blobs":           []string{"sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"},
			"created_at_observed":        old,
			"present":                    true,
			"unique_blob_bytes_observed": 500,
		}},
	})
	mustStatus(t, report, http.StatusOK)
}

func enrollImageCacheTestUpdater(t *testing.T, server *Server, nodeSecret string) string {
	t.Helper()
	form := url.Values{}
	form.Set("node_key", nodeSecret)
	form.Set("node_name", "worker-1")
	form.Set("machine_name", "machine-1")
	form.Set("machine_fingerprint", "machine-1")
	form.Set("endpoint", "https://worker-1.example.com")
	form.Set("updater_version", "v10")
	form.Set("join_script_version", "join-v10")
	form.Set("capabilities", "heartbeat,tasks,report-image-cache-inventory,prune-image-cache,report-lvm-localpv-inventory,decommission-lvm-localpv")
	recorder := performFormRequest(t, server, http.MethodPost, "/v1/node-updater/enroll", "", form)
	mustStatus(t, recorder, http.StatusCreated)
	token := parseEnvResponse(recorder.Body.String())["FUGUE_NODE_UPDATER_TOKEN"]
	testkit.Requiref(t, token != "", "missing updater token in %q", recorder.Body.String())
	return token
}

func TestImageCacheInventoryAcceptsUploadDiagnosticsFromLegacyForwarder(t *testing.T) {
	body := `{"cluster_node":"worker","manifest_total_count":0,"chunk_count":1,"chunk_index":0,"manifests":[],"disk":{"enabled":true,"cache_bytes":10},"pins":[],"unreferenced_blobs":[],"upload_temp":{"candidate_bytes":0,"deleted_bytes":0,"total_bytes":42,"state_mismatches":1,"skipped":[{"path":"upload-file","size_bytes":42,"modified_at":"2026-01-01T00:00:00Z","reason":"active_upload"}]}}`
	r := httptest.NewRequest(http.MethodPost, "/v1/node-updater/image-cache/inventory", strings.NewReader(body))
	n, _, err := decodeImageCacheInventoryReport(r, model.NodeUpdater{ClusterNodeName: "worker", MachineID: "machine"})
	testkit.Requiref(t, !(err != nil || !n.SnapshotComplete), "local upload diagnostics rejected entire inventory: %+v %v", n, err)
}
