package imagecache

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"fugue/internal/imagecacheevidence"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestImageCacheIncompleteGraphEvidenceIsOptInAndNeverCarriesBytes(t *testing.T) {
	t.Parallel()

	s := testRepository(t)
	now := time.Now().UTC()
	node := model.ImageCacheNodeInventory{
		NodeID:           "machine-1",
		ClusterNodeName:  "worker-1",
		ObservedAt:       now,
		SnapshotComplete: true,
	}
	if _, err := s.UpsertImageCacheInventory(node, []model.ImageCacheManifest{
		{
			Repo:              "fugue-apps/demo",
			Target:            "complete",
			Digest:            "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			ManifestSizeBytes: 10,
			TotalBlobBytes:    20,
			Present:           true,
		},
		{
			Repo:               "fugue-apps/demo",
			Target:             "incomplete",
			Digest:             "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
			ManifestSizeBytes:  999,
			TotalBlobBytes:     999,
			ReferencedBlobs:    []string{"sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc"},
			GraphStatus:        imagecacheevidence.GraphStatusIncomplete,
			GraphFailureReason: imagecacheevidence.ReasonMissingBlob,
			Present:            true,
		},
	}); err != nil {
		t.Fatalf("upsert image-cache inventory: %v", err)
	}

	defaultList, err := s.ListImageCacheManifests(model.ImageCacheManifestFilter{PresentOnly: true})
	testkit.NoErrf(t, err, "list default manifests: %v", err)
	testkit.Requiref(t, !(len(defaultList) != 1 || defaultList[0].Target != "complete"), "default consumers observed incomplete graph evidence: %+v", defaultList)

	all, err := s.ListImageCacheManifests(model.ImageCacheManifestFilter{PresentOnly: true, IncludeIncomplete: true})
	testkit.NoErrf(t, err, "list manifests with incomplete evidence: %v", err)
	testkit.Requiref(t, len(all) == 2, "manifest count with incomplete evidence = %d, want 2: %+v", len(all), all)
	for _, manifest := range all {
		if manifest.Target != "incomplete" {
			continue
		}
		testkit.Requiref(t, !(manifest.GraphFailureReason != imagecacheevidence.ReasonMissingBlob || manifest.ManifestSizeBytes != 0 || manifest.TotalBlobBytes != 0 || len(manifest.ReferencedBlobs) != 0), "incomplete graph evidence retained countable bytes: %+v", manifest)
		return
	}
	t.Fatal("incomplete graph evidence was not persisted")
}

func TestImageCacheInventoryUpsertAndStaleFilters(t *testing.T) {
	t.Parallel()

	s := testRepository(t)
	oldSeen := time.Now().UTC().Add(-3 * time.Hour)
	newSeen := time.Now().UTC()
	node := model.ImageCacheNodeInventory{
		NodeID:          "machine-1",
		ClusterNodeName: "worker-1",
		RuntimeID:       "runtime-1",
		CacheEndpoint:   "http://worker-1:5000",
		CacheBytes:      123,
		ManifestCount:   2,
		ObservedAt:      newSeen,
		Status:          "reported",
	}
	if _, err := s.UpsertImageCacheInventory(node, []model.ImageCacheManifest{
		{Repo: "fugue-apps/demo", Target: "old", Digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", LastSeenAt: oldSeen, Present: true},
		{Repo: "fugue-apps/demo", Target: "new", Digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", LastSeenAt: newSeen, TotalBlobBytes: 10, Present: true},
	}); err != nil {
		t.Fatalf("upsert inventory: %v", err)
	}
	if _, err := s.UpsertImageCacheInventory(node, []model.ImageCacheManifest{
		{Repo: "fugue-apps/demo", Target: "new", Digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", LastSeenAt: newSeen.Add(time.Minute), TotalBlobBytes: 20, Present: true},
	}); err != nil {
		t.Fatalf("upsert inventory replacement: %v", err)
	}

	nodes, err := s.ListImageCacheNodeInventories(model.ImageCacheNodeInventoryFilter{ClusterNodeName: "worker-1", StaleAfter: time.Now().UTC().Add(-time.Hour)})
	testkit.NoErrf(t, err, "list nodes: %v", err)
	testkit.Requiref(t, !(len(nodes) != 1 || nodes[0].ManifestCount != 2), "unexpected nodes: %+v", nodes)
	manifests, err := s.ListImageCacheManifests(model.ImageCacheManifestFilter{ClusterNodeName: "worker-1", SeenAfter: time.Now().UTC().Add(-time.Hour), PresentOnly: true})
	testkit.NoErrf(t, err, "list manifests: %v", err)
	testkit.Requiref(t, !(len(manifests) != 1 || manifests[0].Target != "new" || manifests[0].TotalBlobBytes != 20), "unexpected fresh manifests: %+v", manifests)
}

func TestImageCacheInventoryCompleteSnapshotMarksMissingManifestsAbsent(t *testing.T) {
	t.Parallel()

	s := testRepository(t)
	firstSeen := time.Now().UTC().Add(-time.Hour)
	secondSeen := time.Now().UTC()
	node := model.ImageCacheNodeInventory{
		NodeID:           "machine-1",
		ClusterNodeName:  "worker-1",
		RuntimeID:        "runtime-1",
		ManifestCount:    3,
		ObservedAt:       firstSeen,
		Status:           "reported",
		SnapshotComplete: true,
	}
	if _, err := s.UpsertImageCacheInventory(node, []model.ImageCacheManifest{
		{Repo: "fugue-apps/demo", Target: "keep-a", Digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Present: true},
		{Repo: "fugue-apps/demo", Target: "keep-b", Digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Present: true},
		{Repo: "fugue-apps/demo", Target: "gone", Digest: "sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc", Present: true},
	}); err != nil {
		t.Fatalf("upsert first inventory: %v", err)
	}

	chunkNode := node
	chunkNode.ManifestCount = 2
	chunkNode.ObservedAt = secondSeen
	chunkNode.SnapshotComplete = false
	if _, err := s.UpsertImageCacheInventory(chunkNode, []model.ImageCacheManifest{
		{Repo: "fugue-apps/demo", Target: "keep-a", Digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", Present: true},
	}); err != nil {
		t.Fatalf("upsert first chunk: %v", err)
	}
	manifests, err := s.ListImageCacheManifests(model.ImageCacheManifestFilter{ClusterNodeName: "worker-1", PresentOnly: true})
	testkit.NoErrf(t, err, "list first chunk manifests: %v", err)
	testkit.Requiref(t, len(manifests) == 3, "first chunk should not mark old manifests absent, got %+v", manifests)

	finalChunkNode := chunkNode
	finalChunkNode.SnapshotComplete = true
	if _, err := s.UpsertImageCacheInventory(finalChunkNode, []model.ImageCacheManifest{
		{Repo: "fugue-apps/demo", Target: "keep-b", Digest: "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Present: true},
	}); err != nil {
		t.Fatalf("upsert final chunk: %v", err)
	}
	manifests, err = s.ListImageCacheManifests(model.ImageCacheManifestFilter{ClusterNodeName: "worker-1", PresentOnly: true})
	testkit.NoErrf(t, err, "list final manifests: %v", err)
	testkit.Requiref(t, len(manifests) == 2, "expected only current snapshot manifests present, got %+v", manifests)
	all, err := s.ListImageCacheManifests(model.ImageCacheManifestFilter{ClusterNodeName: "worker-1"})
	testkit.NoErrf(t, err, "list all manifests: %v", err)
	for _, manifest := range all {
		testkit.Requiref(t, !(manifest.Target == "gone" && manifest.Present), "missing manifest still marked present: %+v", manifest)
	}
}

func testRepository(t *testing.T) Repository {
	t.Helper()
	db, err := sql.Open("pgx", testpostgres.Database(t, ""))
	testkit.NoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	return NewPostgres(db, errors.New("invalid inventory"), errors.New("snapshot conflict"))
}
