package api

import (
	"context"
	"crypto/sha256"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/backupinventory"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/store"
)

func newBackupInventoryTestWriter(db *store.Store, cfg BackupInventoryConfig) *inventoryscan.Service {
	return inventoryscan.New(legacyBackupInventoryFixture{
		backupInventoryReader: backupInventoryReader{db: db},
		db:                    db,
		checkpoints:           db.BackupInventoryCheckpointWriter(),
	}, backupinventory.OpenObjectReader, cfg, backupFailedRunGCGrace)
}

// The legacy fixture seeds the historical checkpoint format consumed by the API.
type legacyBackupInventoryFixture struct {
	backupInventoryReader
	db          *store.Store
	checkpoints store.BackupInventoryCheckpoints
}

func (s legacyBackupInventoryFixture) Artifacts() ([]model.BackupArtifact, error) {
	records, err := s.db.ListBackupUsageArtifacts("", true)
	if err != nil {
		return nil, err
	}
	artifacts := make([]model.BackupArtifact, len(records))
	for i, record := range records {
		artifacts[i] = record.Artifact
	}
	return artifacts, nil
}

func (s legacyBackupInventoryFixture) UpdatePages(ctx context.Context, key [sha256.Size]byte, update func(inventoryscan.Pages, []byte) (inventoryscan.Pages, error), legacy func([]byte) ([]byte, error)) (bool, error) {
	return s.checkpoints.Update(ctx, key, func(pages store.ObservationPages, raw []byte) (store.ObservationPages, error) {
		result, err := update(inventoryscan.Pages{Metadata: pages.Metadata, Pages: pages.Pages}, raw)
		return store.ObservationPages{Metadata: result.Metadata, Pages: result.Pages}, err
	}, legacy)
}

func TestBackupInventoryResumesAcrossReplicasAndPreservesComplete(t *testing.T) {
	fake := newBackupUsageS3(t)
	state, _, a := newBackupUsageTestServer(t, fake)
	var requests atomic.Int32
	fail := false
	fake.Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if fail {
			http.Error(w, "denied", 403)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		if r.URL.Query().Get("continuation-token") == "" {
			fmt.Fprint(w, `<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>page2</NextContinuationToken><Contents><Key>backup-root/apps/tenant_a/p/a/old</Key><Size>10</Size></Contents></ListBucketResult>`)
		} else {
			fmt.Fprint(w, `<ListBucketResult><IsTruncated>false</IsTruncated><Contents><Key>backup-root/apps/tenant_b/p/a/old</Key><Size>20</Size></Contents></ListBucketResult>`)
		}
	})
	if err := newBackupInventoryTestWriter(state, BackupInventoryConfig{}).Advance(t.Context()); err != nil {
		t.Fatal(err)
	}
	usage, err := a.loadBackupUsage(t.Context(), "", true)
	if err != nil {
		t.Fatal(err)
	}
	if usage.PhysicalBytes != nil || !usage.Reconciliation.Refreshing {
		t.Fatalf("partial scan became complete: %+v", usage)
	}
	cfg := BackupInventoryConfig{RefreshInterval: time.Nanosecond}
	b := &Server{store: state, backupUsage: newBackupUsageService(state, newBackupInventoryReader(state, cfg), 0)}
	writer := newBackupInventoryTestWriter(state, cfg)
	if err = writer.Advance(t.Context()); err != nil {
		t.Fatal(err)
	}
	usage, err = b.loadBackupUsage(t.Context(), "tenant_a", false)
	if err != nil || usage.PhysicalBytes == nil || *usage.PhysicalBytes != 10 {
		t.Fatalf("tenant boundary: %+v %v", usage, err)
	}
	if requests.Load() != 2 {
		t.Fatalf("restarted first page: %d", requests.Load())
	}
	before := *usage.Reconciliation.LastSuccessAt
	fail = true
	if err = writer.Advance(t.Context()); err != nil {
		t.Fatal(err)
	}
	usage, err = b.loadBackupUsage(t.Context(), "tenant_a", false)
	if err != nil || usage.PhysicalBytes == nil || *usage.PhysicalBytes != 10 || !usage.Reconciliation.Stale || !usage.Reconciliation.LastSuccessAt.Equal(before) {
		t.Fatalf("failed scan replaced success: %+v %v", usage, err)
	}
}
func TestMetricsReadCannotStartR2Work(t *testing.T) {
	fake := newBackupUsageS3(t)
	_, _, s := newBackupUsageTestServer(t, fake)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	rr := httptest.NewRecorder()
	s.MetricsHandler().ServeHTTP(rr, httptest.NewRequest("GET", "/metrics", nil).WithContext(ctx))
	if fake.calls() != 0 || rr.Code != 200 {
		t.Fatalf("scrape performed external work: %d %d", fake.calls(), rr.Code)
	}
}
func TestInventorySeparatesDeclaredRepositoryBlocksFromArtifactObjects(t *testing.T) {
	fake := newBackupUsageS3(t)
	state, backend, s := newBackupUsageTestServer(t, fake)
	artifact := createBackupUsageArtifact(t, state, model.BackupArtifact{
		ID: "snapshot_a", RunID: "run_a", BackendID: backend.ID, Kind: model.BackupArtifactKindLonghornSnapshot,
		ManifestObjectKey: "control-plane/run_a/manifest.json", SizeBytes: 1000000,
		Status:   model.BackupArtifactStatusActive,
		Manifest: model.BackupManifest{Metadata: map[string]string{"backup_target_url": "s3://bucket@auto/backup-root/shared-repository"}},
	})
	createBackupUsageArtifact(t, state, model.BackupArtifact{
		ID: "snapshot_database_manifest", RunID: "run_database_manifest", BackendID: backend.ID,
		Kind: model.BackupArtifactKindLonghornSnapshot, SizeBytes: 1000000,
		Status:   model.BackupArtifactStatusActive,
		Manifest: model.BackupManifest{Metadata: map[string]string{"backup_target_url": "s3://bucket@auto/backup-root/shared-repository"}},
	})
	old := time.Now().Add(-48 * time.Hour)
	fake.put("backup-root/"+artifact.ManifestObjectKey, 123, old)
	fake.put("backup-root/shared-repository/blocks/chunk", 456, old)
	fake.put("backup-root/shared-repository-old/not-owned", 7, old)
	if err := newBackupInventoryTestWriter(state, BackupInventoryConfig{}).Advance(t.Context()); err != nil {
		t.Fatal(err)
	}
	usage, err := s.loadBackupUsage(t.Context(), "", true)
	if err != nil {
		t.Fatal(err)
	}
	r := usage.Reconciliation
	if usage.PhysicalBytes == nil || *usage.PhysicalBytes != 586 || r.RepositoryManagedBytes != 456 || r.RepositoryManagedObjectCount != 1 || r.OrphanedObjectCount != 1 || r.OrphanedBytes != 7 || r.SizeMismatchCount != 0 || r.InvalidReferenceCount != 0 {
		t.Fatalf("repository blocks or snapshot upload size misclassified: %+v", usage)
	}
	for _, raw := range []string{"s3://foreign@auto/backup-root/shared", "s3://bucket@auto/other", "s3://bucket@auto/backup-root", "s3://bucket@auto/backup-root/a/../b"} {
		artifact.Manifest.Metadata["backup_target_url"] = raw
		if prefix := backupRepositoryPrefix(artifact, model.BackupBackendAsDataBackend(backend)); prefix != "" {
			t.Fatalf("unsafe repository boundary accepted: %q", raw)
		}
	}
	tenant, err := s.loadBackupUsage(t.Context(), "tenant_a", false)
	if err != nil || tenant.Reconciliation.RepositoryManagedBytes != 0 {
		t.Fatalf("shared blocks attributed to tenant: %+v %v", tenant, err)
	}
}
