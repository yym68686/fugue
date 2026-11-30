package store

import (
	"errors"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestDataWorkspaceMigrationCommitsCutoverAndRollbackAtomically(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	tenant, err := s.CreateTenant("workspace migration tenant")
	if err != nil {
		t.Fatal(err)
	}
	newBackend := func(name string) model.DataBackend {
		t.Helper()
		b, err := s.CreateDataBackend(model.DataBackend{TenantID: tenant.ID, Name: name, Provider: model.DataBackendProviderS3, Bucket: name})
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	source, target := newBackend("migration-source"), newBackend("migration-target")
	workspace, err := s.CreateDataWorkspace(model.DataWorkspace{TenantID: tenant.ID, Name: "migration workspace", StorageBackendID: source.ID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.StartDataBackendMigration(model.DataTransfer{
		WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionMigrate, Status: model.DataTransferStatusRunning,
		Source: target.ID, Target: source.ID,
	}); !errors.Is(err, ErrConflict) {
		t.Fatalf("migration accepted a stale source: %v", err)
	}
	transfer, err := s.StartDataBackendMigration(model.DataTransfer{WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionMigrate,
		Status: model.DataTransferStatusRunning, Source: source.ID, Target: target.ID})
	if err != nil {
		t.Fatal(err)
	}
	snapshot, err := s.CreateDataSnapshot(model.DataSnapshot{WorkspaceID: workspace.ID, Version: "added-during-copy"})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	transfer.Status, transfer.FinishedAt = model.DataTransferStatusCompleted, &now
	forged := transfer
	forged.Direction = model.DataTransferDirectionUpload
	if _, err := s.UpdateDataTransfer(forged); !errors.Is(err, ErrConflict) {
		t.Fatalf("generic transfer writer could complete a migration: %v", err)
	}
	if _, err := s.CompleteDataBackendMigration(workspace, transfer, true, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("cutover accepted a snapshot outside the copy: %v", err)
	}
	uncovered, err := s.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID, Version: "uncopied-content",
		Manifest: model.DataManifest{Entries: []model.DataManifestEntry{{
			AssetName: "fixture", RelativePath: "uncopied", Kind: model.DataManifestEntryKindFile,
			SHA256: strings.Repeat("b", 64), Size: 5,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteDataBackendMigration(workspace, transfer, true, []string{snapshot.ID, uncovered.ID}); !errors.Is(err, ErrConflict) {
		t.Fatalf("cutover accepted a named snapshot with uncopied contents: %v", err)
	}
	// Clear the fixture row. The public delete command defers snapshot deletion
	// while a migration is active.
	if _, err := s.db.Exec(`UPDATE fugue_data_snapshots SET deleted_at=$2 WHERE id=$1`, uncovered.ID, now); err != nil {
		t.Fatal(err)
	}
	activeUpload, err := s.CreateDataTransfer(model.DataTransfer{
		WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionUpload, Status: model.DataTransferStatusPlanned,
		Target: source.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.UpdateDataWorkspace(workspace.ID, tenant.ID, false, DataWorkspaceUpdate{StorageBackendID: &target.ID}); !errors.Is(err, ErrConflict) {
		t.Fatalf("metadata update moved a workspace with an active transfer: %v", err)
	}
	if _, err := s.CompleteDataBackendMigration(workspace, transfer, true, []string{snapshot.ID}); !errors.Is(err, ErrConflict) {
		t.Fatalf("cutover moved a workspace with an active upload: %v", err)
	}
	if _, err := s.CancelDataTransfer(activeUpload.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`DELETE FROM fugue_data_transfers WHERE id=$1`, activeUpload.ID); err != nil {
		t.Fatal(err)
	}
	assertState := func(backend, status string, transfers int) model.DataWorkspace {
		t.Helper()
		current, err := s.GetDataWorkspace(workspace.ID, tenant.ID, false)
		if err != nil || current.StorageBackendID != backend {
			t.Fatalf("workspace backend is %q, want %q: %v", current.StorageBackendID, backend, err)
		}
		stored, err := s.GetDataTransfer(transfer.ID)
		if err != nil || stored.Status != status {
			t.Fatalf("transfer status is %q, want %q: %v", stored.Status, status, err)
		}
		all, err := s.ListDataTransfers(tenant.ID, workspace.ID, false)
		if err != nil || len(all) != transfers {
			t.Fatalf("transfer count is %d, want %d: %v", len(all), transfers, err)
		}
		return current
	}
	assertState(source.ID, model.DataTransferStatusRunning, 1)
	if _, err := s.db.Exec(`ALTER TABLE fugue_data_transfers ADD CONSTRAINT test_block_cutover CHECK (status <> 'completed')`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteDataBackendMigration(workspace, transfer, true, []string{snapshot.ID}); err == nil {
		t.Fatal("cutover succeeded with a rejected terminal record")
	}
	assertState(source.ID, model.DataTransferStatusRunning, 1)
	if _, err := s.db.Exec(`ALTER TABLE fugue_data_transfers DROP CONSTRAINT test_block_cutover`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CompleteDataBackendMigration(workspace, transfer, true, []string{snapshot.ID}); err != nil {
		t.Fatal(err)
	}
	cutover := assertState(target.ID, model.DataTransferStatusCompleted, 1)
	targetOnly, err := s.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID, Version: "added-after-cutover", CreatedAt: now.Add(-time.Hour),
		Manifest: model.DataManifest{Entries: []model.DataManifestEntry{{
			AssetName: "fixture", RelativePath: "only-on-target", Kind: model.DataManifestEntryKindFile,
			SHA256: strings.Repeat("a", 64), Size: 5,
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.RollbackDataBackendMigration(cutover, transfer.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("rollback lost a live target-only object: %v", err)
	}
	if _, err := s.UpdateDataWorkspace(workspace.ID, tenant.ID, false, DataWorkspaceUpdate{StorageBackendID: &source.ID}); !errors.Is(err, ErrConflict) {
		t.Fatalf("metadata update bypassed migration coverage: %v", err)
	}
	assertState(target.ID, model.DataTransferStatusCompleted, 1)
	if _, err := s.DeleteDataSnapshot(workspace.ID, targetOnly.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`ALTER TABLE fugue_data_transfers ADD CONSTRAINT test_block_rollback CHECK (message NOT LIKE 'rollback of %')`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.RollbackDataBackendMigration(cutover, transfer.ID); err == nil {
		t.Fatal("rollback succeeded with a rejected terminal record")
	}
	assertState(target.ID, model.DataTransferStatusCompleted, 1)
	if _, err := s.db.Exec(`ALTER TABLE fugue_data_transfers DROP CONSTRAINT test_block_rollback`); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.RollbackDataBackendMigration(cutover, transfer.ID); err != nil {
		t.Fatal(err)
	}
	assertState(source.ID, model.DataTransferStatusCompleted, 2)
	if _, _, err := s.RollbackDataBackendMigration(cutover, transfer.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale rollback changed durable state: %v", err)
	}
	assertState(source.ID, model.DataTransferStatusCompleted, 2)
}
