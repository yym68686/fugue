package store

import (
	"errors"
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
	transfer, err := s.CreateDataTransfer(model.DataTransfer{WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionMigrate,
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
	if _, err := s.CompleteDataBackendMigration(workspace, transfer, true, nil); !errors.Is(err, ErrConflict) {
		t.Fatalf("cutover accepted a snapshot outside the copy: %v", err)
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
