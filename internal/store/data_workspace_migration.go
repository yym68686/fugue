package store

import (
	"context"
	"database/sql"
	"strings"
	"time"

	"fugue/internal/model"
)

// CompleteDataBackendMigration commits a verified copy's terminal record and
// its optional workspace pointer in the same transaction.
func (s *Store) CompleteDataBackendMigration(workspace model.DataWorkspace, transfer model.DataTransfer, cutover bool, snapshotIDs []string) (model.DataTransfer, error) {
	if transfer.ID == "" || transfer.WorkspaceID != workspace.ID || transfer.Direction != model.DataTransferDirectionMigrate ||
		transfer.Status != model.DataTransferStatusCompleted || transfer.UpdatedAt.IsZero() {
		return model.DataTransfer{}, ErrInvalidInput
	}
	return dataReferenceMutation(s, func() (model.DataTransfer, error) {
		if err := s.checkDataWorkspaceActive(workspace.ID); err != nil {
			return model.DataTransfer{}, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return model.DataTransfer{}, err
		}
		defer tx.Rollback()
		current, err := readDataTransfer(ctx, tx, transfer.ID, true)
		if err != nil {
			return model.DataTransfer{}, err
		}
		if current.WorkspaceID != workspace.ID || current.TenantID != workspace.TenantID || current.Direction != model.DataTransferDirectionMigrate ||
			current.Source != transfer.Source || current.Target != transfer.Target || current.Status != model.DataTransferStatusRunning ||
			!current.UpdatedAt.Equal(transfer.UpdatedAt) || current.BytesDone != transfer.BytesDone || current.FilesDone != transfer.FilesDone {
			return model.DataTransfer{}, ErrConflict
		}
		if cutover {
			if current.Source != workspace.StorageBackendID || current.FilesDone != current.FilesTotal || current.BytesDone != current.BytesTotal {
				return model.DataTransfer{}, ErrConflict
			}
			// The reference lock excludes new snapshots until commit. An ID
			// identifies an immutable manifest. Deleted snapshots are harmless.
			var uncovered bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
	SELECT 1 FROM fugue_data_snapshots WHERE workspace_id=$1 AND deleted_at IS NULL
	AND NOT (id=ANY(COALESCE($2::text[], ARRAY[]::text[])))
)`, workspace.ID, snapshotIDs).Scan(&uncovered); err != nil {
				return model.DataTransfer{}, err
			}
			if uncovered {
				return model.DataTransfer{}, ErrConflict
			}
			if _, err := swapDataWorkspaceBackend(ctx, tx, workspace, current.Target); err != nil {
				return model.DataTransfer{}, err
			}
		}
		current.Status = transfer.Status
		current.StartedAt = transfer.StartedAt
		current.FinishedAt = transfer.FinishedAt
		current.Message = transfer.Message
		updated, err := updateDataTransferRecord(ctx, tx, current)
		if err != nil {
			return model.DataTransfer{}, err
		}
		if err := tx.Commit(); err != nil {
			return model.DataTransfer{}, mapDBErr(err)
		}
		return updated, nil
	})
}

// RollbackDataBackendMigration changes the pointer only if the recorded target
// is still current. The rollback record is committed with the pointer change.
func (s *Store) RollbackDataBackendMigration(workspace model.DataWorkspace, transferID string) (model.DataWorkspace, model.DataTransfer, error) {
	type result struct {
		workspace model.DataWorkspace
		transfer  model.DataTransfer
	}
	if strings.TrimSpace(transferID) == "" {
		return model.DataWorkspace{}, model.DataTransfer{}, ErrInvalidInput
	}
	out, err := dataReferenceMutation(s, func() (result, error) {
		if err := s.checkDataWorkspaceActive(workspace.ID); err != nil {
			return result{}, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return result{}, err
		}
		defer tx.Rollback()
		migration, err := readDataTransfer(ctx, tx, strings.TrimSpace(transferID), true)
		if err != nil {
			return result{}, err
		}
		if migration.WorkspaceID != workspace.ID || migration.TenantID != workspace.TenantID || migration.Direction != model.DataTransferDirectionMigrate ||
			migration.Status != model.DataTransferStatusCompleted || migration.Source == "" || migration.Message == "dry-run" {
			return result{}, ErrInvalidInput
		}
		if migration.Target != workspace.StorageBackendID {
			return result{}, ErrConflict
		}
		updated, err := swapDataWorkspaceBackend(ctx, tx, workspace, migration.Source)
		if err != nil {
			return result{}, err
		}
		now := time.Now().UTC()
		rollback, err := insertDataTransfer(ctx, tx, workspace.TenantID, model.DataTransfer{
			WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionMigrate, Status: model.DataTransferStatusCompleted,
			Source: migration.Target, Target: migration.Source, Message: "rollback of " + migration.ID, Manifest: migration.Manifest,
			BytesTotal: migration.BytesTotal, BytesDone: migration.BytesTotal, FilesTotal: migration.FilesTotal, FilesDone: migration.FilesTotal,
			StartedAt: &now, FinishedAt: &now,
		})
		if err != nil {
			return result{}, err
		}
		if err := tx.Commit(); err != nil {
			return result{}, mapDBErr(err)
		}
		return result{workspace: updated, transfer: rollback}, nil
	})
	return out.workspace, out.transfer, err
}

func swapDataWorkspaceBackend(ctx context.Context, tx *sql.Tx, workspace model.DataWorkspace, targetID string) (model.DataWorkspace, error) {
	var current string
	err := tx.QueryRowContext(ctx, `SELECT storage_backend_id FROM fugue_data_workspaces WHERE id=$1 AND COALESCE(tenant_id,'')=$2 FOR UPDATE`, workspace.ID, workspace.TenantID).Scan(&current)
	if err != nil {
		return model.DataWorkspace{}, mapDBErr(err)
	}
	if current != workspace.StorageBackendID {
		return model.DataWorkspace{}, ErrConflict
	}
	updated, err := scanDataWorkspace(tx.QueryRowContext(ctx, `
UPDATE fugue_data_workspaces w SET storage_backend_id=b.id, updated_at=$4
FROM (SELECT id FROM fugue_data_backends WHERE id=$3 AND (tenant_id IS NULL OR tenant_id=$2) FOR KEY SHARE) b
WHERE w.id=$1
RETURNING w.id, COALESCE(w.tenant_id,''), w.project_id, w.name, w.slug, w.default_region, w.storage_backend_id, w.quota_bytes, w.used_bytes, w.assets_json, w.created_at, w.updated_at
`, workspace.ID, workspace.TenantID, targetID, time.Now().UTC()))
	return updated, mapDBErr(err)
}
