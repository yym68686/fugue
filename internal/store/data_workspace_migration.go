package store

import (
	"context"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/workspacetransfer"
)

func (s *Store) StartDataBackendMigration(transfer model.DataTransfer) (model.DataTransfer, error) {
	if transfer.ID != "" || transfer.Direction != model.DataTransferDirectionMigrate || transfer.Status != model.DataTransferStatusRunning ||
		transfer.Source == "" || transfer.Target == "" || transfer.Source == transfer.Target || transfer.BytesDone != 0 || transfer.FilesDone != 0 || len(transfer.PlanBlobs) != 0 {
		return model.DataTransfer{}, ErrInvalidInput
	}
	return dataReferenceMutation(s, func() (model.DataTransfer, error) {
		if err := s.checkDataWorkspaceActive(transfer.WorkspaceID); err != nil {
			return model.DataTransfer{}, err
		}
		workspace, err := s.GetDataWorkspace(transfer.WorkspaceID, "", true)
		if err != nil {
			return model.DataTransfer{}, err
		}
		if workspace.ID != transfer.WorkspaceID || workspace.StorageBackendID != transfer.Source ||
			(transfer.TenantID != "" && transfer.TenantID != workspace.TenantID) {
			return model.DataTransfer{}, ErrConflict
		}
		target, err := s.pgGetDataBackend(transfer.Target, workspace.TenantID, false, true)
		if err != nil {
			return model.DataTransfer{}, err
		}
		if target.ID != transfer.Target {
			return model.DataTransfer{}, ErrConflict
		}
		transfer.TenantID = workspace.TenantID
		transfer.Manifest = model.NormalizeDataManifest(transfer.Manifest)
		transfer.BytesTotal = transfer.Manifest.TotalBytes
		transfer.FilesTotal = transfer.Manifest.FileCount
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return workspacetransfer.Insert(ctx, s.db, workspace.TenantID, transfer)
	})
}

func (s *Store) UpdateDataBackendMigrationProgress(transfer model.DataTransfer) (model.DataTransfer, error) {
	if transfer.ID == "" || transfer.UpdatedAt.IsZero() || transfer.Direction != model.DataTransferDirectionMigrate ||
		(transfer.Status != model.DataTransferStatusRunning && transfer.Status != model.DataTransferStatusFailed) {
		return model.DataTransfer{}, ErrInvalidInput
	}
	return dataReferenceMutation(s, func() (model.DataTransfer, error) {
		workspaceID, err := s.dataTransferWorkspaceID(transfer.ID)
		if err != nil {
			return model.DataTransfer{}, err
		}
		if workspaceID != transfer.WorkspaceID {
			return model.DataTransfer{}, ErrConflict
		}
		if err := s.checkDataWorkspaceActive(workspaceID); err != nil && (err != ErrDataWorkspaceRetiring || transfer.Status != model.DataTransferStatusFailed) {
			return model.DataTransfer{}, err
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return workspacetransfer.UpdateMigration(ctx, s.db, transfer)
	})
}

// cancelDataBackendMigration preserves the immutable copy record and only
// changes cancellation fields.
func (s *Store) cancelDataBackendMigration(transfer model.DataTransfer) (model.DataTransfer, error) {
	if transfer.ID == "" || transfer.WorkspaceID == "" || transfer.UpdatedAt.IsZero() || transfer.FinishedAt == nil ||
		transfer.Direction != model.DataTransferDirectionMigrate || transfer.Status != model.DataTransferStatusCanceled {
		return model.DataTransfer{}, ErrInvalidInput
	}
	return dataReferenceMutation(s, func() (model.DataTransfer, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		return workspacetransfer.CancelMigration(ctx, s.db, transfer)
	})
}

func (s *Store) CompleteDataBackendMigration(workspace model.DataWorkspace, transfer model.DataTransfer, cutover bool, snapshotIDs []string) (model.DataTransfer, error) {
	return dataReferenceMutation(s, func() (model.DataTransfer, error) {
		if err := s.checkDataWorkspaceActive(workspace.ID); err != nil {
			return model.DataTransfer{}, err
		}
		return workspacetransfer.Complete(s.db, workspace, transfer, cutover, snapshotIDs)
	})
}

func (s *Store) RollbackDataBackendMigration(workspace model.DataWorkspace, transferID string) (model.DataWorkspace, model.DataTransfer, error) {
	result, err := dataReferenceMutation(s, func() (workspacetransfer.RollbackResult, error) {
		if err := s.checkDataWorkspaceActive(workspace.ID); err != nil {
			return workspacetransfer.RollbackResult{}, err
		}
		return workspacetransfer.Rollback(s.db, workspace, transferID)
	})
	return result.Workspace, result.Transfer, err
}
