package store

import (
	"fugue/internal/model"
	"fugue/internal/store/internal/workspacetransfer"
)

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
