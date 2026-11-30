package store

import (
	"context"
	"database/sql"

	"fugue/internal/store/contract"
	"fugue/internal/store/internal/backupfence"
)

const (
	BackupArtifactGCLock        = contract.BackupArtifactGCLock
	BackupFailedRunObjectGCLock = contract.BackupFailedRunObjectGCLock
	BackupLonghornErrorGCLock   = contract.BackupLonghornErrorGCLock
)

func (s *Store) APIOwnsBackupExecution(ctx context.Context) (bool, error) {
	return backupfence.APIOwnsExecution(ctx, s.db)
}

func (s *Store) WithBackupExecutionAttempt(ctx context.Context, runID string, execute func()) (bool, error) {
	return s.backupExecutionFence.WithAPIAttempt(ctx, func() (*sql.DB, error) {
		return openPostgresDatabase(s.databaseURL)
	}, runID, execute)
}

func (s *Store) WithAPIBackupCleanup(ctx context.Context, lock string, cleanup func() error) (bool, error) {
	return backupfence.WithAPICleanup(ctx, lock, s.WithAdvisoryLock, s.APIOwnsBackupExecution, cleanup)
}

func (s *Store) TransferBackupExecutionToWorker(ctx context.Context, verifyCoordination func(context.Context) (bool, error)) (bool, error) {
	return backupfence.TransferToWorker(ctx, s.db, verifyCoordination)
}
