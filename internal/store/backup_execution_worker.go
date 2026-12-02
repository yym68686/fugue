package store

import (
	"context"

	"fugue/internal/store/backupexecutionpg"
)

func OpenBackupExecutionWorker(ctx context.Context, dsn, key string) (*backupexecutionpg.BackupExecutionWorker, error) {
	return backupexecutionpg.Open(ctx, dsn, key, openPostgresDatabase)
}
