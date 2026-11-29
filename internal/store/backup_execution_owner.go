package store

import (
	"context"
	"database/sql"
	"errors"
)

const backupExecutionOwnerKey = "backup-execution/owner/v1"

// APIOwnsBackupExecution controls compatibility dispatch and synchronous
// waiting. Claim admission checks the same owner under a transaction lock.
func (s *Store) APIOwnsBackupExecution(ctx context.Context) (bool, error) {
	return apiOwnsBackupExecution(ctx, s.db)
}

func apiOwnsBackupExecution(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (bool, error) {
	var owner string
	err := db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key = $1`, backupExecutionOwnerKey).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return true, nil
	case "worker":
		return false, nil
	default:
		return false, errors.New("unknown backup execution owner")
	}
}

func admitAPIBackupExecutionMutation(ctx context.Context, tx *sql.Tx) error {
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, backupExecutionOwnerKey).Scan(&held); err != nil {
		return err
	}
	if !held {
		return ErrConflict
	}
	owned, err := apiOwnsBackupExecution(ctx, tx)
	if err != nil {
		return err
	}
	if !owned {
		return ErrConflict
	}
	return nil
}
