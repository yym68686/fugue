package store

import (
	"context"
	"database/sql"
	"errors"
)

const (
	storageMaintenanceLock     = "fugue-storage-maintenance-v1"
	storageMaintenanceOwnerKey = "storage-maintenance-writer/v1"
)

// WithAPIStorageMaintenance runs only the background API executor. The lock
// matches the legacy executor, and any future transfer must acquire that same
// lock before changing the owner. Foreground submission/read paths do not use
// this gate. The owner record is not an observation checkpoint.
func (s *Store) WithAPIStorageMaintenance(ctx context.Context, run func() error) error {
	if run == nil {
		return ErrInvalidInput
	}
	_, err := s.withAdvisoryLock(ctx, storageMaintenanceLock, func(ctx context.Context, conn *sql.Conn) error {
		var owner string
		err := conn.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, storageMaintenanceOwnerKey).Scan(&owner)
		if errors.Is(err, sql.ErrNoRows) {
			return run()
		}
		if err != nil {
			return err
		}
		switch owner {
		case "api":
			return run()
		case "worker":
			return nil
		default:
			return errors.New("unknown storage maintenance writer")
		}
	})
	return err
}
