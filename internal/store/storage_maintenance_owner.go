package store

import (
	"context"
	"database/sql"
	"errors"
)

const (
	storageMaintenanceLock     = "fugue-storage-maintenance-v1"
	storageMaintenanceOwnerKey = "storage-maintenance-writer/v1"
	backupMaintenanceOwnerKey  = "backup-maintenance-writer/v1"
)

// WithAPIStorageMaintenance runs the API workspace lane and, until transfer,
// the backup lane. A handoff must acquire the legacy API lock while changing
// either owner. Foreground submission and reads do not use this gate.
func (s *Store) WithAPIStorageMaintenance(ctx context.Context, run func(includeBackup bool) error) error {
	if run == nil {
		return ErrInvalidInput
	}
	_, err := s.withAdvisoryLock(ctx, storageMaintenanceLock, func(ctx context.Context, conn *sql.Conn) error {
		workspaceAPI, err := storageMaintenanceOwnedByAPI(ctx, conn, storageMaintenanceOwnerKey)
		if err != nil || !workspaceAPI {
			return err
		}
		backupAPI, backupErr := storageMaintenanceOwnedByAPI(ctx, conn, backupMaintenanceOwnerKey)
		return errors.Join(backupErr, run(backupAPI))
	})
	return err
}

func storageMaintenanceOwnedByAPI(ctx context.Context, conn *sql.Conn, key string) (bool, error) {
	var owner string
	err := conn.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, key).Scan(&owner)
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
		return false, errors.New("unknown maintenance writer for " + key)
	}
}
