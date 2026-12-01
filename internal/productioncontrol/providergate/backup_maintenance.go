package providergate

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
)

//go:embed backup_maintenance.sql
var backupMaintenanceSchema string

// ApplyBackupMaintenanceSchema installs an inactive provider freeze. The
// queue administrator closes the old transfer boundary separately.
func ApplyBackupMaintenanceSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("backup maintenance provider database is required")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL statement_timeout = '10s'; SET LOCAL lock_timeout = '250ms'; SET LOCAL search_path = pg_catalog, pg_temp`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, backupMaintenanceSchema); err != nil {
		return fmt.Errorf("install backup maintenance transfer freeze: %w", err)
	}
	return tx.Commit()
}
