package providergate

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
)

//go:embed database_import.sql
var databaseImportSchema string

// ApplyDatabaseImportReleaseSchema installs the journal-backed queue gate.
// The cutover operator freezes the exact resource separately.
func ApplyDatabaseImportReleaseSchema(ctx context.Context, db *sql.DB) error {
	if db == nil {
		return errors.New("database import provider database is required")
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `SET LOCAL statement_timeout = '10s'; SET LOCAL lock_timeout = '250ms'; SET LOCAL search_path = pg_catalog, pg_temp`); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, databaseImportSchema); err != nil {
		return fmt.Errorf("install database import release gate: %w", err)
	}
	return tx.Commit()
}
