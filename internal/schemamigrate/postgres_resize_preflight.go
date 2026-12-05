package schemamigrate

import (
	"context"
	"fmt"
)

const postgresResizePreflightSQL = `CREATE TABLE IF NOT EXISTS fugue_postgres_resize_preflight (
	tenant_id TEXT NOT NULL REFERENCES fugue_tenants(id) ON DELETE CASCADE,
	service_id TEXT NOT NULL REFERENCES fugue_backing_services(id) ON DELETE CASCADE,
	probe_path TEXT NOT NULL,
	primary_identity TEXT NOT NULL,
	reason TEXT NOT NULL,
	retry_at TIMESTAMPTZ NOT NULL,
	PRIMARY KEY (tenant_id, service_id, probe_path)
);
CREATE INDEX IF NOT EXISTS idx_fugue_postgres_resize_preflight_service_id ON fugue_postgres_resize_preflight (service_id);
`

// MigratePostgresResizePreflight installs additive retry state before the
// controller rollout. No legacy schema replay or serving data rewrite is needed.
func MigratePostgresResizePreflight(ctx context.Context, databaseURL string) error {
	databaseURL, err := normalizeDatabaseURL(databaseURL)
	if err != nil {
		return err
	}
	ctx, cancel := boundedContext(ctx)
	defer cancel()
	db, err := openDatabase(databaseURL)
	if err != nil {
		return err
	}
	defer db.Close()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SET LOCAL lock_timeout = '2s'`); err != nil {
		return err
	}
	if _, err = tx.ExecContext(ctx, postgresResizePreflightSQL); err != nil {
		return fmt.Errorf("migrate PostgreSQL resize preflight: %w", err)
	}
	return tx.Commit()
}
