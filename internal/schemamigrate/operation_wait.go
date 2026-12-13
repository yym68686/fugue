package schemamigrate

import (
	"context"
	"fmt"
)

// NULL identifies legacy writes. New writers always store the status, even
// when there is no wait. A pre-upgrade worker does not know about this column:
// discard the previous status's state on its first transition, so a later
// requeue cannot revive an earlier attempt's wait. No row backfill is needed.
const operationWaitSQL = `
ALTER TABLE fugue_operations ADD COLUMN IF NOT EXISTS controller_wait jsonb;
CREATE OR REPLACE FUNCTION fugue_clear_previous_operation_wait() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
 NEW.controller_wait := NULL;
 RETURN NEW;
END
$$;
DROP TRIGGER IF EXISTS fugue_clear_previous_operation_wait ON fugue_operations;
CREATE TRIGGER fugue_clear_previous_operation_wait BEFORE UPDATE OF status ON fugue_operations
 FOR EACH ROW WHEN (OLD.status IS DISTINCT FROM NEW.status AND NEW.controller_wait->>'status' <> NEW.status)
 EXECUTE FUNCTION fugue_clear_previous_operation_wait();`

func MigrateOperationWait(ctx context.Context, databaseURL string) error {
	dsn, err := normalizeDatabaseURL(databaseURL)
	if err != nil {
		return err
	}
	ctx, cancel := boundedContext(ctx)
	defer cancel()
	db, err := openDatabase(dsn)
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
	if _, err = tx.ExecContext(ctx, operationWaitSQL); err != nil {
		return fmt.Errorf("migrate operation wait: %w", err)
	}
	return tx.Commit()
}
