package automationshadow

import (
	"context"
	"database/sql"
)

// PostgresCursor binds the worker to its own cursor. Its database role needs
// EXECUTE on the two shadow functions, not access to fugue_meta.
type PostgresCursor struct{ DB *sql.DB }

var _ Checkpoints = PostgresCursor{}

func (p PostgresCursor) ReadAutomationShadowCursor(ctx context.Context) ([]byte, error) {
	return readPostgresShadowCursor(ctx, p.DB)
}

func readPostgresShadowCursor(ctx context.Context, db postgresQueryer) ([]byte, error) {
	var value sql.NullString
	if err := db.QueryRowContext(ctx, "SELECT fugue_automation_shadow.read_cursor_v1()").Scan(&value); err != nil {
		return nil, err
	}
	if !value.Valid {
		return nil, nil
	}
	return []byte(value.String), nil
}

func (p PostgresCursor) CompareAndSwapAutomationShadowCursor(ctx context.Context, previous, next []byte) (bool, error) {
	return compareAndSwapPostgresShadowCursor(ctx, p.DB, previous, next)
}

func compareAndSwapPostgresShadowCursor(ctx context.Context, db postgresQueryer, previous, next []byte) (bool, error) {
	var expected any
	if previous != nil {
		expected = string(previous)
	}
	var changed bool
	err := db.QueryRowContext(ctx, "SELECT fugue_automation_shadow.compare_and_swap_cursor_v1($1, $2)",
		expected, string(next)).Scan(&changed)
	return changed, err
}
