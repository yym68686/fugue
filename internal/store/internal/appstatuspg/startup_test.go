package appstatuspg

import (
	"database/sql"
	"testing"
	"time"

	"fugue/internal/testpostgres"
)

func TestRepairFailedImportsUsesTheStartupTransaction(t *testing.T) {
	db, err := sql.Open("pgx", testpostgres.Database(t, "failed-import-startup"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	for _, statement := range []string{
		`CREATE TEMP TABLE fugue_apps (id text, status_json jsonb, updated_at timestamptz) ON COMMIT DROP`,
		`CREATE TEMP TABLE fugue_operations (id text, app_id text, error_message text, type text, status text, updated_at timestamptz, created_at timestamptz) ON COMMIT DROP`,
	} {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_apps VALUES
		('importing', '{"phase":"importing","kept":true}', $1), ('healthy', '{"phase":"running"}', $1)`, now); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_operations VALUES
		('old', 'importing', 'old error', 'import', 'failed', $1, $1),
		('new', 'importing', ' ', 'import', 'failed', $2, $2),
		('ignored', 'healthy', 'error', 'import', 'failed', $2, $2)`, now, now.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := RepairFailedImports(ctx, tx); err != nil {
		t.Fatal(err)
	}
	var phase, operation, message string
	var kept bool
	var updated time.Time
	if err := tx.QueryRowContext(ctx, `SELECT status_json->>'phase', status_json->>'last_operation_id',
		status_json->>'last_message', (status_json->>'kept')::boolean, updated_at
		FROM fugue_apps WHERE id = 'importing'`).Scan(&phase, &operation, &message, &kept, &updated); err != nil {
		t.Fatal(err)
	}
	if phase != "failed" || operation != "new" || message != "operation failed" || !kept || !updated.Equal(now.Add(time.Minute)) {
		t.Fatalf("unexpected repaired app: %s %s %s %t %s", phase, operation, message, kept, updated)
	}
	if err := tx.QueryRowContext(ctx, `SELECT status_json->>'phase' FROM fugue_apps WHERE id = 'healthy'`).Scan(&phase); err != nil || phase != "running" {
		t.Fatalf("unrelated app changed: %s %v", phase, err)
	}
}
