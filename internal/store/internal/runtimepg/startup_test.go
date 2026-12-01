package runtimepg

import (
	"database/sql"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testpostgres"
)

func TestRuntimeStartupSeedsAndBackfillsInOneTransaction(t *testing.T) {
	db, err := sql.Open("pgx", testpostgres.Database(t, "runtime-startup"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_runtimes WHERE id = 'runtime_managed_shared'`); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_runtimes (id, name, type, status, created_at, updated_at)
		VALUES ('legacy-runtime', 'runtime', $1, $2, NOW(), NOW())`, model.RuntimeTypeExternalOwned, model.RuntimeStatusActive); err != nil {
		t.Fatal(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_machines (id, name, connection_mode, status, runtime_id, last_seen_at, created_at, updated_at)
		VALUES ('legacy-machine', 'machine', 'agent', 'active', 'legacy-runtime', NOW(), NOW(), NOW())`); err != nil {
		t.Fatal(err)
	}
	if err := EnsureManagedShared(ctx, tx); err != nil {
		t.Fatal(err)
	}
	if err := BackfillMetadata(ctx, tx); err != nil {
		t.Fatal(err)
	}
	var name, mode, labels string
	if err := tx.QueryRowContext(ctx, `SELECT machine_name, access_mode, labels_json->>'managed'
		FROM fugue_runtimes WHERE id = 'runtime_managed_shared'`).Scan(&name, &mode, &labels); err != nil || name != "managed-shared" || mode != model.RuntimeAccessModePlatformShared || labels != "true" {
		t.Fatalf("shared runtime: %s %s %s %v", name, mode, labels, err)
	}
	var seen bool
	if err := tx.QueryRowContext(ctx, `SELECT machine_name, connection_mode, last_heartbeat_at IS NOT NULL
		FROM fugue_runtimes WHERE id = 'legacy-runtime'`).Scan(&name, &mode, &seen); err != nil || name != "machine" || mode != "agent" || !seen {
		t.Fatalf("legacy runtime: %s %s %t %v", name, mode, seen, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_runtimes WHERE id = 'legacy-runtime')`).Scan(&exists); err != nil || exists {
		t.Fatalf("legacy runtime escaped the startup transaction: %t %v", exists, err)
	}
}
