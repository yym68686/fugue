package schemamigrate

import (
	"database/sql"
	"testing"
	"time"

	"fugue/internal/testpostgres"
)

func TestPassiveASNWorkerMigrationPreservesExistingWriterAndCheckpoint(t *testing.T) {
	dsn := testpostgres.Database(t, "")
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	exec := func(statement string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, statement, args...); err != nil {
			t.Fatal(err)
		}
	}
	// Exercise cold installation only on the disposable cloned fixture.
	exec(`DROP SCHEMA IF EXISTS fugue_passive_asn CASCADE`)
	const checkpoint = `{"observed_at":"2025-01-01T12:00:00Z","mapping":"fixture"}`
	const seed = `INSERT INTO public.fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value`
	exec(seed, "edge-passive-asn-writer/v1", "api")
	var key string
	if err := db.QueryRowContext(ctx, `SELECT 'observation/v1/' || encode(sha256(convert_to('edge-passive-asn-comparison/v1','UTF8')),'hex')`).Scan(&key); err != nil {
		t.Fatal(err)
	}
	exec(seed, key, checkpoint)
	for pass := range 2 {
		if err := MigratePassiveASNWorker(ctx, dsn); err != nil {
			t.Fatal(err)
		}
		if pass == 0 {
			exec(`INSERT INTO fugue_passive_asn.comparison_trial_acl VALUES
				('11111111-1111-4111-8111-111111111111', '22222222-2222-4222-8222-222222222222', 'test_reader', true)`)
			// Model an old active-epoch publisher and a new legacy publisher
			// independently retaining progress when the schema job is retried.
			exec(`INSERT INTO fugue_passive_asn.route_inventory VALUES
				(true, 3, now(), '[{"id":"epoch-fixture"}]'::jsonb)`)
			exec(`INSERT INTO fugue_passive_asn.legacy_route_inventory VALUES
				(true, 4, now(), '[{"id":"legacy-fixture"}]'::jsonb)`)
		}
		var closed bool
		if err := db.QueryRowContext(ctx, `SELECT closed FROM fugue_passive_asn.comparison_trial_acl
			WHERE journal_uid='11111111-1111-4111-8111-111111111111'`).Scan(&closed); err != nil || !closed {
			t.Fatalf("migration did not preserve the trial closure: %v, %v", closed, err)
		}
		var preserved bool
		if err := db.QueryRowContext(ctx, `SELECT
			EXISTS (SELECT FROM fugue_passive_asn.route_inventory WHERE singleton AND activation_generation=3
				AND nodes='[{"id":"epoch-fixture"}]'::jsonb)
			AND EXISTS (SELECT FROM fugue_passive_asn.legacy_route_inventory WHERE singleton AND activation_generation=4
				AND nodes='[{"id":"legacy-fixture"}]'::jsonb)`).Scan(&preserved); err != nil || !preserved {
			t.Fatalf("route inventory was not preserved: %v", err)
		}
		var owner, stored string
		var observed time.Time
		if err := db.QueryRowContext(ctx, `SELECT p.owner,p.observed_at,m.value FROM fugue_passive_asn.progress_v1() p JOIN public.fugue_meta m ON m.key=$1`, key).Scan(&owner, &observed, &stored); err != nil {
			t.Fatal(err)
		}
		if owner != "api" || stored != checkpoint || !observed.Equal(time.Date(2025, 1, 1, 12, 0, 0, 0, time.UTC)) {
			t.Fatalf("migration changed durable owner or checkpoint: owner=%q timestamp=%v", owner, observed)
		}
		var admitted bool
		if err := db.QueryRowContext(ctx, `SELECT admitted FROM fugue_passive_asn.claim_checkpoint_v1()`).Scan(&admitted); err != nil || admitted {
			t.Fatalf("worker admitted while API is owner: %v, %v", admitted, err)
		}
	}
}
