package schemamigrate

import (
	"context"
	"database/sql"
	"fugue/internal/testkit"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"
)

func TestPlatformArtifactReadIndexPostgres(t *testing.T) {
	dsn := os.Getenv("FUGUE_ARTIFACT_INDEX_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set FUGUE_ARTIFACT_INDEX_TEST_DATABASE_URL to a disposable loopback database")
	}
	u, err := url.Parse(dsn)
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.HasPrefix(u.Path, "/fugue_test_artifact_index")), "requires a disposable loopback fugue_test_artifact_index database")
	db, err := sql.Open("pgx", dsn)
	testkit.NoErr(t, err)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, `CREATE TABLE fugue_platform_artifacts (id text PRIMARY KEY, updated_at timestamptz NOT NULL, content_json jsonb NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	cleanup := func() {
		if _, err := db.Exec(`DROP TABLE IF EXISTS fugue_platform_artifacts`); err != nil {
			t.Error(err)
		}
		_ = db.Close()
	}
	t.Cleanup(cleanup)
	// Duplicate timestamps exercise the deterministic id tie-breaker.
	if _, err := db.ExecContext(ctx, `INSERT INTO fugue_platform_artifacts SELECT n::text, '2026-01-01'::timestamptz + (n / 3) * interval '1 second', jsonb_build_object('value',repeat(md5(n::text),40)) FROM generate_series(1,10000) n`); err != nil {
		t.Fatal(err)
	}
	const resultSQL = `SELECT md5(string_agg(id || content_json::text, ',' ORDER BY updated_at DESC, id ASC)) FROM (SELECT * FROM fugue_platform_artifacts ORDER BY updated_at DESC, id ASC LIMIT 500) selected`
	var before, after string
	testkit.NoErr(t, db.QueryRowContext(ctx, resultSQL).Scan(&before))

	// Keep a writer transaction open so the online builder cannot finish its
	// first phase; concurrent updates must remain possible.
	writer, err := db.BeginTx(ctx, nil)
	testkit.NoErr(t, err)
	defer writer.Rollback()
	if _, err := writer.ExecContext(ctx, `UPDATE fugue_platform_artifacts SET content_json=content_json WHERE id='1'`); err != nil {
		t.Fatal(err)
	}
	buildCtx, stopBuild := context.WithCancel(ctx)
	build := make(chan error, 1)
	go func() { build <- MigratePlatformArtifactReadIndex(buildCtx, dsn) }()
	defer stopBuild()
	waitForIndexBuild(t, ctx, db)
	if _, err := writer.ExecContext(ctx, `UPDATE fugue_platform_artifacts SET content_json=content_json WHERE id='2'`); err != nil {
		t.Fatalf("concurrent write blocked: %v", err)
	}
	stopBuild()
	if err := <-build; err == nil {
		t.Fatal("canceled builder succeeded")
	}
	testkit.NoErr(t, writer.Commit())
	// PostgreSQL leaves an invalid index after cancellation. A retry repairs
	// exactly that definition, and a completed second run retains its OID.
	valid, exists, err := inspectPlatformArtifactReadIndex(ctx, db)
	testkit.Requiref(t, !(err != nil || valid || !exists), "canceled state valid=%v exists=%v error=%v", valid, exists, err)
	testkit.NoErr(t, MigratePlatformArtifactReadIndex(ctx, dsn))
	var oidBefore, oidAfter int64
	testkit.NoErr(t, db.QueryRowContext(ctx, `SELECT to_regclass($1)::oid`, platformArtifactReadIndexName).Scan(&oidBefore))
	testkit.NoErr(t, MigratePlatformArtifactReadIndex(ctx, dsn))
	testkit.NoErr(t, db.QueryRowContext(ctx, `SELECT to_regclass($1)::oid`, platformArtifactReadIndexName).Scan(&oidAfter))
	testkit.Require(t, oidBefore == oidAfter, "idempotent migration rebuilt a valid index")
	testkit.NoErr(t, db.QueryRowContext(ctx, resultSQL).Scan(&after))
	testkit.Require(t, before == after, "index migration changed ordered data")
	rows, err := db.QueryContext(ctx, `EXPLAIN SELECT * FROM fugue_platform_artifacts ORDER BY updated_at DESC, id ASC LIMIT 500`)
	testkit.NoErr(t, err)
	var plan string
	for rows.Next() {
		var line string
		testkit.NoErr(t, rows.Scan(&line))
		plan += line + "\n"
	}
	testkit.NoErr(t, rows.Close())
	testkit.Requiref(t, !(!strings.Contains(plan, platformArtifactReadIndexName) || strings.Contains(plan, "Sort")), "unexpected plan: %s", plan)
	if _, err := db.ExecContext(ctx, `DROP INDEX `+platformArtifactReadIndexName+`; CREATE INDEX `+platformArtifactReadIndexName+` ON fugue_platform_artifacts(id)`); err != nil {
		t.Fatal(err)
	}
	if err := MigratePlatformArtifactReadIndex(ctx, dsn); err == nil || !strings.Contains(err.Error(), "unexpected definition") {
		t.Fatalf("mismatched definition was not rejected: %v", err)
	}
}

func waitForIndexBuild(t *testing.T, ctx context.Context, db *sql.DB) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		var count int
		testkit.NoErr(t, db.QueryRowContext(ctx, `SELECT count(*) FROM pg_stat_progress_create_index WHERE relid='fugue_platform_artifacts'::regclass`).Scan(&count))
		if count > 0 {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("online index builder did not reach the concurrent phase")
}
