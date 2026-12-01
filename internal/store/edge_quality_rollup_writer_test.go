package store

import (
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"

	"github.com/jackc/pgx/v5/pgconn"
)

func TestEdgeQualityRollupWorkerRequiresSeparateDatabaseRole(t *testing.T) {
	dsn := testpostgres.Database(t, "rollup-worker-writer")
	ctx := t.Context()
	role := model.NewID("rollup_writer")
	quotedRole := quotePostgresIntegrationIdentifier(t, role)
	admin, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = admin.Close() })
	if err := schemamigrate.EnsureEdgeQualityRollupOwnerProjection(ctx, admin); err != nil {
		t.Fatal(err)
	}
	password := postgresFixturePassword()
	if _, err := admin.ExecContext(ctx, "CREATE ROLE "+quotedRole+" LOGIN NOSUPERUSER NOCREATEROLE NOCREATEDB PASSWORD '"+password+"'"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, _ = admin.Exec("DROP OWNED BY " + quotedRole)
		_, _ = admin.Exec("DROP ROLE " + quotedRole)
	})
	for _, statement := range []string{
		"GRANT USAGE ON SCHEMA public TO " + quotedRole,
		"GRANT SELECT ON fugue_edge_quality_rollup_owner, fugue_edge_performance_samples TO " + quotedRole,
		"GRANT SELECT, INSERT, UPDATE, DELETE ON fugue_edge_quality_rollups TO " + quotedRole,
		"GRANT SELECT, INSERT, UPDATE ON fugue_edge_quality_rollup_watermarks TO " + quotedRole,
	} {
		if _, err := admin.ExecContext(ctx, statement); err != nil {
			t.Fatal(err)
		}
	}
	if _, closeAdmin, err := observationstorage.OpenWorker(ctx, dsn); err == nil {
		_ = closeAdmin()
		t.Fatal("the owner credential passed worker readiness")
	}
	workerDSN, err := url.Parse(dsn)
	if err != nil {
		t.Fatal(err)
	}
	workerDSN.User = url.UserPassword(role, password)
	worker, closeWorker, err := observationstorage.OpenWorker(ctx, workerDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	defer closeWorker()
	if progress, err := worker.ReadEdgeQualityRollupWorkerProgress(ctx); err != nil || progress.Owner != EdgeQualityRollupAPIWriter || len(progress.Watermarks) != 0 {
		t.Fatalf("unexpected standby progress: %+v %v", progress, err)
	}
	if pass, err := worker.BeginRollupPass(ctx); err != nil || pass != nil {
		t.Fatalf("worker hold before handoff: pass=%t err=%v", pass != nil, err)
	}
	restrictedDB, err := sql.Open("pgx", workerDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = restrictedDB.Close() })
	restricted := &Store{db: restrictedDB}
	if _, err := restricted.TransferEdgeQualityRollupsToWorker(ctx); err == nil {
		t.Fatal("the worker credential could transfer authority")
	}
	if _, err := restricted.ReadObservationCheckpoint(ctx, EdgeQualityRollupWriterCheckpoint); err == nil {
		t.Fatal("the worker can read shared metadata directly")
	}
	checkpoint := &Store{db: admin}
	if ok, err := checkpoint.UpdateObservationCheckpoint(ctx, EdgeQualityRollupWriterCheckpoint, func([]byte) ([]byte, error) {
		t.Fatal("generic checkpoint writer invoked for a rollup owner change")
		return nil, nil
	}); ok || !errors.Is(err, ErrInvalidInput) {
		t.Fatalf("generic checkpoint writer accepted owner update: changed=%t err=%v", ok, err)
	}
	if ok, err := checkpoint.TransferEdgeQualityRollupsToWorker(ctx); err != nil || !ok {
		t.Fatalf("transfer owner: activated=%t err=%v", ok, err)
	}
	pass, err := worker.BeginRollupPass(ctx)
	if err != nil || pass == nil {
		t.Fatalf("worker could not acquire its writer fence through the projection: acquired=%t err=%v", pass != nil, err)
	}
	defer pass.Rollback()
	if _, canChangeWriter := pass.(interface {
		AcquireWriter(EdgeQualityRollupWriter) (bool, error)
	}); canChangeWriter {
		t.Fatal("worker session exposes writer selection")
	}
	end := time.Date(2026, 11, 27, 12, 45, 0, 0, time.UTC)
	start := end.Add(-5 * time.Minute)
	rollups := make([]model.EdgeQualityRollup, 0, 131)
	for i := 0; i < 130; i++ {
		rollups = append(rollups, model.EdgeQualityRollup{Window: "5m", WindowStartedAt: start, WindowEndedAt: end,
			Hostname: fmt.Sprintf("edge-%d.example", i), EdgeGroupID: "worker-test", SampleCount: i + 1})
	}
	latest := rollups[128]
	latest.WindowStartedAt = start.Add(999 * time.Nanosecond)
	latest.Hostname = " .EDGE-128.EXAMPLE. "
	latest.SampleCount = 1000
	rollups = append(rollups, latest)
	if err := pass.Commit(rollups, nil, map[string]time.Time{"5m": end}); err != nil {
		t.Fatal(err)
	}
	var rows, first, last int
	if err := admin.QueryRowContext(ctx, `SELECT count(*),
		max(sample_count) FILTER (WHERE hostname = 'edge-0.example'),
		max(sample_count) FILTER (WHERE hostname = 'edge-128.example')
		FROM fugue_edge_quality_rollups WHERE edge_group_id = 'worker-test'`).Scan(&rows, &first, &last); err != nil || rows != 130 || first != 1 || last != 1000 {
		t.Fatalf("persisted rollups: rows=%d first=%d duplicate=%d err=%v", rows, first, last, err)
	}
	restarted, closeRestarted, err := observationstorage.OpenWorker(ctx, workerDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRestarted()
	if progress, err := restarted.ReadEdgeQualityRollupWorkerProgress(ctx); err != nil || progress.Owner != EdgeQualityRollupWorkerWriter || !progress.Watermarks["5m"].Equal(end) {
		t.Fatalf("restarted worker did not read persisted progress: %+v %v", progress, err)
	}
	if _, err := admin.ExecContext(ctx, `ALTER TABLE fugue_edge_quality_rollups
		ADD CONSTRAINT fixture_reject_rollup CHECK (hostname <> 'reject.example')`); err != nil {
		t.Fatal(err)
	}
	failedPass, err := restarted.BeginRollupPass(ctx)
	if err != nil || failedPass == nil {
		t.Fatalf("acquire next writer pass: acquired=%t err=%v", failedPass != nil, err)
	}
	defer failedPass.Rollback()
	nextEnd := end.Add(5 * time.Minute)
	for i := range rollups {
		rollups[i].WindowStartedAt = end
		rollups[i].WindowEndedAt = nextEnd
	}
	rollups[128].Hostname = "reject.example" // Fail only after the first batch succeeds.
	var rejected *pgconn.PgError
	if err := failedPass.Commit(rollups[:129], map[string]time.Time{"5m": nextEnd}, map[string]time.Time{"5m": nextEnd}); !errors.As(err, &rejected) || rejected.ConstraintName != "fixture_reject_rollup" {
		t.Fatalf("commit with a rejected second batch: %v", err)
	}
	failedPass.Rollback()
	var written, kept int
	if err := admin.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE window_ended_at = $1),
		count(*) FILTER (WHERE window_ended_at = $2)
		FROM fugue_edge_quality_rollups WHERE edge_group_id = 'worker-test'`, nextEnd, end).Scan(&written, &kept); err != nil || written != 0 || kept != 130 {
		t.Fatalf("failed pass did not roll back both the earlier batch and retention: written=%d kept=%d err=%v", written, kept, err)
	}
	if progress, err := restarted.ReadEdgeQualityRollupWorkerProgress(ctx); err != nil || !progress.Watermarks["5m"].Equal(end) {
		t.Fatalf("failed pass advanced progress: %+v %v", progress, err)
	}
	if _, err := admin.ExecContext(ctx, "GRANT UPDATE (value) ON fugue_meta TO "+quotedRole); err != nil {
		t.Fatal(err)
	}
	if err := worker.CheckEdgeQualityRollupWorker(ctx); err == nil {
		t.Fatal("worker readiness accepted a column-level owner write grant")
	}
}
