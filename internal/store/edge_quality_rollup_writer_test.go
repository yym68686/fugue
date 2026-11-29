package store

import (
	"database/sql"
	"errors"
	"net/url"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/schemamigrate"
	"fugue/internal/testpostgres"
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
	if err := pass.Commit(nil, nil, map[string]time.Time{"5m": end}); err != nil {
		t.Fatal(err)
	}
	restarted, closeRestarted, err := observationstorage.OpenWorker(ctx, workerDSN.String())
	if err != nil {
		t.Fatal(err)
	}
	defer closeRestarted()
	if progress, err := restarted.ReadEdgeQualityRollupWorkerProgress(ctx); err != nil || progress.Owner != EdgeQualityRollupWorkerWriter || !progress.Watermarks["5m"].Equal(end) {
		t.Fatalf("restarted worker did not read persisted progress: %+v %v", progress, err)
	}
	if _, err := admin.ExecContext(ctx, "GRANT UPDATE (value) ON fugue_meta TO "+quotedRole); err != nil {
		t.Fatal(err)
	}
	if err := worker.CheckEdgeQualityRollupWorker(ctx); err == nil {
		t.Fatal("worker readiness accepted a column-level owner write grant")
	}
}
