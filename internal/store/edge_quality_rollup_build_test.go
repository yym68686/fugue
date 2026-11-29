package store

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/qualityrollup/contract"
	"fugue/internal/testpostgres"
)

func TestEdgeQualityPercentilesPostgresMatchGroupedReference(t *testing.T) {
	dsn := testpostgres.Database(t, "edge-quality-percentile")
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	schemaDB, err := sql.Open("pgx", dsn)
	if err != nil {
		t.Fatalf("open disposable Postgres schema: %v", err)
	}
	t.Cleanup(func() { _ = schemaDB.Close() })
	stateStore := &Store{databaseURL: dsn, db: schemaDB, dbReady: true}
	now := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	for index, ttfb := range []int64{100, 300, 200} {
		if _, err := schemaDB.ExecContext(ctx, `
INSERT INTO fugue_edge_performance_samples (id, edge_id, edge_group_id, hostname, ttfb_ms, sample_count, sampled_at)
VALUES ($1, 'edge-a', 'edge-group-a', 'service.example.test', $2, $3, $4)`,
			model.NewID("sample"), ttfb, index+1, now.Add(time.Duration(index-3)*time.Minute)); err != nil {
			t.Fatalf("insert sample: %v", err)
		}
	}
	if _, err := schemaDB.ExecContext(ctx, `
INSERT INTO fugue_edge_performance_samples (
	id, edge_id, edge_group_id, hostname, path_prefix, method, traffic_class,
	client_country, client_region, client_asn, ttfb_ms, sample_count, sampled_at
) VALUES (
	'exact-dimensions', '', 'edge-group-b', 'Mixed.Example.Test.', '/assets/app.js', 'get', 'STATIC_CACHEABLE',
	'US', 'CA', 'AS64500', 444, 2, $1
)`, now.Add(-time.Minute)); err != nil {
		t.Fatalf("insert exact-dimension sample: %v", err)
	}
	session, err := stateStore.BeginEdgeQualityRollupBuild(ctx)
	if err != nil {
		t.Fatalf("begin Postgres build: %v", err)
	}
	defer session.Rollback()
	if err := session.Commit(nil, nil, map[string]time.Time{"5m": now}); err == nil {
		t.Fatal("unfenced session committed a watermark")
	}
	if owned, err := session.AcquireWriter(EdgeQualityRollupAPIWriter); !owned || err != nil {
		t.Fatalf("acquire API writer: owned=%t err=%v", owned, err)
	}
	var chunkLengths []int
	if err := session.ForEachSampleChunk(now.Add(-10*time.Minute), now, 2, func(samples []model.EdgePerformanceSample) error {
		chunkLengths = append(chunkLengths, len(samples))
		return nil
	}); err != nil {
		t.Fatalf("iterate Postgres sample cursor: %v", err)
	}
	if !reflect.DeepEqual(chunkLengths, []int{2, 2}) {
		t.Fatalf("Postgres sample cursor chunks = %v, want [2 2]", chunkLengths)
	}
	session.SetPercentileWindows([]contract.EdgeQualityPercentileWindow{{ID: 0, Window: "5m", StartedAt: now.Add(-5 * time.Minute), EndedAt: now}})
	got, err := session.Percentiles()
	if err != nil {
		t.Fatalf("calculate Postgres percentiles: %v", err)
	}
	bucketKey := "0\x00" + strings.Join([]string{"service.example.test", "", "", "", "global", "global", "edge-group-a", ""}, "\x00")
	want := contract.EdgeQualityPercentiles{P10: 100, P50: 200, P95: 300, P99: 300}
	if got := got[bucketKey][contract.EdgeQualityPercentileTTFB]; got != want {
		t.Fatalf("Postgres weighted percentiles differ from reference: want=%+v got=%+v", want, got)
	}
	dimensionBucket := "0\x00" + strings.Join([]string{"mixed.example.test", "static_cacheable", "GET", "/assets/*", "region", "us:ca", "edge-group-b", ""}, "\x00")
	if got := got[dimensionBucket][contract.EdgeQualityPercentileTTFB]; got != (contract.EdgeQualityPercentiles{P10: 444, P50: 444, P95: 444, P99: 444}) {
		t.Fatalf("Postgres dimension expansion changed rollup key or percentile: %+v", got)
	}

	oldRollup := model.EdgeQualityRollup{
		Window:           "5m",
		WindowStartedAt:  now.Add(-5 * time.Minute),
		WindowEndedAt:    now,
		Hostname:         "service.example.test",
		ClientScopeKind:  "global",
		ClientScopeValue: "global",
		EdgeGroupID:      "edge-group-a",
		Score:            1,
		UpdatedAt:        now,
	}
	if err := session.Commit([]model.EdgeQualityRollup{oldRollup}, nil, map[string]time.Time{"5m": now}); err != nil {
		t.Fatalf("seed Postgres rollup LKG: %v", err)
	}
	if _, err := schemaDB.ExecContext(ctx, `ALTER TABLE fugue_edge_quality_rollup_watermarks ADD CHECK (window_ended_at <= '2026-09-05T12:00:00Z')`); err != nil {
		t.Fatalf("install test constraint for future watermarks: %v", err)
	}

	failed, err := stateStore.BeginEdgeQualityRollupBuild(ctx)
	if err != nil {
		t.Fatalf("begin failing Postgres build: %v", err)
	}
	defer failed.Rollback()
	if owned, err := failed.AcquireWriter(EdgeQualityRollupAPIWriter); !owned || err != nil {
		t.Fatalf("acquire failing API writer: owned=%t err=%v", owned, err)
	}
	fallbackWatermarks, err := failed.Watermarks()
	if err != nil {
		t.Fatalf("read Postgres fallback watermarks: %v", err)
	}
	if !fallbackWatermarks["5m"].Equal(now) {
		t.Fatalf("Postgres watermark did not fall back to rollup LKG: %+v", fallbackWatermarks)
	}
	newRollup := oldRollup
	newRollup.Score = 999
	if err := failed.Commit([]model.EdgeQualityRollup{newRollup}, nil, map[string]time.Time{"5m": now.Add(5 * time.Minute)}); err == nil {
		t.Fatal("expected Postgres watermark failure")
	}
	failed.Rollback()
	rollups, err := stateStore.ListEdgeQualityRollups("service.example.test", "5m", time.Time{})
	if err != nil {
		t.Fatalf("list Postgres rollup LKG: %v", err)
	}
	if len(rollups) != 1 || rollups[0].Score != 1 {
		t.Fatalf("failed Postgres build changed rollup LKG: %+v", rollups)
	}
}

func TestPostgresSchemaSeedsWatermarksFromExistingRollupLKG(t *testing.T) {
	t.Parallel()

	watermarkTable := -1
	watermarkSeed := -1
	for index, statement := range postgresSchemaStatements {
		switch {
		case strings.Contains(statement, "CREATE TABLE IF NOT EXISTS fugue_edge_quality_rollup_watermarks"):
			watermarkTable = index
		case strings.Contains(statement, "INSERT INTO fugue_edge_quality_rollup_watermarks"):
			watermarkSeed = index
			if !strings.Contains(statement, "MAX(window_ended_at)") ||
				!strings.Contains(statement, "WHERE NOT EXISTS (SELECT 1 FROM fugue_edge_quality_rollup_watermarks)") ||
				!strings.Contains(statement, "ON CONFLICT (window_name) DO NOTHING") {
				t.Fatalf("watermark seed must preserve existing values and initialize from rollup LKG: %s", statement)
			}
		}
	}
	if watermarkTable < 0 || watermarkSeed <= watermarkTable {
		t.Fatalf("watermark schema ordering invalid: table=%d seed=%d", watermarkTable, watermarkSeed)
	}
}
