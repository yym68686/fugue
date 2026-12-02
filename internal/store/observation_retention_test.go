package store

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/observationstorage"
)

func testRetentionPolicy() observationstorage.ObservationRetentionPolicy {
	return observationstorage.ObservationRetentionPolicy{Version: 1, Enabled: true, IntervalSeconds: 30, BatchRows: 2, HeartbeatDays: 7, HeartbeatRowsPerChain: 1000, ProbeDays: 7, ProbeRowsPerTable: 10000}
}

func TestObservationRetentionPolicyHasClosedScopeAndProtectedWindows(t *testing.T) {
	p := testRetentionPolicy()
	raw, _ := json.Marshal(p)
	if _, err := observationstorage.ParseObservationRetentionPolicy(raw); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*observationstorage.ObservationRetentionPolicy){func(p *observationstorage.ObservationRetentionPolicy) { p.BatchRows = 1001 }, func(p *observationstorage.ObservationRetentionPolicy) { p.HeartbeatDays = 0 }, func(p *observationstorage.ObservationRetentionPolicy) { p.ProbeDays = 6 }, func(p *observationstorage.ObservationRetentionPolicy) { p.IntervalSeconds = 0 }} {
		p := testRetentionPolicy()
		change(&p)
		raw, _ := json.Marshal(p)
		if _, err := observationstorage.ParseObservationRetentionPolicy(raw); err == nil {
			t.Fatal("unsafe retention accepted", p)
		}
	}
	if _, err := observationstorage.ParseObservationRetentionPolicy(append(raw[:len(raw)-1], []byte(`,"tables":["fugue_apps"]}`)...)); err == nil {
		t.Fatal("config selected business tables")
	}
}

type observationTable struct{ table, timestamp string }

var retainedObservationTables = []observationTable{
	{"fugue_edge_network_samples", "observed_at"},
	{"fugue_edge_performance_samples", "sampled_at"},
	{"fugue_resource_usage_samples", "observed_at"},
}

func TestObservationRetentionSampleCutoverPreservesIngestion(t *testing.T) {
	db, address, _ := hotInventoryTestDatabase(t)
	s := &Store{db: db, databaseURL: address, dbReady: true}
	ctx := t.Context()
	now := time.Now().UTC()
	cutoff := now.Add(-time.Hour)
	seed := func(id string) {
		t.Helper()
		for _, q := range []string{
			`INSERT INTO fugue_edge_network_samples (edge_id,id,hostname,observed_at,sample_json) VALUES ('neutral',$1,'example.test',$2,'{}')`,
			`INSERT INTO fugue_edge_performance_samples (id,sampled_at) VALUES ($1,$2)`,
			`INSERT INTO fugue_resource_usage_samples (id,target_kind,target_id,observed_at) VALUES ($1,'app','synthetic',$2)`,
		} {
			if _, err := db.ExecContext(ctx, q, id, cutoff.Add(-time.Hour)); err != nil {
				t.Fatal(err)
			}
		}
	}
	assertRetained := func(id string, want bool) {
		t.Helper()
		for _, table := range retainedObservationTables {
			var present bool
			if err := db.QueryRowContext(ctx, fmt.Sprintf("SELECT EXISTS(SELECT 1 FROM %s WHERE id=$1)", table.table), id).Scan(&present); err != nil || present != want {
				t.Fatalf("%s: %s present=%t, want %t: %v", table.table, id, present, want, err)
			}
		}
	}
	assertDemand := func(want time.Time) {
		t.Helper()
		for _, target := range []string{networkSampleRetention, performanceSampleRetention, resourceUsageSampleRetention} {
			var got sql.NullTime
			key := observationCheckpointKey(observationSampleRetentionDemand + target)
			if err := db.QueryRowContext(ctx, `SELECT (SELECT to_timestamp(value::bigint) FROM fugue_meta WHERE key=$1)`, key).Scan(&got); err != nil ||
				got.Valid == want.IsZero() || got.Valid && !got.Time.Equal(want.UTC().Truncate(time.Minute)) {
				t.Fatalf("%s: unexpected durable cleanup cutoff %v, want %v: %v", target, got, want, err)
			}
		}
	}
	ingest := func(id string) {
		t.Helper()
		fresh := model.ResourceUsageSample{ID: id, TargetKind: "app", TargetID: "synthetic", ObservedAt: now}
		rtt := 7.25
		network := model.EdgeNetworkSample{ID: id, EdgeID: "edge-a", EdgeGroupID: "shared", Hostname: "example.test", PathPrefix: "/", TrafficClass: "streaming", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "synthetic", ServiceTarget: "app.synthetic.svc.cluster.local:3000", Source: "service_endpoint_tcp_info_v1", ServiceRTTMS: &rtt, ObservedAt: now}
		witness := network
		witness.ID, witness.Source, witness.ServiceTarget, witness.ServiceRTTMS = id+"-witness", "route_tls_witness_v1", "", nil
		witness.RouteWitness = &model.EdgeNetworkRouteWitness{Address: "203.0.113.5", ValidUntil: now.Add(time.Minute)}
		performance := model.EdgePerformanceSample{ID: id, EdgeID: "edge-a", EdgeGroupID: "shared", Hostname: "example.test", StatusCode: 200, SampleCount: 1, SampledAt: now}
		for _, err := range []error{
			s.RecordEdgeNetworkSamples(ctx, []model.EdgeNetworkSample{network}, cutoff),
			s.RecordEdgeNetworkRouteWitnesses(ctx, []model.EdgeNetworkSample{witness}, cutoff),
			s.RecordEdgePerformanceSamples([]model.EdgePerformanceSample{performance}, cutoff),
			s.RecordResourceUsageSamples([]model.ResourceUsageSample{fresh}, cutoff),
		} {
			if err != nil {
				t.Fatal(err)
			}
		}
		assertRetained(id, true)
		var present bool
		if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_edge_network_samples WHERE id=$1 AND hostname=$2)`, witness.ID, "route-witness:"+witness.Hostname).Scan(&present); err != nil || !present {
			t.Fatalf("cutover blocked foreground witness insertion: %v", err)
		}
	}
	seed("legacy")
	ingest("legacy-fresh")
	assertRetained("legacy", false)
	assertDemand(time.Time{})
	seed("retained")
	transferDB, err := openPostgresDatabase(address)
	if err != nil {
		t.Fatal(err)
	}
	defer transferDB.Close()
	transfer, err := transferDB.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer transfer.Rollback()
	key := observationCheckpointKey(observationSampleRetentionOwnerKey)
	if _, err := transfer.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, key); err != nil {
		t.Fatal(err)
	}
	ingest("contended-fresh")
	assertRetained("retained", true)
	assertDemand(time.Time{})
	if _, err := transfer.ExecContext(ctx, `INSERT INTO fugue_meta (key,value) VALUES ($1,'worker')`, key); err != nil {
		t.Fatal(err)
	}
	if err := transfer.Commit(); err != nil {
		t.Fatal(err)
	}
	ingest("worker-owned-fresh")
	assertRetained("retained", true)
	assertDemand(cutoff)
	if _, err := db.ExecContext(ctx, `UPDATE fugue_meta SET value='invalid-demand' WHERE key=$1`,
		observationCheckpointKey(observationSampleRetentionDemand+networkSampleRetention)); err != nil {
		t.Fatal(err)
	}
	ingest("corrupt-demand-fresh")
	assertDemand(cutoff)
	failedIngest, err := beginObservationSampleIngestion(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	defer failedIngest.Rollback()
	if allowed, err := apiMayPruneDuringSampleIngestion(ctx, failedIngest, networkSampleRetention, cutoff.Add(time.Minute)); allowed || err != nil {
		t.Fatalf("unexpected worker-owned ingestion decision: allowed=%t, %v", allowed, err)
	}
	if err := failedIngest.Rollback(); err != nil {
		t.Fatal(err)
	}
	assertDemand(cutoff)
	if _, err := db.ExecContext(ctx, `UPDATE fugue_meta SET value='invalid' WHERE key=$1`, key); err != nil {
		t.Fatal(err)
	}
	ingest("invalid-owner-fresh")
	assertRetained("retained", true)
	assertDemand(cutoff)
}
