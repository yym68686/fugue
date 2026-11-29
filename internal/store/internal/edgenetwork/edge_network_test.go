package edgenetwork

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testpostgres"

	"github.com/DATA-DOG/go-sqlmock"
)

func testRepository(t *testing.T) Repository {
	t.Helper()
	db, err := sql.Open("pgx", testpostgres.Database(t, "edge-network"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	return NewRepository(db, func(context.Context, *sql.Tx, time.Time) (bool, error) { return true, nil }, errors.New("invalid input"))
}

func TestNetworkSamplesPostgresBatchAtomicity(t *testing.T) {
	s := testRepository(t)
	s.db.SetMaxOpenConns(1)
	_, err := s.db.Exec(`CREATE TEMP TABLE fugue_edge_network_samples (
 edge_id text NOT NULL, id text NOT NULL CHECK (id <> 'reject-batch'), hostname text NOT NULL,
 observed_at timestamptz NOT NULL, sample_json jsonb NOT NULL, PRIMARY KEY (edge_id,id))`)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Microsecond)
	value := 7.25
	sample := model.EdgeNetworkSample{ID: "sample-a", EdgeID: "edge-a", EdgeGroupID: "shared", Hostname: "app.example.test",
		PathPrefix: "/", TrafficClass: "streaming", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "bundle-one",
		ServiceTarget: "app.tenant.svc.cluster.local:3000", Source: "service_endpoint_tcp_info_v1", ServiceRTTMS: &value, ObservedAt: now}
	batch := make([]model.EdgeNetworkSample, 128)
	for i := range batch {
		batch[i] = sample
		batch[i].ID = fmt.Sprintf("sample-%03d", i)
	}
	// Duplicate keys in the same statement retain the first observation.
	batch[127] = batch[0]
	batch[127].ServiceRTTMS = nil
	ctx := context.Background()
	for range 2 {
		if err := s.RecordEdgeNetworkSamples(ctx, batch, now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.ListEdgeNetworkSamples(ctx, sample.Hostname, now.Add(-time.Minute), 200)
	if err != nil || len(got) != 127 || got[0].ID != batch[0].ID || got[0].ServiceRTTMS == nil || *got[0].ServiceRTTMS != value {
		t.Fatalf("batch lost its first observation or exceeded its bound: count=%d error=%v", len(got), err)
	}
	want := got
	first, blocked := sample, sample
	first.ID = "new-before-failure"
	blocked.ID = "reject-batch"
	if err := s.RecordEdgeNetworkSamples(ctx, []model.EdgeNetworkSample{first, blocked}, now.Add(time.Second)); err == nil {
		t.Fatal("constraint failure accepted")
	}
	// A failed insert must also undo retention, not leave a partially pruned batch.
	got, err = s.ListEdgeNetworkSamples(ctx, sample.Hostname, now.Add(-time.Minute), 200)
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatal("failed batch changed retained evidence", err)
	}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if err := s.RecordEdgeNetworkSamples(cancelled, []model.EdgeNetworkSample{first}, now.Add(time.Second)); err == nil {
		t.Fatal("cancelled batch accepted")
	}
	if err := s.RecordEdgeNetworkSamples(ctx, append(batch, sample), time.Time{}); err == nil {
		t.Fatal("oversize batch accepted")
	}
	if err := s.RecordEdgeNetworkSamples(ctx, nil, now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	got, err = s.ListEdgeNetworkSamples(ctx, sample.Hostname, now.Add(-time.Minute), 200)
	if err != nil || len(got) != 0 {
		t.Fatal("empty-batch retention failed", err)
	}
	witness := sample
	witness.ID, witness.Source, witness.ServiceRTTMS = "witness-a", "route_tls_witness_v1", nil
	witness.ServiceTarget = ""
	witness.RouteWitness = &model.EdgeNetworkRouteWitness{Address: "203.0.113.5", ValidUntil: now.Add(time.Minute)}
	witnesses := make([]model.EdgeNetworkSample, 65)
	for i := range witnesses {
		witnesses[i] = witness
		witnesses[i].ID = fmt.Sprintf("witness-%03d", i)
	}
	if err := s.RecordEdgeNetworkRouteWitnesses(ctx, witnesses, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	got, err = s.ListEdgeNetworkRouteWitnesses(ctx, sample.Hostname, now.Add(-time.Minute), 200)
	if err != nil || len(got) != 65 {
		t.Fatal("witness batch lost", err)
	}
	got, err = s.ListEdgeNetworkSamples(ctx, sample.Hostname, now.Add(-time.Minute), 200)
	if err != nil || len(got) != 0 {
		t.Fatal("witness polluted legacy samples", err)
	}
}

func TestNetworkSamplesUseOneBoundedInsert(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	now := time.Now().UTC()
	s := NewRepository(db, func(_ context.Context, _ *sql.Tx, cutoff time.Time) (bool, error) {
		return cutoff.Equal(now.Add(-time.Hour)), nil
	}, nil)
	value := 7.25
	sample := model.EdgeNetworkSample{ID: "sample-a", EdgeID: "edge-a", EdgeGroupID: "shared", Hostname: "app.example.test", PathPrefix: "/", TrafficClass: "streaming", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "bundle-one", ServiceTarget: "app.tenant.svc.cluster.local:3000", Source: "service_endpoint_tcp_info_v1", ServiceRTTMS: &value, ObservedAt: now}
	second := sample
	second.ID = "sample-b"
	mock.ExpectBegin()
	mock.ExpectExec(`DELETE FROM fugue_edge_network_samples WHERE observed_at < $1`).WithArgs(now.Add(-time.Hour)).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectExec(`INSERT INTO fugue_edge_network_samples (edge_id, id, hostname, observed_at, sample_json) VALUES ($1, $2, $3, $4, $5), ($6, $7, $8, $9, $10) ON CONFLICT (edge_id, id) DO NOTHING`).WillReturnResult(sqlmock.NewResult(0, 2))
	mock.ExpectCommit()
	if err := s.RecordEdgeNetworkSamples(context.Background(), []model.EdgeNetworkSample{sample, second}, now.Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
