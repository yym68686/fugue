package store

import (
	"context"
	"database/sql"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/schemamigrate"
	"fugue/internal/store/internal/edgeactivationpg"
)

type edgeReadinessCountingReader struct {
	sqlQueryer
	bodyQueries int
}

func (r *edgeReadinessCountingReader) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	if strings.Contains(query, ", node_json::text FROM") {
		r.bodyQueries++
	}
	return r.sqlQueryer.QueryContext(ctx, query, args...)
}

func TestEdgeReadinessBodiesPostgresPreserveSnapshotAndValidation(t *testing.T) {
	s := billingBatchPGStore(t)
	if err := s.ensureDatabaseReady(); err != nil {
		t.Fatal(err)
	}
	if err := schemamigrate.MigrateEdgeInstanceFencing(t.Context(), s.databaseURL); err != nil {
		t.Fatal(err)
	}
	if err := s.Init(); err != nil {
		t.Fatal(err)
	}
	suffix := strings.ToLower(model.NewID("readiness"))
	id, group := "edge-"+suffix, "edge-group-"+suffix
	if _, _, err := s.UpdateEdgeHeartbeat(model.EdgeNode{ID: id, EdgeGroupID: group, Healthy: true, Status: model.EdgeHealthHealthy}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { resetPostgresEdgeActivationTestState(t, s, group) })
	instance := healthyEdgeTestInstance(id, group, model.EdgeSlotA, "pod-a", "release-a")
	instance.Node.TLSLastMessage = strings.Repeat("x", 32<<10)
	if _, err := s.UpdateEdgeInstanceHeartbeat(instance); err != nil {
		t.Fatal(err)
	}
	cache := edgeactivationpg.NewReader(1<<20, 100)
	read := func() ([]model.EdgeNodeInstance, int) {
		t.Helper()
		tx, err := s.db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		want, err := edgeactivationpg.ReadInstances(t.Context(), tx, "")
		if err != nil {
			t.Fatal(err)
		}
		reader := &edgeReadinessCountingReader{sqlQueryer: tx}
		got, err := cache.ReadInstances(t.Context(), reader)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatal("cached readiness changed full inventory")
		}
		if err := tx.Commit(); err != nil {
			t.Fatal(err)
		}
		return got, reader.bodyQueries
	}
	_, cold := read()
	got, warm := read()
	if cold != 1 || warm != 0 {
		t.Fatalf("cold=%d warm=%d", cold, warm)
	}
	for i := range got {
		got[i].Node.TLSLastMessage = "caller mutation"
	}
	if _, queries := read(); queries != 0 {
		t.Fatal("caller mutation broke cache")
	}
	// Keep version/timestamp columns unchanged: only the actual body digest may
	// authorize reuse. Mutable metadata must also be read on a warm cache hit.
	if _, err := s.db.Exec(`UPDATE fugue_edge_node_instances SET node_json=jsonb_set(node_json,'{tls_last_message}','"changed without timestamp"'::jsonb) WHERE edge_id=$1 AND slot='a'`, id); err != nil {
		t.Fatal(err)
	}
	if _, queries := read(); queries != 1 {
		t.Fatal("body mutation reused old cache")
	}
	if _, err := s.db.Exec(`UPDATE fugue_edge_node_instances SET effective_healthy=false,consecutive_healthy=0,failure_class=$2 WHERE edge_id=$1 AND slot='a'`, id, model.EdgeInstanceFailureSignatureInvalid); err != nil {
		t.Fatal(err)
	}
	got, queries := read()
	if queries != 0 {
		t.Fatal("unchanged body retransferred for fresh metadata")
	}
	for _, i := range got {
		if i.EdgeID == id && i.Slot == "a" && (i.EffectiveHealthy || i.FailureClass != model.EdgeInstanceFailureSignatureInvalid) {
			t.Fatal("stale health or fence metadata")
		}
	}
	// Freeze a database snapshot, then change the same body from a second
	// connection. A cold lookup must still return the earlier snapshot bytes.
	tx, err := s.db.BeginTx(t.Context(), &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	before, err := edgeactivationpg.ReadInstances(t.Context(), tx, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE fugue_edge_node_instances SET node_json=jsonb_set(node_json,'{tls_last_message}','"newer snapshot"'::jsonb) WHERE edge_id=$1 AND slot='a'`, id); err != nil {
		t.Fatal(err)
	}
	frozen, err := edgeactivationpg.NewReader(1<<20, 1).ReadInstances(t.Context(), tx)
	if err != nil || !reflect.DeepEqual(before, frozen) {
		t.Fatal("body read mixed database snapshots", err)
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
	read()
	if _, err := s.db.Exec(`DELETE FROM fugue_edge_node_instances WHERE edge_id=$1 AND slot='a'`, id); err != nil {
		t.Fatal(err)
	}
	got, _ = read()
	for _, i := range got {
		if i.EdgeID == id && i.Slot == "a" {
			t.Fatal("deleted instance retained by cache")
		}
	}
	// Invalid nested types still fail even when identity/timestamps are valid.
	if _, err := s.UpdateEdgeInstanceHeartbeat(instance); err != nil {
		t.Fatal(err)
	}
	if _, err := s.db.Exec(`UPDATE fugue_edge_node_instances SET node_json='{"healthy":"invalid"}'::jsonb WHERE edge_id=$1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := edgeactivationpg.ReadInstances(t.Context(), s.db, ""); err == nil {
		t.Fatal("baseline accepted invalid JSON field")
	}
	if _, err := cache.ReadInstances(t.Context(), s.db); err == nil {
		t.Fatal("cached reader accepted invalid JSON field")
	}
}
