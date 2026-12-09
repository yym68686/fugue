package edgecredentials

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"fugue/internal/store/contract"
	"fugue/internal/testkit"
	"fugue/internal/testpostgres"
)

func TestUpdaterTokenRotationPreservesServingStateAndFencesConcurrentWriters(t *testing.T) {
	db, err := sql.Open("pgx", testpostgres.Database(t, ""))
	testkit.NoErr(t, err)
	t.Cleanup(func() { _ = db.Close() })
	ctx := t.Context()
	request := contract.NodeUpdaterEdgeToken{EdgeID: "updater-fixture", GroupID: "edge-group-fixture", Region: "original-region", Country: "xx"}
	firstPrefix, firstToken, err := IssueForUpdater(ctx, db, request)
	testkit.Requiref(t, !(err != nil || firstPrefix == "" || firstToken == ""), "initial registration failed: %v", err)
	wrongGroup := request
	wrongGroup.GroupID = "edge-group-unrelated"
	if prefix, token, err := IssueForUpdater(ctx, db, wrongGroup); !errors.Is(err, contract.ErrConflict) || prefix != "" || token != "" {
		t.Fatalf("racing registration did not conflict: %v", err)
	}
	var createdGroup bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM fugue_edge_groups WHERE id=$1)`, wrongGroup.GroupID).Scan(&createdGroup); err != nil || createdGroup {
		t.Fatalf("rejected registration committed a group: %v", err)
	}
	heartbeatAt := time.Now().UTC().Truncate(time.Second)
	if _, err := db.ExecContext(ctx, `UPDATE fugue_edge_nodes
SET healthy=true, status='healthy', last_heartbeat_at=$2, route_bundle_version='active-route', canary_weight=47
WHERE id=$1`, request.EdgeID, heartbeatAt); err != nil {
		t.Fatal(err)
	}
	request.Existing = true
	request.ObservedTokenPrefix = firstPrefix
	request.Region = "other-region"
	secondPrefix, secondToken, err := IssueForUpdater(ctx, db, request)
	testkit.Requiref(t, !(err != nil || secondPrefix == "" || secondToken == firstToken), "bounded credential rotation failed: %v", err)
	if _, _, err := IssueForUpdater(ctx, db, request); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("rotation with a stale prefix returned %v", err)
	}
	if _, _, found, err := Lookup(ctx, db, firstToken); found || err != nil {
		t.Fatalf("superseded credential resolved: %v", err)
	}
	if id, group, found, err := Lookup(ctx, db, secondToken); !found || id != request.EdgeID || group != request.GroupID || err != nil {
		t.Fatalf("current credential lost its authority: %v", err)
	}
	var healthy bool
	var route, region string
	var weight int
	var lastHeartbeat time.Time
	err = db.QueryRowContext(ctx, `SELECT healthy, route_bundle_version, region, canary_weight, last_heartbeat_at
FROM fugue_edge_nodes WHERE id=$1`, request.EdgeID).Scan(&healthy, &route, &region, &weight, &lastHeartbeat)
	testkit.Requiref(t, !(err != nil || !healthy || route != "active-route" || region != "original-region" || weight != 47 || !lastHeartbeat.Equal(heartbeatAt)), "rotation changed serving state: healthy=%v route=%s region=%s weight=%d heartbeat=%s error=%v", healthy, route, region, weight, lastHeartbeat, err)
	if _, err := db.ExecContext(ctx, `UPDATE fugue_edge_nodes SET workload_mode='static' WHERE id=$1`, request.EdgeID); err != nil {
		t.Fatal(err)
	}
	request.ObservedTokenPrefix = secondPrefix
	if _, _, err := IssueForUpdater(ctx, db, request); !errors.Is(err, contract.ErrConflict) {
		t.Fatalf("established static node was reassigned by the credential writer: %v", err)
	}
}
