package api

import (
	"context"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEdgeDNSBundleInvariantRejectsMissingProtectedRecord(t *testing.T) {
	t.Parallel()

	protected := []model.EdgeDNSRecord{
		{
			Name:       "fugue.pro",
			Type:       model.EdgeDNSRecordTypeNS,
			Values:     []string{"ns1.fugue.pro"},
			RecordKind: model.EdgeDNSRecordKindProtected,
			Status:     model.EdgeRouteStatusActive,
		},
	}
	bundle := model.EdgeDNSBundle{
		Version:     "dnsgen_missing_protected",
		Generation:  "dnsgen_missing_protected",
		GeneratedAt: time.Now().UTC(),
		Zone:        "fugue.pro",
		Records: []model.EdgeDNSRecord{
			{
				Name:       "d-test.fugue.pro",
				Type:       model.EdgeDNSRecordTypeA,
				Values:     []string{"203.0.113.10"},
				RecordKind: model.EdgeDNSRecordKindProbe,
				Status:     model.EdgeRouteStatusActive,
			},
		},
	}
	err := validateEdgeDNSBundleForPublish(bundle, edgeDNSBundleInvariantInput{
		Options:          edgeDNSBundleOptions{Zone: "fugue.pro"},
		ProtectedRecords: protected,
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "protected fugue.pro NS value is missing")), "expected protected record invariant failure, got %v", err)
}

func TestEdgeDNSBundleInvariantRejectsRouteReadyMismatch(t *testing.T) {
	t.Parallel()

	bundle := model.EdgeDNSBundle{
		Version:     "dnsgen_route_ready_mismatch",
		Generation:  "dnsgen_route_ready_mismatch",
		GeneratedAt: time.Now().UTC(),
		Zone:        "fugue.pro",
		Records: []model.EdgeDNSRecord{
			{
				Name:       "d-test.fugue.pro",
				Type:       model.EdgeDNSRecordTypeA,
				Values:     []string{"203.0.113.20"},
				RecordKind: model.EdgeDNSRecordKindProbe,
				Status:     model.EdgeRouteStatusActive,
			},
			{
				Name:       "demo.fugue.pro",
				Type:       model.EdgeDNSRecordTypeA,
				Values:     []string{"203.0.113.10"},
				RecordKind: model.EdgeDNSRecordKindPlatform,
				Status:     model.EdgeRouteStatusActive,
			},
		},
	}
	err := validateEdgeDNSBundleForPublish(bundle, edgeDNSBundleInvariantInput{
		Options: edgeDNSBundleOptions{Zone: "fugue.pro"},
		AnswerEdgeGroupsByIP: map[string][]string{
			"203.0.113.10": []string{"edge-group-country-us"},
		},
		RouteReadyByHostnameEdgeGroup: map[string]map[string]bool{},
		RecordRouteHostsByName: map[string][]string{
			"demo.fugue.pro": {"demo.fugue.pro"},
		},
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "without active route for demo.fugue.pro")), "expected route-ready mismatch failure, got %v", err)
}

func TestEdgeDNSBundleInvariantRejectsCustomDomainTargetRouteReadyMismatch(t *testing.T) {
	t.Parallel()

	bundle := model.EdgeDNSBundle{
		Version:     "dnsgen_custom_target_route_ready_mismatch",
		Generation:  "dnsgen_custom_target_route_ready_mismatch",
		GeneratedAt: time.Now().UTC(),
		Zone:        "fugue.pro",
		Records: []model.EdgeDNSRecord{
			{
				Name:       "d-test.fugue.pro",
				Type:       model.EdgeDNSRecordTypeA,
				Values:     []string{"203.0.113.20"},
				RecordKind: model.EdgeDNSRecordKindProbe,
				Status:     model.EdgeRouteStatusActive,
			},
			{
				Name:       "d-shared.dns.fugue.pro",
				Type:       model.EdgeDNSRecordTypeA,
				Values:     []string{"203.0.113.10"},
				RecordKind: model.EdgeDNSRecordKindCustomDomainTarget,
				Status:     model.EdgeRouteStatusActive,
			},
		},
	}
	err := validateEdgeDNSBundleForPublish(bundle, edgeDNSBundleInvariantInput{
		Options: edgeDNSBundleOptions{Zone: "fugue.pro"},
		AnswerEdgeGroupsByIP: map[string][]string{
			"203.0.113.10": {"edge-group-country-de"},
		},
		RouteReadyByHostnameEdgeGroup: map[string]map[string]bool{
			"shared.example.net": {"edge-group-country-us": true},
		},
		RecordRouteHostsByName: map[string][]string{
			"d-shared.dns.fugue.pro": {"shared.example.net"},
		},
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "without active route for shared.example.net")), "expected custom-domain target route-ready mismatch failure, got %v", err)
}

func TestDNSInventoryHealthyAllowsHistoricalSyncErrors(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	testkit.Require(t, dnsInventoryHealthy([]model.DNSNode{{
		ID:               "dns-us-1",
		Status:           model.EdgeHealthHealthy,
		Healthy:          true,
		CacheStatus:      "ready",
		DNSBundleVersion: "dnsgen_recovered",
		CacheLoadErrors:  1,
		BundleSyncErrors: 3,
		LastHeartbeatAt:  &now,
	}}), "historical sync/cache load errors should not block currently healthy DNS inventory after LKG recovery")
	testkit.Require(t, !dnsInventoryHealthy([]model.DNSNode{{
		ID:               "dns-us-1",
		Status:           model.EdgeHealthHealthy,
		Healthy:          true,
		CacheStatus:      "ready",
		CacheWriteErrors: 1,
		LastHeartbeatAt:  &now,
	}}), "cache write errors must still block DNS inventory")
	testkit.Require(t, !dnsInventoryHealthy([]model.DNSNode{{
		ID:               "dns-us-1",
		Status:           model.EdgeHealthHealthy,
		Healthy:          true,
		CacheStatus:      "error",
		DNSBundleVersion: "dnsgen_bad",
		CacheLoadErrors:  1,
		LastHeartbeatAt:  &now,
	}}), "unrecovered cache load errors must block DNS inventory")
}

func TestEdgeRouteHealthyGroupsIgnoreStaleHeartbeat(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	stale := now.Add(-(platformNodeHeartbeatStaleAfter + time.Second))

	const storePath = "stale-edge-heartbeat"
	storeState := newStoreTestDatabase(t, storePath)
	if err := recordActiveEdgeHeartbeatForAPITest(t, storeState, model.EdgeNode{
		ID:                 "edge-de-1",
		EdgeGroupID:        "edge-group-country-de",
		Status:             model.EdgeHealthHealthy,
		Healthy:            true,
		CaddyRouteCount:    3,
		ServingGeneration:  "routegen_previous",
		LKGGeneration:      "routegen_previous",
		LastSeenAt:         &stale,
		LastHeartbeatAt:    &stale,
		RouteBundleVersion: "routegen_previous",
	}); err != nil {
		t.Fatalf("record stale edge node: %v", err)
	}
	forceEdgeInstanceHeartbeatTimeForAPITest(t, storePath, stale)
	healthy, _, expected, minimum, err := (&Server{store: storeState}).edgeRouteGroupInventory(context.Background())
	mustNoErr(t, err)
	testkit.Requiref(t, !(healthy["edge-group-country-de"]), "stale edge heartbeat must not keep group healthy: %v", healthy)
	testkit.Requiref(t, expected["edge-group-country-de"], "stale edge with previous route state should remain expected non-empty: %v", expected)
	testkit.Requiref(t, minimum["edge-group-country-de"] == 3, "stale edge LKG route state must preserve a minimum route count, got %v", minimum)
}

func forceEdgeInstanceHeartbeatTimeForAPITest(t *testing.T, fixture string, heartbeatAt time.Time) {
	t.Helper()
	db := openStoreTestSQL(t, fixture)
	tx, err := db.Begin()
	mustNoErr(t, err)
	defer tx.Rollback()
	result, err := tx.Exec(`UPDATE fugue_edge_node_instances
SET last_heartbeat_at = $1, updated_at = $1, node_json = node_json || jsonb_build_object(
    'last_heartbeat_at', $1::timestamptz, 'last_seen_at', $1::timestamptz, 'updated_at', $1::timestamptz)`, heartbeatAt)
	mustNoErr(t, err)
	if n, err := result.RowsAffected(); err != nil || n == 0 {
		t.Fatalf("edge instance fixture is empty: %v", err)
	}
	if _, err := tx.Exec(`UPDATE fugue_edge_nodes SET last_heartbeat_at = $1, last_seen_at = $1, updated_at = $1`, heartbeatAt); err != nil {
		t.Fatal(err)
	}
	mustNoErr(t, tx.Commit())
}

func TestEdgeRouteHealthyGroupsIncludeDegradedServingCache(t *testing.T) {
	t.Parallel()

	storeState := newStoreTestDatabase(t, "")
	if _, _, err := storeState.CreateEdgeNodeToken(model.EdgeNode{
		ID:                 "edge-de-1",
		EdgeGroupID:        "edge-group-country-de",
		Status:             model.EdgeHealthDegraded,
		Healthy:            true,
		CaddyRouteCount:    39,
		ServingGeneration:  "routegen_lkg",
		LKGGeneration:      "routegen_lkg",
		RouteBundleVersion: "routegen_lkg",
	}); err != nil {
		t.Fatalf("create edge node: %v", err)
	}
	if err := recordActiveEdgeHeartbeatForAPITest(t, storeState, model.EdgeNode{
		ID:                 "edge-de-1",
		EdgeGroupID:        "edge-group-country-de",
		Status:             model.EdgeHealthDegraded,
		Healthy:            true,
		CaddyRouteCount:    39,
		ServingGeneration:  "routegen_lkg",
		LKGGeneration:      "routegen_lkg",
		RouteBundleVersion: "routegen_lkg",
	}); err != nil {
		t.Fatalf("record degraded serving heartbeat: %v", err)
	}
	healthy, _, expected, minimum, err := (&Server{store: storeState}).edgeRouteGroupInventory(context.Background())
	mustNoErr(t, err)
	testkit.Requiref(t, healthy["edge-group-country-de"], "degraded edge serving LKG should remain route-capable: %v", healthy)
	testkit.Requiref(t, !(!expected["edge-group-country-de"] || minimum["edge-group-country-de"] != 39), "expected LKG serving metadata to remain visible, expected=%v minimum=%v", expected, minimum)
}
