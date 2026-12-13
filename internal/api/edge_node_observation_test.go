package api

import (
	"fmt"
	"fugue/internal/model"
	"fugue/internal/platformproducer"
	"fugue/internal/testkit"
	"net/http"
	"reflect"
	"testing"
	"time"
)

func TestIndexedHoldsPreserveIdentityAndOrder(t *testing.T) {
	node := model.EdgeNode{ID: "n", EdgeGroupID: "group", PublicIPv4: "192.0.2.1"}
	holds := []platformproducer.OfflineEdge{{EdgeID: "n", EdgeGroupID: "other", Reason: "quota_exhausted"}, {EdgeID: "peer"}, {EdgeID: "n", EdgeGroupID: node.EdgeGroupID, PublicIPv4: node.PublicIPv4, Reason: "network_unavailable"}}
	byID := indexOfflineHolds(holds)
	if !reflect.DeepEqual(byID[node.ID], []platformproducer.OfflineEdge{holds[0], holds[2]}) || byID["absent"] != nil {
		t.Fatal("lost duplicate or first-match order")
	}
	for _, state := range []string{"allowed", "unavailable"} {
		intent := model.EdgeDNSAdmissionIntent{State: state}
		got := dnsAdmissionForNode(node, intent, byID[node.ID])
		if !reflect.DeepEqual(got, dnsAdmissionForNode(node, intent, holds)) || (state == "allowed" && got.State != "identity_conflict") {
			t.Fatalf("changed admission: %+v", got)
		}
	}
}

func BenchmarkBatchDNSAdmission(b *testing.B) {
	nodes := make([]model.EdgeNode, 1000)
	holds := make([]platformproducer.OfflineEdge, len(nodes))
	for i := range nodes {
		nodes[i].ID = fmt.Sprintf("node-%04d", i)
		holds[i].EdgeID = nodes[i].ID
	}
	for _, name := range []string{"scan", "index"} {
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				var byID map[string][]platformproducer.OfflineEdge
				if name == "index" {
					byID = indexOfflineHolds(holds)
				}
				for _, node := range nodes {
					batch := holds
					if byID != nil {
						batch = byID[node.ID]
					}
					if dnsAdmissionForNode(node, model.EdgeDNSAdmissionIntent{State: "allowed"}, batch).State != "suspended" {
						b.Fatal(node.ID)
					}
				}
			}
		})
	}
}

func TestEdgeInventoryObservationSeparatesAdmissionFromFreshness(t *testing.T) {
	now := time.Now().UTC()
	observed := now.Add(-time.Minute)
	node := model.EdgeNode{ID: "edge-a", EdgeGroupID: "group-a", WorkloadMode: model.EdgeWorkloadModeStatic, Healthy: true, Status: model.EdgeHealthHealthy, LastHeartbeatAt: &observed, RouteBundleVersion: "routes", CaddyRouteCount: 1, TLSStatus: model.EdgeTLSStatusReady}
	for _, scenario := range []string{"healthy", "stale", "future", "missing", "draining", "unhealthy", "routes", "tls"} {
		t.Run(scenario, func(t *testing.T) {
			candidate := node
			reason := "inventory_checks_passed"
			switch scenario {
			case "stale":
				old := now.Add(-2 * time.Minute)
				candidate.LastHeartbeatAt = &old
				reason = "heartbeat_stale"
			case "future":
				future := now.Add(time.Minute)
				candidate.LastHeartbeatAt = &future
				reason = "observation_from_future"
			case "missing":
				candidate.LastHeartbeatAt = nil
				reason = "observations_missing"
			case "draining":
				candidate.Draining = true
				reason = "draining"
			case "unhealthy":
				candidate.Healthy = false
				reason = "node_unhealthy"
			case "routes":
				candidate.RouteBundleVersion = ""
				candidate.CaddyRouteCount = 0
				reason = "route_state_missing"
			case "tls":
				candidate.TLSStatus = model.EdgeTLSStatusError
				reason = "tls_state_missing"
			}
			result := observeEdgeNodeInventory(candidate, now)
			testkit.Require(t, !(result.Reason != reason || result.Eligible != (scenario == "healthy") || !result.AdmissionAllowsDNS || result.RouteProofStatus != "not_evaluated"), "inventory observation conflated intent and runtime facts", result)
			testkit.Require(t, !(candidate.LastHeartbeatAt != nil && !result.FreshUntil.Equal(candidate.LastHeartbeatAt.Add(90*time.Second))), "observation read renewed freshness")
		})
	}
}

func TestStaleEdgeDiagnosticsAreExplicitAndDoNotUpdateStoredHealth(t *testing.T) {
	storeState, server, _, key, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	stored, _, err := storeState.UpdateEdgeHeartbeat(model.EdgeNode{ID: "edge-a", EdgeGroupID: "group-a", Status: model.EdgeHealthHealthy, Healthy: true})
	mustNoErr(t, err)
	for _, path := range []string{"/v1/edge/nodes?include_stale=true", "/v1/edge/nodes/edge-a", "/v1/admin/edge/nodes/edge-a/desired-state"} {
		response := mustJSONRequest(t, server, http.MethodGet, path, key, nil, http.StatusOK)
		var decoded map[string]any
		mustDecodeJSON(t, response, &decoded)
		var subject map[string]any
		if rows, exists := decoded["nodes"]; exists {
			subject = rows.([]any)[0].(map[string]any)
		} else if desired, exists := decoded["desired_state"]; exists {
			subject = desired.(map[string]any)
		} else {
			subject = decoded["node"].(map[string]any)
		}
		testkit.Require(t, subject["observation"].(map[string]any)["route_proof_status"] == "not_evaluated", "diagnostic endpoint invented serving proof")
		intent := subject["observation"].(map[string]any)["dns_admission_intent"].(map[string]any)
		testkit.Require(t, !(intent["state"] != "not_configured" || intent["serving_evidence"] != "not_evaluated"), "diagnostic endpoint invented a configured hold or serving evidence", intent)
	}
	if response := performJSONRequest(t, server, http.MethodGet, "/v1/edge/nodes?include_stale=invalid", key, nil); response.Code != http.StatusBadRequest {
		t.Fatal("invalid diagnostic selector accepted", response.Code)
	}
	after, _, err := storeState.GetEdgeNode(stored.ID)
	testkit.Require(t, !(err != nil || after.Observation != nil || after.Healthy != stored.Healthy || !after.UpdatedAt.Equal(stored.UpdatedAt)), "read-only observation changed stored inventory", err)
}

func TestDNSIntentObservationDoesNotConflateRecoveryDateOrHealthyInventory(t *testing.T) {
	now := time.Now().UTC()
	intent := model.EdgeDNSAdmissionIntent{EvaluatedAt: now, Scope: "global", State: "allowed", ServingEvidence: "not_evaluated", ProducerPolicyID: "policy-a", ProducerReleaseID: "publication-a", ProducerFencingToken: 10, InputArtifactID: "input-a"}
	holds := []platformproducer.OfflineEdge{{EdgeID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "1.1.1.1", Reason: "quota_exhausted", ExpectedRecoveryDate: "2020-01-01"}}
	node := model.EdgeNode{ID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "1.1.1.1", Healthy: true, Status: model.EdgeHealthHealthy, LastHeartbeatAt: &now}
	for _, scenario := range []string{"held", "other_node", "identity", "unavailable"} {
		t.Run(scenario, func(t *testing.T) {
			candidate, declaration := node, intent
			want := "suspended"
			switch scenario {
			case "other_node":
				candidate.ID, want = "edge-b", "allowed"
			case "identity":
				candidate.PublicIPv4, want = "9.9.9.9", "identity_conflict"
			case "unavailable":
				declaration.State, want = "unavailable", "unavailable"
			}
			observed := dnsAdmissionForNode(candidate, declaration, holds)
			testkit.Require(t, !(observed.State != want || observed.ProducerPolicyID != intent.ProducerPolicyID || observed.ServingEvidence != "not_evaluated" || !candidate.Healthy), "planned intent was replaced by date, health or unknown state", observed)
			testkit.Require(t, !(scenario == "held" && (observed.Reason != "quota_exhausted" || observed.ExpectedRecoveryDate != "2020-01-01")), "planned downtime metadata absent", observed)
		})
	}
}
