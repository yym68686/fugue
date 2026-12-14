package cli

import (
	"bytes"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestEdgeNodeTextSeparatesInventoryAndSignedDNSExclusion(t *testing.T) {
	success := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	attempt := success.Add(48 * time.Hour)
	node := model.EdgeNode{ID: "edge-one", Healthy: true, RouteBundleVersion: "bundle", Observation: &model.EdgeNodeInventoryObservation{Eligible: true, HeartbeatFresh: true, Reason: "inventory_checks_passed", DNSAdmissionIntent: &model.EdgeDNSAdmissionIntent{State: "suspended", ServingEvidence: "excluded_across_full_transition", Reason: "quota_exhausted", RecoveryState: "probing", RecoveryLastSuccessAt: &success, RecoveryLastProbeAt: &attempt, RecoveryLastResult: "code_identity_conflict", RecoveryCapacityBytesPerSecond: 1050123, RecoveryCapacityEvidenceDigest: "sha256:" + strings.Repeat("a", 64)}}}
	var output bytes.Buffer
	mustNoErr(t, writeEdgeNode(&output, node))
	for _, expected := range []string{"dns_eligible=true", "inventory_eligible=true", "inventory_heartbeat_fresh=true", "global_dns_intent=suspended", "global_dns_serving_evidence=excluded_across_full_transition", "recovery_attempt_result=code_identity_conflict", "recovery_last_success=" + formatTime(success), "recovery_last_attempt=" + formatTime(attempt), "last_successful_capacity_sample_bytes_per_second=1050123"} {
		testkit.Checkf(t, strings.Contains(output.String(), expected+"\n"), "missing %q: %s", expected, &output)
	}
	output.Reset()
	mustNoErr(t, writeEdgeNodeTable(&output, []model.EdgeNode{node, {ID: "older-server"}}))
	for _, expected := range []string{"GLOBAL_DNS_INTENT", "GLOBAL_DNS_SERVING_EVIDENCE", "excluded_across_full_transition", "not_evaluated"} {
		testkit.Checkf(t, strings.Contains(output.String(), expected), "missing %q: %s", expected, &output)
	}
	node.Observation.DNSAdmissionIntent.RecoveryLastSuccessAt = nil
	output.Reset()
	mustNoErr(t, writeEdgeNode(&output, node))
	testkit.Require(t, !strings.Contains(output.String(), "sample_bytes_per_second="), "untimestamped capacity value was presented as a sample")
}

func TestEdgeNodesListStaleIdentityIsDiagnosticOnly(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/edge/nodes" || r.URL.Query().Get("edge_group_id") != "group-one" {
			t.Errorf("unexpected inventory request %s %s", r.Method, r.URL)
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		if !r.URL.Query().Has("include_stale") {
			io.WriteString(w, `{"nodes":[]}`)
			return
		}
		if r.URL.Query().Get("include_stale") != "true" {
			t.Errorf("unexpected stale filter %s", r.URL)
		}
		io.WriteString(w, `{"nodes":[{"id":"old-edge","status":"healthy","healthy":true,"route_bundle_version":"prior","observation":{"eligible":false,"heartbeat_fresh":false,"reason":"heartbeat_stale","dns_admission_intent":{"state":"suspended","reason":"quota_exhausted","serving_evidence":"not_evaluated"}}}]}`)
	}))
	defer server.Close()
	args := []string{"admin", "edge", "nodes", "ls", "--edge-group", "group-one"}
	current, _ := testkit.Must2(runAdminCockpitCommand(server.URL, args...))(t)
	testkit.Require(t, !strings.Contains(current, "old-edge"), "stale identity included by default")
	all, _ := testkit.Must2(runAdminCockpitCommand(server.URL, append(args, "--include-stale")...))(t)
	testkit.ContainsAll(t, all, "INVENTORY_ELIGIBLE", "REPORTED_HEALTHY", "old-edge", "false", "heartbeat_stale", "healthy", "suspended")
}

func TestEdgeInventoryDoesNotInferEligibilityFromHistoricalHealth(t *testing.T) {
	node := model.EdgeNode{ID: "old-edge", Healthy: true, RouteBundleVersion: "previous"}
	var output bytes.Buffer
	mustNoErr(t, writeEdgeNode(&output, node))
	testkit.ContainsAll(t, output.String(), "healthy=true", "dns_eligible=unknown", "dns_gate_reason=not_observed")
	node.Observation = &model.EdgeNodeInventoryObservation{Reason: "heartbeat_stale", DNSAdmissionIntent: &model.EdgeDNSAdmissionIntent{State: "suspended", Reason: "quota_exhausted"}}
	output.Reset()
	mustNoErr(t, writeEdgeNode(&output, node))
	testkit.ContainsAll(t, output.String(), "healthy=true", "dns_eligible=false", "dns_gate_reason=heartbeat_stale", "global_dns_reason=quota_exhausted")
}
