package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
)

func TestEdgeNodeTextSeparatesInventoryAndSignedDNSExclusion(t *testing.T) {
	success := time.Date(2026, 10, 1, 8, 0, 0, 0, time.UTC)
	attempt := success.Add(48 * time.Hour)
	node := model.EdgeNode{
		ID: "edge-one", Healthy: true, RouteBundleVersion: "bundle",
		Observation: &model.EdgeNodeInventoryObservation{
			Eligible: true, HeartbeatFresh: true, Reason: "inventory_checks_passed",
			DNSAdmissionIntent: &model.EdgeDNSAdmissionIntent{
				State: "suspended", ServingEvidence: "excluded_across_full_transition", Reason: "quota_exhausted",
				RecoveryState: "probing", RecoveryLastSuccessAt: &success, RecoveryLastProbeAt: &attempt,
				RecoveryLastResult: "code_identity_conflict", RecoveryCapacityBytesPerSecond: 1050123,
				RecoveryCapacityEvidenceDigest: "sha256:" + strings.Repeat("a", 64),
			},
		},
	}
	var output bytes.Buffer
	if err := writeEdgeNode(&output, node); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{
		"dns_eligible=true", "inventory_eligible=true", "inventory_heartbeat_fresh=true",
		"global_dns_intent=suspended", "global_dns_serving_evidence=excluded_across_full_transition",
		"recovery_attempt_result=code_identity_conflict",
		"recovery_last_success=" + formatTime(success),
		"recovery_last_attempt=" + formatTime(attempt),
		"last_successful_capacity_sample_bytes_per_second=1050123",
	} {
		if !strings.Contains(output.String(), expected+"\n") {
			t.Errorf("missing %q: %s", expected, &output)
		}
	}
	output.Reset()
	if err := writeEdgeNodeTable(&output, []model.EdgeNode{node, {ID: "older-server"}}); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"GLOBAL_DNS_INTENT", "GLOBAL_DNS_SERVING_EVIDENCE", "excluded_across_full_transition", "not_evaluated"} {
		if !strings.Contains(output.String(), expected) {
			t.Errorf("missing %q: %s", expected, &output)
		}
	}
	node.Observation.DNSAdmissionIntent.RecoveryLastSuccessAt = nil
	output.Reset()
	if err := writeEdgeNode(&output, node); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), "sample_bytes_per_second=") {
		t.Fatal("untimestamped capacity value was presented as a sample")
	}
}
