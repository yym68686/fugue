package cli

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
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
	mustNoErr(t, writeEdgeNode(&output, node))
	for _, expected := range []string{
		"dns_eligible=true", "inventory_eligible=true", "inventory_heartbeat_fresh=true",
		"global_dns_intent=suspended", "global_dns_serving_evidence=excluded_across_full_transition",
		"recovery_attempt_result=code_identity_conflict",
		"recovery_last_success=" + formatTime(success),
		"recovery_last_attempt=" + formatTime(attempt),
		"last_successful_capacity_sample_bytes_per_second=1050123",
	} {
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
