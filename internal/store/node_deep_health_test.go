package store

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestRecordNodeDeepHealthObserveOnlyHardFailDegradesWithoutQuarantine(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	failed, err := s.RecordNodeDeepHealthResult(model.NodeDeepHealthResult{
		NodeUpdaterID:   "nodeupdater_dns",
		ClusterNodeName: "node-a",
		Checks: []model.NodeDeepHealthCheck{{
			Name:     model.NodeDeepHealthCheckPodDNSToKubeDNSService,
			Status:   model.NodeDeepHealthStatusFail,
			HardFail: true,
			Observed: "lookup timeout",
		}},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, failed.ObservedOnly, "node deep health must be observe-only before repair automation is enabled")
	testkit.Requiref(t, !(failed.QuarantineState != model.NodeQuarantineStateDegraded || failed.QuarantineReason != "warning_or_soft_fail" || failed.QuarantineExpiresAt != nil), "expected observed-only DNS hard fail to degrade without quarantine, got %+v", failed)
	if got := failed.Checks[0].GateID; got != "node.kubernetes_service_dns" {
		t.Fatalf("expected DNS check to be tagged with gate id, got %q", got)
	}
	if got := failed.Checks[0].GateMode; got != model.GatePolicyModeShadow {
		t.Fatalf("expected new deep health checks to default to shadow, got %q", got)
	}
	testkit.Requiref(t, !failed.Checks[0].HardFail, "shadow gate must not keep hard_fail=true")
	testkit.Requiref(t, len(failed.RecoveryConditions) != 0, "expected recovery conditions for degraded result")

	recovered, err := s.RecordNodeDeepHealthResult(model.NodeDeepHealthResult{
		NodeUpdaterID:   "nodeupdater_dns",
		ClusterNodeName: "node-a",
		Checks: []model.NodeDeepHealthCheck{{
			Name:   model.NodeDeepHealthCheckPodDNSToKubeDNSService,
			Status: model.NodeDeepHealthStatusPass,
		}},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(recovered.QuarantineState != model.NodeQuarantineStateClear || recovered.QuarantineReason != "" || recovered.QuarantineExpiresAt != nil), "expected clear quarantine after passing hard check, got %+v", recovered)
}

func TestRecordNodeDeepHealthUnknownGateCannotEnforce(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	result, err := s.RecordNodeDeepHealthResult(model.NodeDeepHealthResult{
		NodeUpdaterID:   "nodeupdater_unknown_gate",
		ClusterNodeName: "node-a",
		Checks: []model.NodeDeepHealthCheck{{
			Name:     "new_experimental_check",
			GateID:   "node.new_experimental_check",
			GateMode: model.GatePolicyModeEnforced,
			Status:   model.NodeDeepHealthStatusFail,
			HardFail: true,
			Observed: "failed",
		}},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(result.QuarantineState != model.NodeQuarantineStateDegraded || result.QuarantineExpiresAt != nil), "unknown enforced gate must degrade without quarantine, got %+v", result)
	check := result.Checks[0]
	testkit.Requiref(t, !(check.GateMode != model.GatePolicyModeShadow || check.HardFail), "unknown enforced gate must be downgraded to shadow and clear hard_fail, got %+v", check)
	testkit.Requiref(t, check.Evidence["gate_policy"] == "unknown_gate_downgraded_to_shadow", "expected downgrade evidence, got %+v", check.Evidence)
}

func TestNodeDeepHealthDecisionQuarantinesOnlyWhenEnforced(t *testing.T) {
	t.Parallel()

	checks := []model.NodeDeepHealthCheck{{
		Name:     model.NodeDeepHealthCheckPodDNSToKubeDNSService,
		Status:   model.NodeDeepHealthStatusFail,
		HardFail: true,
		Observed: "lookup timeout",
	}}
	_, observedState, observedReason := nodeDeepHealthDecision(checks, true)
	testkit.Requiref(t, !(observedState != model.NodeQuarantineStateDegraded || observedReason != "warning_or_soft_fail"), "expected observed-only hard fail to degrade, got state=%s reason=%s", observedState, observedReason)
	_, enforcedState, enforcedReason := nodeDeepHealthDecision(checks, false)
	testkit.Requiref(t, !(enforcedState != model.NodeQuarantineStateQuarantined || enforcedReason != model.NodeQuarantineReasonDNSHardFail), "expected enforced hard fail to quarantine, got state=%s reason=%s", enforcedState, enforcedReason)
}

func TestRecordNodeDeepHealthDetectsStaleManagedIptablesIncidentShape(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	result, err := s.RecordNodeDeepHealthResult(model.NodeDeepHealthResult{
		NodeUpdaterID:   "nodeupdater_iptables",
		ClusterNodeName: "node-a",
		Checks: []model.NodeDeepHealthCheck{{
			Name:     model.NodeDeepHealthCheckManagedIptablesStale,
			Status:   model.NodeDeepHealthStatusFail,
			HardFail: true,
			Observed: "-A PREROUTING -d 10.43.0.10/32 -p udp --dport 53 -j DNAT --to-destination 10.42.8.1:53",
			Evidence: map[string]string{
				"suspect_rules": "1",
			},
		}},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, !(result.QuarantineState != model.NodeQuarantineStateDegraded || result.QuarantineReason != "warning_or_soft_fail" || result.QuarantineExpiresAt != nil), "expected observed-only iptables hard fail to degrade without quarantine, got %+v", result)
}
