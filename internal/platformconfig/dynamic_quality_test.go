package platformconfig

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
)

func TestDynamicQualityPolicyRequiresExplicitBudgetsAndCompleteCosts(t *testing.T) {
	policy := orderedPolicyFixture()
	policy.DynamicQuality = &DynamicQualityPolicy{Mode: "all_dynamic", RefreshQueriesPerCycle: 32, RefreshConcurrency: 4, Policy: model.PhysicalEdgeQualityPolicy{Version: model.PhysicalDeliveryNetworkPolicyVersion, MaximumNodeUtilization: 0.85, WindowSeconds: 1800, BucketSeconds: 300, RequiredBuckets: 3, MinimumRecords: 3, CooldownSeconds: 900, EvidenceMaxAgeSeconds: 600, AdvantageMS: 20, AdvantageRatio: 0.15, UnknownCostMS: 30, UncertaintyMS: 5, FailureCostMS: 1000, CapacityCostMS: 200, ThroughputCostMS: 100, ThroughputTargetBPS: 1048576, ProbeIntervalSeconds: 300, ProbeBudgetPerInterval: 1}}
	raw, err := json.Marshal(policy)
	var decoded DNSQueryPolicy
	testkit.Require(t, !(err != nil || json.Unmarshal(raw, &decoded) != nil || decoded.DynamicQuality == nil), string(raw), err)
	for _, field := range []string{"policy", "mode", "refresh_queries_per_cycle", "refresh_concurrency"} {
		var fields map[string]any
		json.Unmarshal(raw, &fields)
		delete(fields["dynamic_quality"].(map[string]any), field)
		invalid, _ := json.Marshal(fields)
		testkit.Require(t, json.Unmarshal(invalid, &decoded) != nil, "accepted incomplete dynamic quality policy", field)
	}
	cloned := NormalizePolicySnapshot(PolicySnapshot{DNSQueryPolicy: &policy})
	cloned.DNSQueryPolicy.DynamicQuality.RefreshConcurrency = 1
	testkit.Require(t, policy.DynamicQuality.RefreshConcurrency == 4, "dynamic policy aliases input")
}

func TestPairedLatencyRequiresLastValidThreeWindowEvidence(t *testing.T) {
	policy := orderedPolicyFixture()
	quality := model.PhysicalEdgeQualityPolicy{
		Version: model.PhysicalLastValidPolicyVersion, MaximumNodeUtilization: 0.85, WindowSeconds: 1800, BucketSeconds: 300,
		RequiredBuckets: 3, MinimumRecords: 3, CooldownSeconds: 900, EvidenceMaxAgeSeconds: 600, AdvantageMS: 30, AdvantageRatio: 0.10,
		UnknownCostMS: 30, UncertaintyMS: 5, FailureCostMS: 1000, CapacityCostMS: 200, ThroughputCostMS: 100,
		ThroughputTargetBPS: 1048576, ProbeIntervalSeconds: 300, ProbeBudgetPerInterval: 1,
	}
	policy.DynamicQuality = &DynamicQualityPolicy{Comparison: model.PairedLatencyV1, Mode: "all_dynamic", Policy: quality, RefreshQueriesPerCycle: 8, RefreshConcurrency: 2}
	testkit.NoErr(t, ValidateDNSQueryPolicy(&policy))

	policy.DynamicQuality.Comparison = model.PairedLatencyV2
	raw := testkit.Must(json.Marshal(policy))(t)
	var decoded DNSQueryPolicy
	testkit.NoErr(t, json.Unmarshal(raw, &decoded))
	testkit.NoErr(t, ValidateDNSQueryPolicy(&decoded))
	if decoded.DynamicQuality.Comparison != model.PairedLatencyV2 {
		t.Fatal("lost the paired comparison version")
	}
	policy.DynamicQuality.Policy.RequiredBuckets = 2
	testkit.Require(t, ValidateDNSQueryPolicy(&policy) != nil, "paired comparison accepted fewer than three completed windows")
	policy.DynamicQuality.Policy = quality
	policy.DynamicQuality.Policy.Version = model.PhysicalPairedContinuityPolicyVersion
	testkit.Require(t, ValidateDNSQueryPolicy(&policy) != nil, "paired comparison accepted a policy with stale-order expiry")
	policy.DynamicQuality.Policy = quality
	policy.DynamicQuality.Comparison = "unsupported"
	testkit.Require(t, ValidateDNSQueryPolicy(&policy) != nil, "unsupported comparison method was accepted")
}
