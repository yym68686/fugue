package platformconfig

import (
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func businessPolicyForTest(now time.Time) model.BusinessEdgeExplorationPolicy {
	return model.BusinessEdgeExplorationPolicy{Version: model.BusinessEdgeExplorationVersion, IntentID: "intent-a", Mode: "observe", BaselineEdgeID: "edge-a", CandidateEdgeIDs: []string{"edge-a", "edge-b"},
		InitialDNSPublications: map[string]model.BusinessDNSPublicationAnchor{"dns-a": {Digest: "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", FencingToken: 1}},
		StartsAt:               now.Add(-time.Hour), ExpiresAt: now.Add(time.Hour), ExplorationBasisPoints: 100, MaximumCandidateBasisPoints: 1000, MaximumStepBasisPoints: 50,
		BucketSeconds: 300, RequiredBuckets: 3, MinimumConnectionsPerBucket: 3, CooldownSeconds: 600, EvidenceMaxAgeSeconds: 600,
		MinimumCohortCoverageBasisPoints: 9000, RTTAdvantageRatio: .15, DeliveryAdvantageRatio: .2, MaximumRTTRegressionRatio: .1,
		MaximumDeliveryRegressionRatio: .1, MaximumRetransmissionIncrease: .01, StopRTTMS: 3000, StopRetransmissionRate: .2}
}

func TestBusinessDNSQueryRequiresExplicitPolicyAndExactPath(t *testing.T) {
	policy := physicalPolicyFixture()
	policy.PhysicalRoutes[0].Policy.Version = model.PhysicalComparableDeliveryPolicyVersion
	exploration := businessPolicyForTest(time.Now().UTC())
	policy.PhysicalRoutes[0].BusinessExploration = &exploration
	policy.PhysicalRoutes[0].PathPrefix = "/"
	raw, err := json.Marshal(policy)
	mustNoErr(t, err)
	var decoded DNSQueryPolicy
	mustNoErr(t, json.Unmarshal(raw, &decoded))
	copy := NormalizePolicySnapshot(PolicySnapshot{DNSQueryPolicy: &policy})
	copy.DNSQueryPolicy.PhysicalRoutes[0].BusinessExploration.CandidateEdgeIDs[0] = "other"
	testkit.Require(t, policy.PhysicalRoutes[0].BusinessExploration.CandidateEdgeIDs[0] == "edge-a", "normalization aliases exploration intent")
	for _, change := range []func(*DNSQueryPolicy){
		func(value *DNSQueryPolicy) { value.PhysicalRoutes[0].PathPrefix = "" },
		func(value *DNSQueryPolicy) { value.PhysicalRoutes[0].BusinessExploration = nil },
		func(value *DNSQueryPolicy) { value.PhysicalRoutes[0].Policy.WindowSeconds = 600 },
		func(value *DNSQueryPolicy) { value.PhysicalRoutes[0].BusinessExploration.ExplorationBasisPoints = 5000 },
	} {
		var candidate DNSQueryPolicy
		mustNoErr(t, json.Unmarshal(raw, &candidate))
		change(&candidate)
		testkit.Require(t, ValidateDNSQueryPolicy(&candidate) != nil, "accepted incomplete exploration intent")
	}
}

func TestBusinessDNSCompilerRequiresMatchingProducerIntent(t *testing.T) {
	policy := businessPolicyForTest(time.Now().UTC())
	record := model.EdgeDNSRecord{Name: "app.example.test", Type: "A", AnswerPolicy: model.DNSAnswerPolicy{
		PhysicalSelection: &model.DNSPhysicalSelection{BusinessAllocation: &model.DNSBusinessAllocation{Policy: policy}}}}
	testkit.Require(t, validateDNSBusinessIntent(record, PolicySnapshot{}, "dns-a") != nil, "accepted allocation without independent producer intent")
	declared := PolicySnapshot{DNSQueryPolicy: &DNSQueryPolicy{PhysicalRoutes: []PhysicalQualityRoute{{Hostname: record.Name, PathPrefix: "/", BusinessExploration: &policy}}}}
	mustNoErr(t, validateDNSBusinessIntent(record, declared, "dns-a"))
	record.AnswerPolicy.PhysicalSelection.BusinessAllocation.Policy.Mode = "adaptive"
	testkit.Require(t, validateDNSBusinessIntent(record, declared, "dns-a") != nil, "artifact silently enabled automatic promotion")
	record.AnswerPolicy.PhysicalSelection = nil
	testkit.Require(t, validateDNSBusinessIntent(record, declared, "dns-a") != nil, "missing business allocation accepted")
}

func TestBusinessDNSCompilerBindsBaselineToExactNode(t *testing.T) {
	policy := businessPolicyForTest(time.Now().UTC())
	anchor := policy.InitialDNSPublications["dns-a"]
	anchor.BaselineEdgeID = "edge-b"
	policy.InitialDNSPublications["dns-b"] = anchor
	resolved, err := model.BusinessExplorationPolicyForDNS(policy, "dns-b")
	mustNoErr(t, err)
	record := model.EdgeDNSRecord{Name: "app.example.test", Type: "A", AnswerPolicy: model.DNSAnswerPolicy{
		PhysicalSelection: &model.DNSPhysicalSelection{BusinessAllocation: &model.DNSBusinessAllocation{Policy: resolved}}}}
	declared := PolicySnapshot{DNSQueryPolicy: &DNSQueryPolicy{PhysicalRoutes: []PhysicalQualityRoute{{Hostname: record.Name, PathPrefix: "/", BusinessExploration: &policy}}}}
	mustNoErr(t, validateDNSBusinessIntent(record, declared, "dns-b"))
	for _, wrongNode := range []string{"dns-a", "unknown"} {
		testkit.Require(t, validateDNSBusinessIntent(record, declared, wrongNode) != nil, "accepted another DNS node's baseline", wrongNode)
	}
}
