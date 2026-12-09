package api

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestUnifiedDNSUsesOneDecisionDespiteDifferentHistoricalBaselines(t *testing.T) {
	baselines := map[string]string{"dns-a": "edge-a", "dns-b": "edge-b"}
	first, route := businessPublicationFixtureForBaselines(t, nil, false, "dns-a", baselines)
	second, _ := businessPublicationFixtureForBaselines(t, nil, false, "dns-b", baselines)
	policy := route.BusinessExploration
	policy.Version = model.BusinessEdgeUnifiedVersion
	policy.MaximumCandidateBasisPoints = 10000
	policy.MinimumConnectionsPerBucket = 1
	policy.Unified = &model.BusinessUnifiedPolicy{MinimumConnectionsPerCohort: 5, RTTAdvantageMS: 20, PromotionMinimumConnections: 8, PromotionMinimumCoverageBasisPoints: 9000}
	compiled, err := captureUnifiedBusinessPublications([]edgequality.Receipt{second, first}, route, first.Snapshot.CapturedAt)
	mustNoErr(t, err)
	left, right := compiled["dns-a\x00"+route.Hostname], compiled["dns-b\x00"+route.Hostname]
	testkit.Require(t, !(left.Selection.PrimaryEdgeID != "edge-a" || right.Selection.PrimaryEdgeID != "edge-b" || left.Selection.BusinessAllocation.ReceiptDigest != right.Selection.BusinessAllocation.ReceiptDigest || !reflect.DeepEqual(left.Selection.BusinessAllocation.State, right.Selection.BusinessAllocation.State) || left.Selection.BusinessAllocation.State.Unified.PrimaryEdgeID != "edge-a"), "DNS identity selected independent business decision")
	testkit.Require(t, left.Selection.DNSReceiptID != right.Selection.DNSReceiptID, "execution predecessor identity was discarded")
	var evidence businessPublicationEvidence
	mustNoErr(t, json.Unmarshal(left.Evidence, &evidence))
	if _, err := compileBoundBusinessSelection(evidence, route, first.Snapshot.CapturedAt); err != nil {
		t.Fatal("unified evidence does not replay", err)
	}
	coverage, err := businessExplorationCoverageFact(route, "dns-a", evidence)
	mustNoErr(t, err)
	snapshot := platformconfig.RuntimeSnapshot{Facts: map[string]any{"business_exploration_coverage": []map[string]any{coverage}}}
	digest, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	mustNoErr(t, err)
	var encoded bytes.Buffer
	mustNoErr(t, platformconfig.WriteRuntimeSnapshot(&encoded, snapshot))
	stored, err := platformconfig.DecodeRuntimeSnapshotJSON(encoded.Bytes())
	mustNoErr(t, err)
	storedDigest, err := platformconfig.RuntimeSnapshotDigest(stored)
	testkit.Require(t, !(err != nil || storedDigest != digest), "unified coverage changed compiler input identity after storage", err)
	evidence.Sources = evidence.Sources[:1]
	if _, err := compileBoundBusinessSelection(evidence, route, first.Snapshot.CapturedAt); err == nil {
		t.Fatal("partial DNS predecessor set accepted")
	}
	if _, err := captureBusinessPublication(first, route, first.Snapshot.CapturedAt); err == nil {
		t.Fatal("legacy single-DNS path bypassed unified publication")
	}
	if _, err := captureUnifiedBusinessPublications([]edgequality.Receipt{first, first}, route, first.Snapshot.CapturedAt); err == nil {
		t.Fatal("duplicate DNS substituted for required member")
	}
}
