package api

import (
	"fugue/internal/api/internal/networkwitness"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func networkWitnessFixture(now time.Time) (model.EdgeNetworkSample, routeprobe.Proof) {
	value := 8.25
	sample := model.EdgeNetworkSample{ID: "sample-a", EdgeID: "edge-a", EdgeGroupID: "group-a", Hostname: "app.example.test", PathPrefix: "/", TrafficClass: "streaming", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "bundle-a", ServiceTarget: "app.tenant.svc.cluster.local:3000", Source: "service_endpoint_tcp_info_v1", ServiceRTTMS: &value, ObservedAt: now.Add(-time.Second)}
	proof := routeprobe.Proof{EdgeID: sample.EdgeID, GroupID: sample.EdgeGroupID, Digest: sample.RouteDigest, Version: sample.BundleVersion, CheckedAt: now, ValidUntil: now.Add(time.Minute)}
	return sample, proof
}

func TestRouteWitnessDrainDecisionMatchesDesiredStateAndInventory(t *testing.T) {
	now := time.Now().UTC().Add(-time.Second)
	for _, tc := range []struct {
		name   string
		flag   bool
		canary string
		want   bool
	}{
		{"explicit drain before canary updates", true, model.EdgeCanaryStateActive, true},
		{"canary remains drained", false, " DrAiNeD ", true},
		{"both drained", true, model.EdgeCanaryStateDrained, true},
		{"resumed", false, model.EdgeCanaryStateActive, false},
		{"joined before admission", false, model.EdgeCanaryStateJoined, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := model.EdgeNode{Draining: tc.flag, CanaryState: tc.canary, LastHeartbeatAt: &now}
			desired := buildEdgeNodeDesiredState(node)
			if edgeNodeDraining(node) != tc.want || desired.Draining != tc.want || (desired.Observation.Reason == "draining") != tc.want {
				t.Fatalf("drain mismatch: expected %t, decision %t, desired %t, inventory %q", tc.want, edgeNodeDraining(node), desired.Draining, desired.Observation.Reason)
			}
		})
	}
}

func TestNetworkWitnessCannotBeSubmittedInHeartbeat(t *testing.T) {
	now := time.Now().UTC()
	sample, proof := networkWitnessFixture(now)
	witness := testkit.Must(networkwitness.FromProof(sample, "203.0.113.5", proof, now))(t)
	active := true
	request := edgeHeartbeatRequest{EdgeID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID, RouteBundleVersion: sample.BundleVersion, NetworkSamples: []model.EdgeNetworkSample{witness}}
	testkit.Require(t, len(sanitizeEdgeNetworkSamples(request, &active, now)) == 0, "heartbeat caller forged independent witness")
}

func TestHistoricalNetworkWitnessSurvivesOnlyIdenticalRouteContent(t *testing.T) {
	now := time.Now().UTC()
	sample, proof := networkWitnessFixture(now.Add(-5 * time.Minute))
	witness := testkit.Must(networkwitness.FromProof(sample, "203.0.113.5", proof, proof.CheckedAt))(t)
	current := proof
	current.Version, current.CheckedAt, current.ValidUntil = "renewed-bundle", now, now.Add(time.Minute)
	evidence := dnsserver.QualityAnswerEvidence{EdgeID: sample.EdgeID, Hostname: sample.Hostname, Scope: "global", Proofs: []dnsserver.QualityRouteProof{{EdgeID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID, Hostname: sample.Hostname, Path: sample.PathPrefix, Proof: current}}}
	snapshot := edgequality.Snapshot{Schema: edgequality.Schema, CapturedAt: now, Hostname: sample.Hostname, TrafficClass: sample.TrafficClass, Scope: "global", Policy: edgequality.DefaultShadowPolicy(), Candidates: []edgequality.Candidate{{EdgeID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID}}, NetworkSamples: []model.EdgeNetworkSample{sample, witness}}
	for _, test := range []struct {
		name string
		edit func(*edgequality.Snapshot, *dnsserver.QualityAnswerEvidence)
		want int
	}{
		{"historical_exact", func(snapshot *edgequality.Snapshot, evidence *dnsserver.QualityAnswerEvidence) {}, 1},
		{"missing_witness", func(snapshot *edgequality.Snapshot, evidence *dnsserver.QualityAnswerEvidence) {
			snapshot.NetworkSamples = snapshot.NetworkSamples[:1]
		}, 0},
		{"foreign_witness", func(snapshot *edgequality.Snapshot, evidence *dnsserver.QualityAnswerEvidence) {
			snapshot.NetworkSamples[1].EdgeID = "edge-b"
		}, 0},
		{"foreign_path", func(snapshot *edgequality.Snapshot, evidence *dnsserver.QualityAnswerEvidence) {
			snapshot.NetworkSamples[1].PathPrefix = "/other"
		}, 0},
		{"no_current_proof", func(snapshot *edgequality.Snapshot, evidence *dnsserver.QualityAnswerEvidence) { evidence.Proofs = nil }, 0},
		{"changed_route", func(snapshot *edgequality.Snapshot, evidence *dnsserver.QualityAnswerEvidence) {
			evidence.Proofs[0].Proof.Digest = "sha256:" + strings.Repeat("c", 64)
		}, 0},
	} {
		t.Run(test.name, func(t *testing.T) {
			modified := snapshot
			modified.Candidates = append([]edgequality.Candidate(nil), snapshot.Candidates...)
			modified.NetworkSamples = append([]model.EdgeNetworkSample(nil), snapshot.NetworkSamples...)
			proofs := evidence
			proofs.Proofs = append([]dnsserver.QualityRouteProof(nil), evidence.Proofs...)
			test.edit(&modified, &proofs)
			bindPhysicalQualityEvidence(&modified, proofs)
			testkit.Require(t, len(modified.Observations) == test.want, modified.Observations)
			if test.want == 0 {
				return
			}
			testkit.Require(t, modified.Observations[0].RouteWitnessID == witness.ID, "historical linkage omitted")
			receipt := testkit.Must(edgequality.Capture(modified))(t)
			testkit.NoErr(t, testkit.Err(edgequality.Replay(receipt)))
			modified.NetworkSamples = modified.NetworkSamples[:1]
			testkit.WantErr(t, testkit.Err(edgequality.Capture(modified)), "replay evaluator trusts derived historical measurement without witness")
		})
	}
}
