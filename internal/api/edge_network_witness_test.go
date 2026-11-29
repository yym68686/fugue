package api

import (
	"strings"
	"testing"
	"time"

	"fugue/internal/api/internal/networkwitness"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
)

func networkWitnessFixture(now time.Time) (model.EdgeNetworkSample, routeprobe.Proof) {
	value := 8.25
	sample := model.EdgeNetworkSample{ID: "sample-a", EdgeID: "edge-a", EdgeGroupID: "group-a", Hostname: "app.example.test", PathPrefix: "/",
		TrafficClass: "streaming", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "bundle-a", ServiceTarget: "app.tenant.svc.cluster.local:3000",
		Source: "service_endpoint_tcp_info_v1", ServiceRTTMS: &value, ObservedAt: now.Add(-time.Second)}
	proof := routeprobe.Proof{EdgeID: sample.EdgeID, GroupID: sample.EdgeGroupID, Digest: sample.RouteDigest, Version: sample.BundleVersion, CheckedAt: now, ValidUntil: now.Add(time.Minute)}
	return sample, proof
}

func TestNetworkWitnessCannotBeSubmittedInHeartbeat(t *testing.T) {
	now := time.Now().UTC()
	sample, proof := networkWitnessFixture(now)
	witness, err := networkwitness.FromProof(sample, "203.0.113.5", proof, now)
	if err != nil {
		t.Fatal(err)
	}
	active := true
	request := edgeHeartbeatRequest{EdgeID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID, RouteBundleVersion: sample.BundleVersion, NetworkSamples: []model.EdgeNetworkSample{witness}}
	if len(sanitizeEdgeNetworkSamples(request, &active, now)) != 0 {
		t.Fatal("heartbeat caller forged independent witness")
	}
}

func TestHistoricalNetworkWitnessSurvivesOnlyIdenticalRouteContent(t *testing.T) {
	now := time.Now().UTC()
	sample, proof := networkWitnessFixture(now.Add(-5 * time.Minute))
	witness, err := networkwitness.FromProof(sample, "203.0.113.5", proof, proof.CheckedAt)
	if err != nil {
		t.Fatal(err)
	}
	current := proof
	current.Version, current.CheckedAt, current.ValidUntil = "renewed-bundle", now, now.Add(time.Minute)
	evidence := dnsserver.QualityAnswerEvidence{EdgeID: sample.EdgeID, Hostname: sample.Hostname, Scope: "global", Proofs: []dnsserver.QualityRouteProof{{EdgeID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID, Hostname: sample.Hostname, Path: sample.PathPrefix, Proof: current}}}
	snapshot := edgequality.Snapshot{Schema: edgequality.Schema, CapturedAt: now, Hostname: sample.Hostname, TrafficClass: sample.TrafficClass,
		Scope: "global", Policy: edgequality.DefaultShadowPolicy(), Candidates: []edgequality.Candidate{{EdgeID: sample.EdgeID, EdgeGroupID: sample.EdgeGroupID}},
		NetworkSamples: []model.EdgeNetworkSample{sample, witness}}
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
			if len(modified.Observations) != test.want {
				t.Fatal(modified.Observations)
			}
			if test.want == 0 {
				return
			}
			if modified.Observations[0].RouteWitnessID != witness.ID {
				t.Fatal("historical linkage omitted")
			}
			receipt, err := edgequality.Capture(modified)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := edgequality.Replay(receipt); err != nil {
				t.Fatal(err)
			}
			modified.NetworkSamples = modified.NetworkSamples[:1]
			if _, err := edgequality.Capture(modified); err == nil {
				t.Fatal("replay evaluator trusts derived historical measurement without witness")
			}
		})
	}
}
