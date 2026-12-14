package api

import (
	"context"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestQualityCandidateOutsideDNSObtainsIndependentProofAndCapacityTarget(t *testing.T) {
	now := time.Now().UTC()
	witness := model.EdgeNetworkSample{ID: "candidate-route", EdgeID: "edge-b", EdgeGroupID: "group-b", Hostname: "app.example.test", PathPrefix: "/", TrafficClass: "streaming", Source: "route_tls_witness_v1", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "candidate-bundle", ObservedAt: now.Add(-time.Second), RouteWitness: &model.EdgeNetworkRouteWitness{Address: "8.8.8.8", ValidUntil: now.Add(time.Minute)}}
	mustNoErr(t, model.ValidateEdgeNetworkSample(witness))
	evidence := dnsserver.QualityAnswerEvidence{EdgeID: "edge-a", Hostname: witness.Hostname, Scope: "global"}
	snapshot := edgequality.Snapshot{Schema: edgequality.Schema, CapturedAt: now, Hostname: witness.Hostname, PathPrefix: "/", TrafficClass: "streaming", Scope: "global", CurrentEdgeID: "edge-a", Policy: edgequality.DefaultPairedContinuityPolicy(), Candidates: []edgequality.Candidate{{EdgeID: "edge-b", EdgeGroupID: "group-b", HardGates: []string{}}}, NetworkSamples: []model.EdgeNetworkSample{witness}}
	bindPhysicalQualityEvidence(&snapshot, evidence)
	testkit.Require(t, !(!snapshot.Candidates[0].RouteProofVerified || len(snapshot.Candidates[0].HardGates) != 0), "candidate was required to win DNS before it could be measured", snapshot.Candidates)
	snapshot.Candidates[0].ServingBlockedReason = "dns_admission_suspended"
	augmented := independentQualityEvidence(snapshot, evidence)
	targets := qualityCapacityTargets([]model.EdgeNode{{ID: "edge-b", EdgeGroupID: "group-b", PublicIPv4: "8.8.8.8"}}, augmented)
	testkit.Require(t, !(len(targets) != 1 || targets[0].edgeID != "edge-b" || len(evidence.Candidates) != 0), "measurement eligibility changed DNS evidence or lost independent capacity target", targets)
	mustNoErr(t, validateBoundPhysicalQualitySnapshot(snapshot, evidence))
	snapshot.Candidates[0].RouteGeneration = "sha256:" + strings.Repeat("b", 64)
	testkit.Require(t, validateBoundPhysicalQualitySnapshot(snapshot, evidence) != nil, "forged independent proof accepted")
}

func TestIndependentQualityProofRejectsExpiredForeignOrAmbiguousWitness(t *testing.T) {
	now := time.Now().UTC()
	base := model.EdgeNetworkSample{ID: "route-a", EdgeID: "edge-b", EdgeGroupID: "group-b", Hostname: "app.example.test", PathPrefix: "/", TrafficClass: "streaming", Source: "route_tls_witness_v1", RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: "bundle", ObservedAt: now, RouteWitness: &model.EdgeNetworkRouteWitness{Address: "8.8.8.8", ValidUntil: now.Add(time.Minute)}}
	for _, scenario := range []string{"expired", "foreign_group", "wrong_path", "future", "ambiguous"} {
		sample := base
		witness := *base.RouteWitness
		sample.RouteWitness = &witness
		switch scenario {
		case "expired":
			sample.ObservedAt = now.Add(-time.Hour)
			witness.ValidUntil = now.Add(-time.Second)
		case "foreign_group":
			sample.EdgeGroupID = "other-group"
		case "wrong_path":
			sample.PathPrefix = "/other"
		case "future":
			sample.ObservedAt = now.Add(time.Second)
		case "ambiguous":
			sample.RouteDigest = "sha256:" + strings.Repeat("b", 64)
		}
		snapshot := edgequality.Snapshot{CapturedAt: now, Hostname: base.Hostname, PathPrefix: "/", TrafficClass: "streaming", Policy: edgequality.DefaultPairedContinuityPolicy(), Candidates: []edgequality.Candidate{{EdgeID: "edge-b", EdgeGroupID: "group-b"}}, NetworkSamples: []model.EdgeNetworkSample{sample}}
		if scenario == "ambiguous" {
			snapshot.NetworkSamples = append(snapshot.NetworkSamples, base)
		}
		evidence := independentQualityEvidence(snapshot, dnsserver.QualityAnswerEvidence{})
		testkit.Require(t, !(len(evidence.Proofs) != 0 || len(evidence.Candidates) != 0), "unusable independent evidence accepted", scenario, evidence)
	}
}

func TestConcurrentQualityReadersShareOnlyTheSameLiveRoute(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := context.WithValue(t.Context(), physicalQualityBatchSnapshotKey{}, &physicalQualityBatchSnapshot{})
		node := model.EdgeNode{ID: "edge", EdgeGroupID: "group", PublicIPv4: "192.0.2.1"}
		var calls atomic.Int32
		release := make(chan struct{})
		at := time.Now()
		check := func() (routeprobe.Proof, error) {
			calls.Add(1)
			<-release
			return routeprobe.Proof{CheckedAt: at, ValidUntil: at.Add(time.Minute)}, nil
		}
		const host = "example.test"
		observe := func(ctx context.Context, path string, node model.EdgeNode) {
			got, err := qualityRouteProof(ctx, host, path, "streaming", node, check)
			if err != nil || !got.CheckedAt.Equal(at) || !got.ValidUntil.Equal(at.Add(time.Minute)) {
				t.Errorf("proof or original lease changed: %+v %v", got, err)
			}
		}
		go observe(ctx, "/", node)
		synctest.Wait()
		go observe(ctx, "/", node)
		go observe(ctx, "/assets", node)
		other := node
		other.PublicIPv4 = "192.0.2.2"
		go observe(ctx, "/", other)
		go observe(context.WithValue(t.Context(), physicalQualityBatchSnapshotKey{}, &physicalQualityBatchSnapshot{}), "/", node)
		follower, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)
		go func() { _, err := qualityRouteProof(follower, host, "/", "streaming", node, check); done <- err }()
		synctest.Wait()
		cancel()
		synctest.Wait()
		select {
		case err := <-done:
			if err != context.Canceled {
				t.Error(err)
			}
		default:
			t.Error("canceled reader still waiting")
		}
		close(release)
		synctest.Wait()
		if n := calls.Load(); n != 4 {
			t.Fatalf("expected 4 distinct observations, got %d", n)
		}
		observe(ctx, "/", node)
		if calls.Load() != 5 {
			t.Fatal("a completed observation escaped its flight")
		}
	})
}
