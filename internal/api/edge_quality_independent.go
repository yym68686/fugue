package api

import (
	"context"
	"strings"
	"time"

	clientprobe "fugue/internal/clientmeasurement/planning"
	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
)

// Observe candidates independently of the incumbent's materialized DNS set.
// These fixed HEAD probes establish identity/route/TLS, never client latency.
func (s *Server) captureIndependentQualityProofs(ctx context.Context, snapshot *edgequality.Snapshot, nodes []model.EdgeNode) {
	if len(nodes) > 8 || len(snapshot.NetworkSamples)+len(nodes) > edgequality.MaxObservations {
		return
	}
	path := snapshot.PathPrefix
	if path == "" {
		path = "/"
	}
	eligible := make([]model.EdgeNode, 0, len(nodes))
	for _, node := range nodes {
		if node.PublicIPv4 == "" {
			continue
		}
		for _, candidate := range snapshot.Candidates {
			if candidate.EdgeID == node.ID && candidate.EdgeGroupID == node.EdgeGroupID && len(candidate.HardGates) == 0 {
				eligible = append(eligible, node)
				break
			}
		}
	}
	host, class := snapshot.Hostname, snapshot.TrafficClass
	ready, proofs := clientprobe.ReadyCandidates(ctx, eligible, func(ctx context.Context, node model.EdgeNode) (routeprobe.Proof, error) {
		return qualityRouteProof(ctx, host, path, class, node, func() (routeprobe.Proof, error) {
			return routeprobe.Probe(ctx, host, path, node.PublicIPv4, "", 2*time.Second)
		})
	})
	for i, node := range ready {
		proof := proofs[i]
		sample := model.EdgeNetworkSample{ID: model.NewID("quality_route"), EdgeID: node.ID, EdgeGroupID: node.EdgeGroupID,
			Hostname: snapshot.Hostname, PathPrefix: path, TrafficClass: snapshot.TrafficClass, RouteDigest: proof.Digest,
			BundleVersion: proof.Version, Source: "route_tls_witness_v1", ObservedAt: proof.CheckedAt,
			RouteWitness: &model.EdgeNetworkRouteWitness{Address: node.PublicIPv4, ValidUntil: proof.ValidUntil}}
		if model.ValidateEdgeNetworkSample(sample) == nil {
			snapshot.NetworkSamples = append(snapshot.NetworkSamples, sample)
		}
	}
	snapshot.CapturedAt = time.Now().UTC()
}

// Only concurrent readers of the exact same physical route in one frozen
// batch can share the HEAD. No proof survives the flight. Each DNS consumer
// still binds its own answer and checks the original timestamps and lease.
func qualityRouteProof(ctx context.Context, host, path, class string, node model.EdgeNode, probe func() (routeprobe.Proof, error)) (routeprobe.Proof, error) {
	batch, _ := ctx.Value(physicalQualityBatchSnapshotKey{}).(*physicalQualityBatchSnapshot)
	if batch == nil {
		return probe()
	}
	key := strings.Join([]string{host, path, class, node.ID, node.EdgeGroupID, node.PublicIPv4}, "\x00")
	flight := batch.routeProofFlight.DoChan(key, func() (any, error) { return probe() })
	select {
	case <-ctx.Done():
		return routeprobe.Proof{}, ctx.Err()
	case result := <-flight:
		if result.Err != nil {
			return routeprobe.Proof{}, result.Err
		}
		return result.Val.(routeprobe.Proof), nil
	}
}

// All raw witnesses remain in the captured receipt. Choose the latest exact
// positive witness, bounded by both age and its original lease. Replaying v1-v6
// never consults this independent measurement universe.
func independentQualityEvidence(snapshot edgequality.Snapshot, evidence dnsserver.QualityAnswerEvidence) dnsserver.QualityAnswerEvidence {
	evidence.Proofs = append([]dnsserver.QualityRouteProof(nil), evidence.Proofs...)
	evidence.Candidates = append([]model.EdgeDNSAnswerCandidate(nil), evidence.Candidates...)
	for _, candidate := range snapshot.Candidates {
		if len(candidate.HardGates) != 0 {
			continue
		}
		var chosen *model.EdgeNetworkSample
		ambiguous := false
		for index := range snapshot.NetworkSamples {
			sample := &snapshot.NetworkSamples[index]
			if sample.Source != "route_tls_witness_v1" || sample.RouteWitness == nil || model.ValidateEdgeNetworkSample(*sample) != nil ||
				sample.EdgeID != candidate.EdgeID || sample.EdgeGroupID != candidate.EdgeGroupID || sample.Hostname != snapshot.Hostname ||
				snapshot.PathPrefix != "" && sample.PathPrefix != snapshot.PathPrefix || sample.TrafficClass != snapshot.TrafficClass ||
				sample.ObservedAt.After(snapshot.CapturedAt) || snapshot.CapturedAt.Sub(sample.ObservedAt) > time.Duration(snapshot.Policy.EvidenceMaxAgeSeconds)*time.Second || !sample.RouteWitness.ValidUntil.After(snapshot.CapturedAt) {
				continue
			}
			if chosen == nil || sample.ObservedAt.After(chosen.ObservedAt) {
				chosen, ambiguous = sample, false
			} else if sample.ObservedAt.Equal(chosen.ObservedAt) && (sample.RouteDigest != chosen.RouteDigest || sample.BundleVersion != chosen.BundleVersion || sample.RouteWitness.Address != chosen.RouteWitness.Address || sample.PathPrefix != chosen.PathPrefix) {
				ambiguous = true
			}
		}
		if chosen == nil || ambiguous {
			continue
		}
		filtered := evidence.Proofs[:0]
		for _, proof := range evidence.Proofs {
			if proof.EdgeID != candidate.EdgeID || proof.Hostname != snapshot.Hostname || snapshot.PathPrefix != "" && proof.Path != snapshot.PathPrefix {
				filtered = append(filtered, proof)
			}
		}
		evidence.Proofs = append(filtered, dnsserver.QualityRouteProof{EdgeID: chosen.EdgeID, EdgeGroupID: chosen.EdgeGroupID, Hostname: chosen.Hostname, Path: chosen.PathPrefix,
			Proof: routeprobe.Proof{EdgeID: chosen.EdgeID, GroupID: chosen.EdgeGroupID, Digest: chosen.RouteDigest, Version: chosen.BundleVersion, CheckedAt: chosen.ObservedAt, ValidUntil: chosen.RouteWitness.ValidUntil}})
		evidence.Candidates = append(evidence.Candidates, model.EdgeDNSAnswerCandidate{EdgeID: chosen.EdgeID, EdgeGroupID: chosen.EdgeGroupID, IP: chosen.RouteWitness.Address})
	}
	return evidence
}
