package checkpoint

import (
	"encoding/json"
	"errors"
	"maps"
	"net/netip"
	"slices"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/evidence"
)

const MaxBytes = 4 << 20
const FleetMaxHistory = 24 * time.Hour
const RISMapping = "ripe-ris-v1"

// AdvanceInput is an already collected observation. It carries no storage,
// network, or publication authority.
type AdvanceInput struct {
	Now, Complete, PreviousEnd time.Time
	Mapping                    string
	Resolve                    func(netip.Prefix) uint32
	Identities                 map[string]edgequality.PassiveEdgeIdentity
	Current, Prior             []model.EdgeNetworkSample
	CurrentComparisons         []edgequality.PassiveASNComparison
	PreviousComparisons        []edgequality.PassiveASNComparison
	CurrentEstimates           []edgequality.PassiveASNComparison
	PreviousEstimates          []edgequality.PassiveASNComparison
	Holds                      []edgequality.PassiveEndpoint
	DNSProofs                  map[string]DNSProof
}

type FleetStatus struct {
	Rank, Live passiveasn.FleetRank
	Historical time.Time
}

type AdvanceResult struct {
	Ranks                      []FleetStatus
	Retained, Preferring       int
	Saturated, DNSWireVerified int
	DNSVerified                int
}

// Advance computes the same compatible checkpoint from the committed value
// and one observation. A nil update means the window made no durable progress.
func Advance(raw []byte, in AdvanceInput) ([]byte, AdvanceResult, error) {
	var result AdvanceResult
	if len(raw) > MaxBytes {
		return nil, result, errors.New("passive ASN checkpoint exceeds bound")
	}
	var last State
	if len(raw) != 0 && json.Unmarshal(raw, &last) != nil {
		return nil, result, errors.New("passive ASN checkpoint is invalid")
	}
	comparisons := append(slices.Clone(in.PreviousComparisons), in.CurrentComparisons...)
	if in.Mapping == RISMapping {
		comparisons = evidence.RevalidateComparisons(comparisons, in.Resolve)
	}
	next, changed, saturated := RetainComparisons(last, in.Mapping, comparisons)
	result.Saturated = saturated
	estimates := append(slices.Clone(in.PreviousEstimates), in.CurrentEstimates...)
	provisional, _, _ := RetainComparisons(State{Mapping: last.Mapping, Comparisons: last.Estimates}, in.Mapping, estimates)
	next.Estimates = provisional.Comparisons
	var admittedEstimates []edgequality.PassiveASNComparison
	for _, estimate := range next.Estimates {
		if evidence.MatchesMapping(estimate, in.Resolve) {
			admittedEstimates = append(admittedEstimates, estimate)
		}
	}
	admitted := make([]edgequality.PassiveASNComparison, 0, len(next.Comparisons))
	for _, comparison := range next.Comparisons {
		if in.Mapping == RISMapping && !evidence.MatchesMapping(comparison, in.Resolve) {
			continue
		}
		result.Retained++
		admitted = append(admitted, comparison)
		if comparison.Preferred != "" {
			result.Preferring++
		}
	}
	next.FleetSnapshots = make(map[int]FleetSnapshot, 2)
	next.FleetLive = make(map[int][2]FleetSnapshot, 2)
	next.FleetBootstrap = make(map[int]FleetSnapshot, 2)
	for _, family := range []int{4, 6} {
		var endpoints []edgequality.PassiveEndpoint
		for edge, id := range in.Identities {
			address := id.IPv4
			if family == 6 {
				address = id.IPv6
			}
			if address != "" {
				endpoints = append(endpoints, edgequality.PassiveEndpoint{EdgeID: edge, GroupID: id.GroupID, Address: address})
			}
		}
		live, effective, snapshot, fallbackAt := SelectFleet(in.Now, family, endpoints, admitted, admittedEstimates,
			in.PreviousEnd, in.PreviousComparisons, in.PreviousEstimates, last.FleetSnapshots[family], in.Resolve)
		if !snapshot.At.IsZero() {
			next.FleetSnapshots[family] = snapshot
		}
		current := CaptureFleet(in.Complete, passiveasn.RankFleet(family, endpoints, in.CurrentComparisons), in.CurrentComparisons)
		previous := CaptureFleet(in.PreviousEnd, passiveasn.RankFleet(family, endpoints, in.PreviousComparisons), in.PreviousComparisons)
		next.FleetLive[family] = [2]FleetSnapshot{current, previous}
		// A single new live window must not become historical fallback.
		bootstrap := last.FleetBootstrap[family]
		if last.FleetLive == nil {
			bootstrap = last.FleetSnapshots[family]
		}
		if !bootstrap.Usable(family, in.Now, FleetMaxHistory, in.Resolve).At.IsZero() {
			next.FleetBootstrap[family] = bootstrap
		}
		for i, rank := range effective {
			result.Ranks = append(result.Ranks, FleetStatus{Rank: rank, Live: live[i], Historical: fallbackAt})
		}
	}
	next.ObservedAt = in.Now
	next.CohortExploration = true
	next.ExplorationHolds = in.Holds
	next.Cohorts = evidence.RetainCohorts(evidence.CollectCohorts(slices.Concat(in.Current, in.Prior), in.Identities, in.Resolve), next.Cohorts, in.Resolve)
	next.DNSProofs = maps.Clone(in.DNSProofs)
	for node, proof := range next.DNSProofs {
		proof = proof.Inherit(last.DNSProofs[node])
		next.DNSProofs[node] = proof
		if proof.WireVerified {
			result.DNSWireVerified++
		}
		if proof.Verified {
			result.DNSVerified++
		}
	}
	if !changed && last.ObservedAt.Equal(in.Now) {
		return nil, result, nil
	}
	encoded, err := json.Marshal(next)
	if len(encoded) > MaxBytes {
		return nil, result, errors.New("new passive ASN checkpoint exceeds bound")
	}
	return encoded, result, err
}
