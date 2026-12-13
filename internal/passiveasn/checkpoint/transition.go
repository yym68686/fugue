package checkpoint

import (
	"encoding/json"
	"errors"
	"net/netip"
	"slices"
	"time"

	"fugue/internal/edgequality"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/evidence"
)

const (
	maxCheckpointBytes = 4 << 20
	FleetHistoryMaxAge = 24 * time.Hour
)

// Observation contains one pass's inputs. Applying it does not read or write
// storage; the caller is responsible for choosing and fencing the checkpoint.
type Observation struct {
	FailureEvents      map[string]time.Time
	ForwardSuccess     map[string]time.Time
	At                 time.Time
	Windows            evidence.ClosedWindows
	Classification     evidence.ClosedClassification
	Identities         map[string]edgequality.PassiveEdgeIdentity
	Attribution        evidence.Attribution
	Holds              []edgequality.PassiveEndpoint
	ForwardingFailures []edgequality.PassiveEndpoint
	DNSProofs          map[string]DNSProof
}

type FleetStatus struct {
	Rank, Live passiveasn.FleetRank
	Historical time.Time
}

type TransitionResult struct {
	Ranks                           []FleetStatus
	Retained, Preferring, Saturated int
	DNSWireVerified, DNSVerified    int
}

// Apply returns the next checkpoint, or nil when the legacy write rule says
// there is no update. It does not mutate the supplied checkpoint or pass.
func (o Observation) Apply(raw []byte) ([]byte, TransitionResult, error) {
	var result TransitionResult
	if len(raw) > maxCheckpointBytes {
		return nil, result, errors.New("passive ASN checkpoint exceeds bound")
	}
	var last State
	if len(raw) > 0 && json.Unmarshal(raw, &last) != nil {
		return nil, result, errors.New("passive ASN checkpoint is invalid")
	}
	if o.At.Before(last.ObservedAt) || o.At.Before(last.ForwardingAt) {
		return nil, result, nil
	}
	resolve, mapping := o.Attribution.Lookup, o.Attribution.Mapping
	current, historical := o.Classification.Current, o.Classification.Prior
	coverage, priorCoverage := o.Classification.CurrentCoverage, o.Classification.PriorCoverage
	comparisons := append(slices.Clone(historical), current...)
	estimates := append(slices.Clone(priorCoverage.FleetEstimates), coverage.FleetEstimates...)
	if mapping == evidence.RISMapping {
		comparisons = slices.DeleteFunc(comparisons, func(c edgequality.PassiveASNComparison) bool {
			return !MatchesMapping(c, resolve)
		})
	}
	next, changed, saturated := RetainComparisons(last, mapping, comparisons)
	provisional, _, _ := RetainComparisons(State{Mapping: last.Mapping, Comparisons: last.Estimates}, mapping, estimates)
	next.Estimates = provisional.Comparisons
	var admittedEstimates []edgequality.PassiveASNComparison
	for _, estimate := range next.Estimates {
		if MatchesMapping(estimate, resolve) {
			admittedEstimates = append(admittedEstimates, estimate)
		}
	}
	result.Saturated = saturated
	admitted := make([]edgequality.PassiveASNComparison, 0, len(next.Comparisons))
	for _, comparison := range next.Comparisons {
		if mapping == evidence.RISMapping && !MatchesMapping(comparison, resolve) {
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
		for edge, id := range o.Identities {
			address := id.IPv4
			if family == 6 {
				address = id.IPv6
			}
			if address != "" {
				endpoints = append(endpoints, edgequality.PassiveEndpoint{EdgeID: edge, GroupID: id.GroupID, Address: address})
			}
		}
		live, effective, snapshot, fallbackAt := SelectFleet(o.At, family, endpoints, admitted, admittedEstimates,
			o.Windows.PriorEnd, historical, priorCoverage.FleetEstimates, last.FleetSnapshots[family], resolve)
		if !snapshot.At.IsZero() {
			next.FleetSnapshots[family] = snapshot
		}
		currentSnapshot := CaptureFleet(o.Windows.CurrentEnd, passiveasn.RankFleet(family, endpoints, current), current)
		priorSnapshot := CaptureFleet(o.Windows.PriorEnd, passiveasn.RankFleet(family, endpoints, historical), historical)
		next.FleetLive[family] = [2]FleetSnapshot{currentSnapshot, priorSnapshot}
		// One new live window must not become its own historical fallback.
		bootstrap := last.FleetBootstrap[family]
		if last.FleetLive == nil {
			bootstrap = last.FleetSnapshots[family]
		}
		if !UsableFleetSnapshot(bootstrap, family, o.At, FleetHistoryMaxAge, resolve).At.IsZero() {
			next.FleetBootstrap[family] = bootstrap
		}
		for i, rank := range effective {
			result.Ranks = append(result.Ranks, FleetStatus{Rank: rank, Live: live[i], Historical: fallbackAt})
		}
	}
	next.ObservedAt = o.At
	next.Classification = o.Classification.Witness
	next.CohortExploration = true
	o.mergeFailures(last, &next)
	cohorts := collectCohorts(o.Identities, resolve, o.Windows.Current, o.Windows.Prior)
	next.Cohorts = retainCohorts(cohorts, next.Cohorts, resolve)
	if o.DNSProofs != nil {
		next.DNSProofs = make(map[string]DNSProof, len(o.DNSProofs))
	} else {
		next.DNSProofs = nil
	}
	for node, proof := range o.DNSProofs {
		proof = proof.Inherit(last.DNSProofs[node])
		next.DNSProofs[node] = proof
		if proof.WireVerified {
			result.DNSWireVerified++
		}
		if proof.Verified {
			result.DNSVerified++
		}
	}
	if !changed && last.ObservedAt.Equal(o.At) && sameForwarding(last, next) {
		return nil, result, nil
	}
	encoded, err := json.Marshal(next)
	if err == nil && len(encoded) > maxCheckpointBytes && next.Classification != nil {
		// Optional parity evidence must not prevent a valid checkpoint.
		next.Classification = nil
		encoded, err = json.Marshal(next)
	}
	if len(encoded) > maxCheckpointBytes {
		return nil, result, errors.New("new passive ASN checkpoint exceeds bound")
	}
	return encoded, result, err
}

// MatchesMapping keeps a retained comparison tied to its original ASN.
func MatchesMapping(comparison edgequality.PassiveASNComparison, resolve func(netip.Prefix) uint32) bool {
	if len(comparison.Prefixes) == 0 || len(comparison.Prefixes) > 32 || comparison.ASN == 0 {
		return false
	}
	for _, prefix := range comparison.Prefixes {
		if resolve(prefix) != comparison.ASN {
			return false
		}
	}
	return true
}
