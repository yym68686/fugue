// Package checkpoint defines the persisted observation shared by the writer and
// the serving readers. Evidence here does not grant publication authority.
package checkpoint

import (
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/model/edgeadmission"
	"fugue/internal/passiveasn"
	"fugue/internal/passiveasn/evidence"
)

type State struct {
	Penalties          map[string]edgeadmission.Penalty            `json:"forwarding_penalties,omitempty"`
	ForwardingAt       time.Time                                   `json:"forwarding_at,omitzero"`
	FailureSince       map[string]time.Time                        `json:"failure_since,omitempty"`
	CohortExploration  bool                                        `json:"cohort_exploration,omitempty"`
	Mapping            string                                      `json:"mapping"`
	Comparisons        map[string]edgequality.PassiveASNComparison `json:"comparisons"`
	Cohorts            []passiveasn.Binding                        `json:"cohorts,omitempty"`
	ObservedAt         time.Time                                   `json:"observed_at,omitempty"`
	DNSProofs          map[string]DNSProof                         `json:"dns_proofs,omitempty"`
	ExplorationHolds   []edgequality.PassiveEndpoint               `json:"exploration_holds,omitempty"`
	ForwardingFailures []edgequality.PassiveEndpoint               `json:"forwarding_failures,omitempty"`
	Estimates          map[string]edgequality.PassiveASNComparison `json:"fleet_estimates,omitempty"`
	FleetSnapshots     map[int]FleetSnapshot                       `json:"fleet_snapshots,omitempty"`
	FleetLive          map[int][2]FleetSnapshot                    `json:"fleet_live_windows,omitempty"`
	FleetBootstrap     map[int]FleetSnapshot                       `json:"fleet_bootstrap,omitempty"`
	Classification     *evidence.ClassificationWitness             `json:"classification_witness,omitempty"`
}

type DNSProof struct {
	Process, PodUID, ScopeKey string
	Publication               dnsserver.DNSDecisionPublication
	WireVerified              bool
	Verified                  bool // A replayable answer carried a classified client ASN.
}

func (p DNSProof) Inherit(prior DNSProof) DNSProof {
	if p.Process != prior.Process || p.PodUID != prior.PodUID || p.ScopeKey != prior.ScopeKey || p.Publication != prior.Publication {
		return p
	}
	p.WireVerified = p.WireVerified || prior.WireVerified || prior.Verified
	p.Verified = p.Verified || prior.Verified
	return p
}

type FleetSnapshot struct {
	At       time.Time              `json:"at"`
	Ranks    []passiveasn.FleetRank `json:"ranks"`
	Bindings []passiveasn.Binding   `json:"bindings"`
}

// RetainComparisons preserves each newest observation with its original time
// and drops incompatible history when the mapping changes.
func RetainComparisons(last State, mapping string, comparisons []edgequality.PassiveASNComparison) (State, bool, int) {
	changed := false
	if last.Mapping != mapping || last.Comparisons == nil {
		last = State{Mapping: mapping, Comparisons: make(map[string]edgequality.PassiveASNComparison)}
		changed = len(comparisons) > 0
	}
	saturated := 0
	for _, next := range comparisons {
		key := next.Key()
		before, exists := last.Comparisons[key]
		if exists && !next.ObservedAt.After(before.ObservedAt) {
			continue
		}
		if !exists && len(last.Comparisons) >= edgequality.MaxPassiveASNComparisons {
			saturated++
			continue
		}
		last.Comparisons[key], changed = next, true
	}
	return last, changed, saturated
}
