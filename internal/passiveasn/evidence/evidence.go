// Package evidence evaluates passive ASN observations without I/O.
package evidence

import (
	"net/netip"
	"slices"

	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/model"
	"fugue/internal/passiveasn"
	"fugue/internal/platformconfig"
)

func RetainCohorts(current, history []passiveasn.Binding, lookup func(netip.Prefix) uint32) []passiveasn.Binding {
	seen := make(map[netip.Prefix]bool, len(current))
	for _, cohort := range current {
		seen[cohort.Prefix] = true
	}
	for _, cohort := range history {
		if len(current) >= passiveasn.MaxBindings {
			break
		}
		if !seen[cohort.Prefix] && cohort.ASN != 0 && lookup(cohort.Prefix) == cohort.ASN {
			current = append(current, cohort)
			seen[cohort.Prefix] = true
		}
	}
	return current
}

func CollectCohorts(samples []model.EdgeNetworkSample, identities map[string]edgequality.PassiveEdgeIdentity, lookup func(netip.Prefix) uint32) []passiveasn.Binding {
	results := make([]passiveasn.Binding, 0)
	seen := map[netip.Prefix]bool{}
	for _, sample := range samples {
		id, ok := identities[sample.EdgeID]
		if !ok {
			continue
		}
		p, admitted := edgequality.PassiveSamplePrefix(sample, id)
		if !admitted || seen[p] {
			continue
		}
		seen[p] = true
		if asn := lookup(p); asn != 0 {
			results = append(results, passiveasn.Binding{Prefix: p, ASN: asn})
		}
		if len(results) >= passiveasn.MaxBindings {
			break
		}
	}
	slices.SortFunc(results, func(a, b passiveasn.Binding) int { return a.Prefix.Addr().Compare(b.Prefix.Addr()) })
	return results
}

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

func RevalidateComparisons(comparisons []edgequality.PassiveASNComparison, resolve func(netip.Prefix) uint32) []edgequality.PassiveASNComparison {
	valid := comparisons[:0]
	for _, comparison := range comparisons {
		if MatchesMapping(comparison, resolve) {
			valid = append(valid, comparison)
		}
	}
	return valid
}

func BuildResolver(policies []platformconfig.DNSClientPolicy) (func(netip.Prefix) uint32, int, error) {
	matchers := make([]platformconfig.DNSClientMatcher, 0, len(policies))
	rules := 0
	for _, policy := range policies {
		m, err := platformconfig.NewDNSClientMatcher(policy.Rules)
		if err != nil {
			return nil, 0, err
		}
		matchers = append(matchers, m)
		for _, rule := range policy.Rules {
			if platformconfig.ClientASN(rule.ASN) != 0 {
				rules++
			}
		}
	}
	return func(prefix netip.Prefix) uint32 {
		asn := uint32(0)
		for i, matcher := range matchers {
			got := matcher.LookupPrefixASN(prefix)
			if got == 0 || i > 0 && got != asn {
				return 0
			}
			asn = got
		}
		return asn
	}, rules, nil
}

// This is a canary safety brake, not a quality estimate. Count only explicit
// Front-to-Worker failures (not application status codes or client closes).
func ExplorationHold(stats *frontnetwork.PassiveStats) bool {
	if stats == nil {
		return true // require feedback before sending exploratory traffic
	}
	failures, ok := stats.RecentForwardError, stats.RecentForwardOK
	return failures >= 3 && (failures >= 10 || ok >= 10-failures) && failures > ok/9
}
