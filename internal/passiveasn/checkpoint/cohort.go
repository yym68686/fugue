package checkpoint

import (
	"net/netip"
	"slices"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/passiveasn"
)

func retainCohorts(current, history []passiveasn.Binding, lookup func(netip.Prefix) uint32) []passiveasn.Binding {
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

func collectCohorts(identities map[string]edgequality.PassiveEdgeIdentity, lookup func(netip.Prefix) uint32, windows ...[]model.EdgeNetworkSample) []passiveasn.Binding {
	results := make([]passiveasn.Binding, 0)
	seen := map[netip.Prefix]bool{}
scan:
	for _, samples := range windows {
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
				break scan
			}
		}
	}
	slices.SortFunc(results, func(a, b passiveasn.Binding) int { return a.Prefix.Addr().Compare(b.Prefix.Addr()) })
	return results
}
