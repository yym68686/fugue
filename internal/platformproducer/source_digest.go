package platformproducer

import (
	"sort"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

// SourceDigest fingerprints configuration and the route behavior resolved
// from runtime evidence. A newly ready origin changes the fingerprint on the
// next check. Timestamps alone do not cause a compilation, and the digest is
// never sufficient authority for publication.
func SourceDigest(intent platformconfig.PlatformIntent, policySnapshot platformconfig.PolicySnapshot, snapshot platformconfig.RuntimeSnapshot, authority string) (string, error) {
	policy := platformconfig.NormalizePolicySnapshot(policySnapshot)
	routes, err := platformconfig.ResolveRouteOrigins(intent.Routes, snapshot, policy)
	if err != nil {
		return "", err
	}
	routes, err = platformconfig.ApplyRoutePolicyConstraints(routes, policy, snapshot.CapturedAt)
	if err != nil {
		return "", err
	}
	routes, err = platformconfig.ApplyTrafficPolicyConstraints(routes, policy, snapshot)
	if err != nil {
		return "", err
	}
	sort.Slice(routes, func(i, j int) bool {
		if routes[i].Hostname != routes[j].Hostname {
			return routes[i].Hostname < routes[j].Hostname
		}
		return routes[i].PathPrefix < routes[j].PathPrefix
	})
	// Fingerprint recovered endpoint identities even if the current winner is unchanged.
	type endpointIdentity struct {
		EdgeID, EdgeGroupID string
		A, AAAA             []string
	}
	endpoints := make([]endpointIdentity, 0, len(snapshot.DNSEdgeEndpoints))
	for _, endpoint := range snapshot.DNSEdgeEndpoints {
		addresses, addresses6 := append([]string(nil), endpoint.A...), append([]string(nil), endpoint.AAAA...)
		sort.Strings(addresses)
		sort.Strings(addresses6)
		endpoints = append(endpoints, endpointIdentity{endpoint.EdgeID, endpoint.EdgeGroupID, addresses, addresses6})
	}
	sort.Slice(endpoints, func(i, j int) bool { return endpoints[i].EdgeID < endpoints[j].EdgeID })
	source := struct {
		Intent    platformconfig.PlatformIntent
		Policy    platformconfig.PolicySnapshot
		Authority string
		Routes    []platformconfig.CompiledRoute
		Endpoints []endpointIdentity
	}{intent, policySnapshot, authority, routes, endpoints}
	type assignment struct {
		QualityState   string `json:"QualityState,omitempty"`
		NodeID         string
		Hostname       string
		Type           string
		Version        string
		PrimaryEdgeID  string
		OrderedEdgeIDs []string
		Scope          string
		PrimarySince   *time.Time
	}
	assignments := []assignment{}
	for _, fact := range snapshot.DNSSelections {
		selection := fact.PhysicalSelection
		if selection == nil {
			continue
		}
		if err := model.ValidateDNSPhysicalSelection(selection); err != nil {
			return "", err
		}
		assignments = append(assignments, assignment{NodeID: fact.NodeID, Hostname: fact.Hostname, Type: fact.Type,
			QualityState: selection.QualityState,
			Version:      selection.Version, PrimaryEdgeID: selection.PrimaryEdgeID, OrderedEdgeIDs: selection.OrderedEdgeIDs,
			Scope: selection.Scope, PrimarySince: selection.PrimarySince})
	}
	if len(assignments) == 0 {
		return platformconfig.Digest(source)
	}
	sort.Slice(assignments, func(left, right int) bool {
		first, second := assignments[left], assignments[right]
		return first.NodeID+"\x00"+first.Hostname+"\x00"+first.Type < second.NodeID+"\x00"+second.Hostname+"\x00"+second.Type
	})
	return platformconfig.Digest(struct {
		Source              any
		PhysicalAssignments []assignment
	}{source, assignments})
}
