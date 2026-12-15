package dynamicquality

import (
	"sort"

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
)

// JobsForRoutes derives the observation work list from the frozen routing inputs.
// The placement adapter can read route owners but provides no mutation capability.
func JobsForRoutes(records []platformconfig.DNSIntent, facts []platformconfig.DNSSelectionObservation, routingPolicy platformconfig.PolicySnapshot, policy platformconfig.DNSQueryPolicy, readRoutes func(platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, error)) ([]Job, map[string]string, error) {
	jobs, states := []Job{}, map[string]string{}
	if policy.DynamicQuality == nil {
		return jobs, states, nil
	}
	explicit := map[string]bool{}
	for _, route := range policy.PhysicalRoutes {
		explicit[route.Hostname] = true
	}
	if policy.OrderedProjection != nil {
		for _, override := range policy.OrderedProjection.Overrides {
			if !override.BootstrapOnly && override.Type == "A" {
				explicit[override.Hostname] = true
			}
		}
	}
	// Keep snapshot order within each hostname. In particular, an IPv6 fact
	// must not overwrite the queued status of an eligible IPv4 observation.
	factsByHost := make(map[string][]int)
	for index := range facts {
		host := facts[index].Hostname
		factsByHost[host] = append(factsByHost[host], index)
	}
	for _, record := range records {
		if platformconfig.DNSPlacementOptions(record) == nil {
			if _, present := states[record.Hostname]; !present {
				states[record.Hostname] = "static_constraint"
			}
			continue
		}
		if explicit[record.Hostname] {
			states[record.Hostname] = "explicit_quality_policy"
			continue
		}
		owners, err := readRoutes(record)
		if err != nil {
			return nil, nil, err
		}
		pinned := false
		evidenceHostname := ""
		shared := false
		hostSet := map[string]bool{}
		serviceSet := map[string]Service{}
		for _, owner := range owners {
			pinned = pinned || owner.DNSPlacementEdgeGroupID != "" || owner.EdgeGroupMode == model.PlatformRouteEdgeGroupModePinned
			shared = shared || evidenceHostname != "" && evidenceHostname != owner.Hostname
			evidenceHostname = owner.Hostname
			hostSet[owner.Hostname] = true
			AddService(serviceSet, owner, policy.DynamicQuality.Comparison)
		}
		if pinned {
			states[record.Hostname] = "pinned_constraint"
			continue
		}
		// Match ordered projection eligibility: an intentionally omitted route
		// has no observation work and must not look like a starved queue.
		enabled := record.Status == "" || record.Status == model.EdgeRouteStatusActive
		for _, owner := range owners {
			enabled = enabled && platformconfig.DNSRouteStateAllowed(record, owner, routingPolicy)
		}
		if !enabled {
			states[record.Hostname] = "inactive_route_constraint"
			continue
		}
		states[record.Hostname] = "learning_no_eligible_query"
		if len(serviceSet) == 0 || len(serviceSet) > 8 || evidenceHostname == "" {
			states[record.Hostname] = "learning_shared_owner_evidence_required"
			continue
		}
		evidenceHostnames := []string{}
		if shared {
			for hostname := range hostSet {
				evidenceHostnames = append(evidenceHostnames, hostname)
			}
			sort.Strings(evidenceHostnames)
			evidenceHostname = record.Hostname
		}
		services := make([]Service, 0, len(serviceSet))
		for _, service := range serviceSet {
			services = append(services, service)
		}
		sort.Slice(services, func(left, right int) bool { return services[left].Key() < services[right].Key() })
		class := services[0].TrafficClass
		for _, index := range factsByHost[record.Hostname] {
			fact := &facts[index]
			if fact.Type != "A" {
				if states[record.Hostname] != "learning_queued" {
					states[record.Hostname] = "learning_address_family_evidence_required"
				}
				continue
			}
			states[record.Hostname] = "learning_queued"
			jobs = append(jobs, Job{NodeID: fact.NodeID, Key: fact.NodeID + "\x00" + record.Hostname, EvidenceHostname: evidenceHostname, EvidenceHostnames: evidenceHostnames, EvidenceServices: services, Route: platformconfig.PhysicalQualityRoute{Hostname: record.Hostname, TrafficClass: class, Policy: policy.DynamicQuality.Policy}})
		}
	}
	sort.Slice(jobs, func(left, right int) bool { return jobs[left].Key < jobs[right].Key })
	return jobs, states, nil
}

// AddService uses the same frozen transport at capture and publication.
// Count a fresh dial only if every declaration for this service requires it.
func AddService(services map[string]Service, route platformconfig.CompiledRoute, comparison string) {
	service := ServiceForRoute(route)
	key := service.Key()
	if model.IsPairedLatency(comparison) {
		service.Latency = latencyForRoute(route, comparison)
		if prior := services[key].Latency; prior != nil && prior.OriginRoundTrips < service.Latency.OriginRoundTrips {
			service.Latency = prior
		}
	}
	services[key] = service
}

// Count the extra dial only when all eligible upstreams require one.
func latencyForRoute(route platformconfig.CompiledRoute, comparison string) *edgequality.LatencyComparison {
	c := &edgequality.LatencyComparison{Version: comparison, OriginRoundTrips: 1}
	if len(route.Upstreams) == 0 {
		if model.FreshAppServiceOrigin(route.Kind, route.UpstreamKind, route.UpstreamScope, route.AppID) {
			c.OriginRoundTrips = 2
		}
		return c
	}
	for _, upstream := range route.Upstreams {
		if upstream.Weight <= 0 {
			continue
		}
		kind, scope := upstream.UpstreamKind, upstream.UpstreamScope
		if kind == "" {
			kind = route.UpstreamKind
		}
		if scope == "" {
			scope = route.UpstreamScope
		}
		if !model.FreshAppServiceOrigin(route.Kind, kind, scope, route.AppID) {
			c.OriginRoundTrips = 1
			return c
		}
		c.OriginRoundTrips = 2
	}
	return c
}
