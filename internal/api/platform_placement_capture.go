package api

import (
	"context"
	"fmt"
	"net/netip"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routebinding"
	"fugue/internal/routeproof"
)

func (s *Server) capturePlatformPlacements(rctx context.Context, result *platformIntentProjectionResponse) {
	if result.Policy.DNSPlacementMode == platformconfig.DNSPlacementConsumerReadiness {
		// Desired addresses are compiled from the already frozen endpoint
		// topology. Only the DNS consumer can prove its eventual serving state.
		result.Issues = slices.DeleteFunc(result.Issues, func(issue platformProjectionIssue) bool {
			return issue.Code == "dns_app_placement_not_projected"
		})
		return
	}
	found := false
	for _, record := range result.Intent.DNS {
		found = found || platformconfig.DNSPlacementOptions(record) != nil
	}
	if !found {
		return
	}
	nodes, _, err := s.store.ListEdgeNodes("")
	if err != nil {
		result.Issues = append(result.Issues, platformProjectionIssue{Code: "dns_placement_inventory_unavailable"})
		return
	}
	captureDNSPlacementFacts(rctx, result, nodes, probePlacementRouteState)
}

// The inventory is discovery and a finite heartbeat lease. Only independent
// TLS/Host/path proofs matching compiled behavior authorize positive candidates.
func captureDNSPlacementFacts(ctx context.Context, result *platformIntentProjectionResponse, nodes []model.EdgeNode, probe placementRouteProbe) {
	// Keep diagnostics bounded and deterministic while preserving every failed fact.
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	issue := func(code, host string) {
		result.Issues = append(result.Issues, platformProjectionIssue{Code: code, Hostname: host})
	}
	if len(nodes) > 4096 || len(result.Intent.DNS) > 10000 {
		issue("dns_placement_inventory_limit", "")
		return
	}
	nodes = append([]model.EdgeNode(nil), nodes...)
	captured := time.Now().UTC()
	nodes = slices.DeleteFunc(nodes, func(node model.EdgeNode) bool { return !placementInventoryEligible(node, result.Policy, captured) })
	sort.Slice(nodes, func(i, j int) bool { return nodes[i].ID < nodes[j].ID })
	seenIDs, seenAddresses := map[string]bool{}, map[string]bool{}
	for _, node := range nodes {
		if node.ID == "" || seenIDs[node.ID] {
			issue("dns_placement_inventory_ambiguous", "")
			return
		}
		seenIDs[node.ID] = true
		for _, value := range []string{node.PublicIPv4, node.PublicIPv6} {
			ip, err := netip.ParseAddr(value)
			if err != nil {
				continue
			}
			if seenAddresses[ip.String()] {
				issue("dns_placement_inventory_ambiguous", "")
				return
			}
			seenAddresses[ip.String()] = true
		}
	}
	// Workers read one detached snapshot. Only the caller merges their facts
	// and issues, preserving intent order irrespective of network completion.
	snapshot := *result
	snapshot.CapturedAt = captured
	snapshot.RuntimeSnapshot.CapturedAt = &snapshot.CapturedAt
	records := []platformconfig.DNSIntent{}
	for _, record := range result.Intent.DNS {
		if platformconfig.DNSPlacementOptions(record) != nil {
			records = append(records, record)
		}
	}
	type observation struct {
		fact       platformconfig.DNSPlacementObservation
		inputError bool
		reason     string
		limited    bool
		failures   map[string]int
	}
	observations := make([]observation, len(records))
	jobs := make(chan int)
	var workers sync.WaitGroup
	var budget atomic.Int64
	budget.Store(4096)
	for range min(8, len(records)) {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				failures := map[string]int{}
				fact, limited, err := captureDNSPlacementRecordWithDiagnostics(ctx, snapshot, records[index], nodes, probe, &budget, failures)
				reason := ""
				if err != nil {
					reason = err.Error()
				}
				observations[index] = observation{fact: fact, limited: limited, inputError: err != nil, reason: reason, failures: failures}
			}
		}()
	}
	for index := range records {
		jobs <- index
	}
	close(jobs)
	workers.Wait()

	result.CapturedAt = time.Now().UTC()
	result.RuntimeSnapshot.CapturedAt = &result.CapturedAt
	result.RuntimeSnapshot.DNSPlacements = nil
	for index, record := range records {
		observation := observations[index]
		if observation.inputError {
			result.Issues = append(result.Issues, platformProjectionIssue{Code: "dns_placement_route_inputs_invalid", Hostname: record.Hostname, Reason: observation.reason})
			continue
		}
		fact := observation.fact
		result.RuntimeSnapshot.DNSPlacements = append(result.RuntimeSnapshot.DNSPlacements, fact)
		result.Issues = slices.DeleteFunc(result.Issues, func(existing platformProjectionIssue) bool {
			return existing.Code == "dns_app_placement_not_projected" && existing.Hostname == record.Hostname
		})
		// Compilation and evidence freshness are rechecked at the final fixed
		// time. A slow peer cannot silently extend an earlier hostname's lease.
		compiled, _, err := placementRecordRoutes(*result, record)
		if err == nil {
			_, err = platformconfig.ResolveDNSPlacements(platformconfig.PlatformIntent{DNS: []platformconfig.DNSIntent{record}}, compiled, platformconfig.RuntimeSnapshot{CapturedAt: &result.CapturedAt, DNSPlacements: []platformconfig.DNSPlacementObservation{fact}}, result.Policy)
		}
		if err != nil {
			reason := err.Error()
			if strings.Contains(reason, "insufficient route-ready and TLS-ready edges") {
				healthy, routeReady, tlsReady := 0, 0, 0
				for _, candidate := range fact.Candidates {
					if candidate.Healthy {
						healthy++
					}
					if candidate.RouteReady {
						routeReady++
					}
					if candidate.TLSReady {
						tlsReady++
					}
				}
				reason = fmt.Sprintf("%s; candidates=%d healthy=%d route_ready=%d tls_ready=%d", reason, len(fact.Candidates), healthy, routeReady, tlsReady)
			}
			if len(observation.failures) > 0 {
				keys := make([]string, 0, len(observation.failures))
				for key := range observation.failures {
					keys = append(keys, key)
				}
				sort.Strings(keys)
				if len(keys) > 12 {
					keys = keys[:12]
				}
				parts := make([]string, 0, len(keys))
				for _, key := range keys {
					parts = append(parts, fmt.Sprintf("%s=%d", key, observation.failures[key]))
				}
				reason += "; proof_failures=" + strings.Join(parts, ",")
			}
			result.Issues = append(result.Issues, platformProjectionIssue{Code: "dns_placement_evidence_requires_repair", Hostname: record.Hostname, Reason: reason})
		}
		if observation.limited {
			issue("dns_placement_capture_limit", record.Hostname)
		}
	}
	sort.Slice(result.RuntimeSnapshot.DNSPlacements, func(i, j int) bool {
		return result.RuntimeSnapshot.DNSPlacements[i].InputDigest < result.RuntimeSnapshot.DNSPlacements[j].InputDigest
	})
}

func captureDNSPlacementRecordWithDiagnostics(ctx context.Context, snapshot platformIntentProjectionResponse, record platformconfig.DNSIntent, nodes []model.EdgeNode, probe placementRouteProbe, budget *atomic.Int64, failures map[string]int) (platformconfig.DNSPlacementObservation, bool, error) {
	compiled, projected, err := placementRecordRoutes(snapshot, record)
	if err != nil {
		return platformconfig.DNSPlacementObservation{}, false, err
	}
	digest, err := platformconfig.DNSPlacementInputDigest(record, compiled, snapshot.Policy)
	if err != nil {
		return platformconfig.DNSPlacementObservation{}, false, err
	}
	fact := platformconfig.DNSPlacementObservation{InputDigest: digest, Status: "resolved", TargetTTL: record.TTL, Candidates: []platformconfig.DNSPlacementCandidate{}}
	limited := false
	for _, node := range nodes {
		now := time.Now().UTC()
		// LastSeenAt is not a health observation and cannot renew readiness.
		if !placementInventoryEligible(node, snapshot.Policy, now) || !placementGroupEligible(record, compiled, node, snapshot.Policy) {
			continue
		}
		expires := node.LastHeartbeatAt.Add(platformNodeHeartbeatStaleAfter)
		if limit := node.LastHeartbeatAt.Add(time.Duration(snapshot.Policy.MaxStaleSeconds) * time.Second); limit.Before(expires) {
			expires = limit
		}
		if expires.Sub(now) < time.Second {
			continue
		}
		candidate := platformconfig.DNSPlacementCandidate{EdgeID: node.ID, EdgeGroupID: node.EdgeGroupID, ObservedAt: *node.LastHeartbeatAt, ValidUntil: expires, ServingGeneration: node.RouteBundleVersion, Healthy: true, RouteReady: true, TLSReady: true}
		for _, route := range compiled {
			candidate.InactiveRoutesVerified = candidate.InactiveRoutesVerified || platformconfig.DNSRouteServingState(route) != model.EdgeRouteStatusActive
		}
		for _, family := range []struct {
			value string
			v4    bool
		}{{node.PublicIPv4, true}, {node.PublicIPv6, false}} {
			ip, err := netip.ParseAddr(family.value)
			if err != nil || ip.Is4() != family.v4 || !platformconfig.PublicDNSFlattenIP(ip) {
				continue
			}
			valid := true
			addressExpiry := candidate.ValidUntil
			for _, route := range projected {
				if ctx.Err() != nil || budget.Add(-1) < 0 {
					limited, valid = true, false
					break
				}
				// Hash the route intent exactly as the serving artifact currently does;
				// this keeps the recovery retry artifact-compatible.
				binding := routebinding.FromIntent(route, node.EdgeGroupID)
				expected, err := routeproof.Digest(binding)
				if err != nil {
					valid = false
					break
				}
				expectedState := ""
				if binding.Status == model.EdgeRouteStatusDisabled || binding.Status == model.EdgeRouteStatusUnavailable {
					expectedState = binding.Status
				}
				proof, err := probe(ctx, route.Hostname, model.NormalizeAppRoutePathPrefix(route.PathPrefix), ip.String(), expectedState)
				failure := ""
				switch {
				case err != nil:
					failure = "probe_error"
				case proof.State != expectedState:
					failure = "route_state_mismatch"
				case proof.Digest != expected:
					failure = "digest_mismatch"
				case proof.Version != node.RouteBundleVersion:
					failure = "bundle_version_mismatch"
				case proof.EdgeID != node.ID:
					failure = "edge_identity_mismatch"
				case proof.GroupID != node.EdgeGroupID:
					failure = "group_identity_mismatch"
				case !proof.ValidUntil.After(time.Now()):
					failure = "proof_expired"
				}
				if failure != "" {
					if failures != nil {
						failures[route.Hostname+model.NormalizeAppRoutePathPrefix(route.PathPrefix)+":"+failure]++
					}
					valid = false
					if ctx.Err() != nil {
						limited = true
					}
					break
				}
				if proof.ValidUntil.Before(addressExpiry) {
					addressExpiry = proof.ValidUntil
				}
			}
			if !valid {
				continue
			}
			if addressExpiry.Before(candidate.ValidUntil) {
				candidate.ValidUntil = addressExpiry
			}
			if family.v4 {
				candidate.A = append(candidate.A, ip.String())
			} else {
				candidate.AAAA = append(candidate.AAAA, ip.String())
			}
		}
		if len(candidate.A)+len(candidate.AAAA) > 0 {
			fact.Candidates = append(fact.Candidates, candidate)
		}
	}
	fact.CheckedAt = time.Now().UTC()
	return fact, limited, nil
}

func placementInventoryEligible(node model.EdgeNode, policy platformconfig.PolicySnapshot, now time.Time) bool {
	if node.LastHeartbeatAt == nil || node.LastHeartbeatAt.IsZero() || node.LastHeartbeatAt.After(now) || !node.Healthy || node.Draining || node.Status != model.EdgeHealthHealthy || node.RouteBundleVersion == "" || node.EdgeGroupID == "" {
		return false
	}
	age := now.Sub(*node.LastHeartbeatAt)
	return age < platformNodeHeartbeatStaleAfter && age.Seconds() < float64(policy.MaxStaleSeconds)
}

func placementGroupEligible(record platformconfig.DNSIntent, routes []platformconfig.CompiledRoute, node model.EdgeNode, policy platformconfig.PolicySnapshot) bool {
	for _, r := range routes {
		if !platformconfig.DNSRouteStateAllowed(record, r, policy) {
			return false
		}
	}
	return platformconfig.DNSPlacementAllowsEdge(record, routes, node.ID, node.EdgeGroupID)
}

// Compile only the hostname's dependency closure for diagnosis. The original
// full policy is retained in the placement input digest; unrelated invalid
// releases still prevent full-platform compilation and migration readiness.
func placementHostnameRoutes(result platformIntentProjectionResponse, host string) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
	intent := platformconfig.NormalizePlatformIntent(result.Intent)
	policy := platformconfig.NormalizePolicySnapshot(result.Policy)
	return placementHostnameRoutesFromSnapshot(result, intent, policy, host, func(compiled []platformconfig.CompiledRoute) (model.EdgeRouteIntentSnapshot, error) {
		return projectPlatformRouteArtifact(model.PlatformArtifact{Generation: result.SourceGeneration, Content: map[string]any{"routes": compiled, "policy": policy, "cache_policies": intent.CachePolicies}})
	})
}

func placementHostnameRoutesFromSnapshot(result platformIntentProjectionResponse, intent platformconfig.PlatformIntent, policy platformconfig.PolicySnapshot, host string, project func([]platformconfig.CompiledRoute) (model.EdgeRouteIntentSnapshot, error)) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
	routes := []platformconfig.RouteIntent{}
	originRefs, apps, releaseIDs := map[string]bool{}, map[string]bool{}, map[string]bool{}
	for _, r := range intent.Routes {
		if r.Hostname == host {
			routes = append(routes, r)
			originRefs[r.OriginRef] = true
			apps[r.AppID] = true
		}
	}
	if len(routes) == 0 {
		return nil, nil, fmt.Errorf("hostname has no routes")
	}
	filteredPolicy := policy
	filteredPolicy.RouteConstraints = nil
	filteredPolicy.TrafficConstraints = nil
	for _, r := range policy.RouteConstraints {
		if r.Hostname == host {
			filteredPolicy.RouteConstraints = append(filteredPolicy.RouteConstraints, r)
		}
	}
	for _, r := range policy.TrafficConstraints {
		if apps[r.AppID] {
			filteredPolicy.TrafficConstraints = append(filteredPolicy.TrafficConstraints, r)
			releaseIDs[r.StableReleaseID] = true
			releaseIDs[r.CandidateReleaseID] = true
		}
	}
	snapshot := result.RuntimeSnapshot
	// A hostname projection resolves only a subset of the complete, already
	// pinned partition. Do not feed another hostname/app's routes to that view.
	snapshot.RetainedTrafficPartitions = nil
	for _, part := range result.RuntimeSnapshot.RetainedTrafficPartitions {
		allRoutes := part.Routes
		part.Routes = nil
		for _, route := range allRoutes {
			if route.Hostname == host {
				part.Routes = append(part.Routes, route)
			}
		}
		if len(part.Routes) > 0 {
			snapshot.RetainedTrafficPartitions = append(snapshot.RetainedTrafficPartitions, part)
		}
	}
	snapshot.Origins = nil
	snapshot.Releases = nil
	for _, r := range result.RuntimeSnapshot.Origins {
		if originRefs[r.Ref] {
			snapshot.Origins = append(snapshot.Origins, r)
		}
	}
	for _, r := range result.RuntimeSnapshot.Releases {
		if releaseIDs[r.ID] {
			snapshot.Releases = append(snapshot.Releases, r)
		}
	}
	return compilePlacementHostnameRoutes(routes, snapshot, filteredPolicy, host, project)
}

func compilePlacementHostnameRoutes(routes []platformconfig.RouteIntent, snapshot platformconfig.RuntimeSnapshot, filteredPolicy platformconfig.PolicySnapshot, host string, project func([]platformconfig.CompiledRoute) (model.EdgeRouteIntentSnapshot, error)) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
	compiled, err := platformconfig.ResolveRouteOrigins(routes, snapshot, filteredPolicy)
	if err != nil {
		return nil, nil, err
	}
	compiled, err = platformconfig.ApplyRoutePolicyConstraints(compiled, filteredPolicy, snapshot.CapturedAt)
	if err != nil {
		return nil, nil, err
	}
	compiled, err = platformconfig.ApplyTrafficPolicyConstraints(compiled, filteredPolicy, snapshot)
	if err != nil {
		missing := []string{}
		for _, release := range snapshot.Releases {
			if release.ObservedAt.IsZero() {
				missing = append(missing, release.ID+": "+release.StatusReason)
			}
		}
		return nil, nil, fmt.Errorf("DNS hostname %q traffic policy evidence unavailable (unobserved releases %v): %w", host, missing, err)
	}
	projection, err := project(compiled)
	return compiled, projection.Routes, err
}

func placementRecordRoutes(result platformIntentProjectionResponse, record platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
	return placementRecordRoutesWithReader(record, func(host string) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
		return placementHostnameRoutes(result, host)
	})
}

// One reader belongs to one fixed compilation phase. It normalizes the intent
// and snapshots the complete policy once; it does not cache route results or
// runtime evidence. Rebuild after policy publication or captured-time changes.
// Callers must not mutate this phase's input while it is in use.
func newPlacementRecordRouteReader(result platformIntentProjectionResponse) func(platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
	var once sync.Once
	var intent platformconfig.PlatformIntent
	var policy platformconfig.PolicySnapshot
	var projectRoutes func([]platformconfig.CompiledRoute) (model.EdgeRouteIntentSnapshot, error)
	var routesByHost map[string][]platformconfig.RouteIntent
	var routeConstraintsByHost map[string][]platformconfig.RoutePolicyConstraint
	var trafficConstraintsByApp map[string][]platformconfig.TrafficPolicyConstraint
	var originsByRef map[string][]platformconfig.OriginObservation
	var releasesByID map[string][]platformconfig.ReleaseObservation
	var retainedByHost map[string][]platformconfig.RetainedTrafficPartition
	readHostname := func(host string) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
		once.Do(func() {
			// Empty/static inventories need no route-policy work. Initialize only
			// when this phase actually compiles a hostname.
			intent = platformconfig.NormalizePlatformIntent(result.Intent)
			policy = platformconfig.NormalizePolicySnapshot(result.Policy)
			project := platformconfig.NewFrozenPolicyRouteProjector(policy)
			projectRoutes = func(compiled []platformconfig.CompiledRoute) (model.EdgeRouteIntentSnapshot, error) {
				return project(model.PlatformArtifact{Generation: result.SourceGeneration, Content: map[string]any{"routes": compiled, "cache_policies": intent.CachePolicies}})
			}
			routesByHost = make(map[string][]platformconfig.RouteIntent, len(intent.Routes))
			for _, r := range intent.Routes {
				routesByHost[r.Hostname] = append(routesByHost[r.Hostname], r)
			}
			routeConstraintsByHost = make(map[string][]platformconfig.RoutePolicyConstraint, len(policy.RouteConstraints))
			for _, rc := range policy.RouteConstraints {
				routeConstraintsByHost[rc.Hostname] = append(routeConstraintsByHost[rc.Hostname], rc)
			}
			trafficConstraintsByApp = make(map[string][]platformconfig.TrafficPolicyConstraint, len(policy.TrafficConstraints))
			for _, tc := range policy.TrafficConstraints {
				trafficConstraintsByApp[tc.AppID] = append(trafficConstraintsByApp[tc.AppID], tc)
			}
			originsByRef = make(map[string][]platformconfig.OriginObservation, len(result.RuntimeSnapshot.Origins))
			for _, o := range result.RuntimeSnapshot.Origins {
				originsByRef[o.Ref] = append(originsByRef[o.Ref], o)
			}
			releasesByID = make(map[string][]platformconfig.ReleaseObservation, len(result.RuntimeSnapshot.Releases))
			for _, rel := range result.RuntimeSnapshot.Releases {
				releasesByID[rel.ID] = append(releasesByID[rel.ID], rel)
			}
			retainedByHost = make(map[string][]platformconfig.RetainedTrafficPartition)
			for _, part := range result.RuntimeSnapshot.RetainedTrafficPartitions {
				byHost := map[string][]platformconfig.CompiledRoute{}
				for _, route := range part.Routes {
					byHost[route.Hostname] = append(byHost[route.Hostname], route)
				}
				for h, hostRoutes := range byHost {
					copied := part
					copied.Routes = hostRoutes
					retainedByHost[h] = append(retainedByHost[h], copied)
				}
			}
		})
		routes := routesByHost[host]
		if len(routes) == 0 {
			return nil, nil, fmt.Errorf("hostname has no routes")
		}
		filteredPolicy := policy
		filteredPolicy.RouteConstraints = routeConstraintsByHost[host]
		filteredPolicy.TrafficConstraints = nil
		originSeen := make(map[string]bool, len(routes))
		appSeen := make(map[string]bool, len(routes))
		releaseSeen := map[string]bool{}
		snapshot := result.RuntimeSnapshot
		snapshot.RetainedTrafficPartitions = retainedByHost[host]
		snapshot.Origins = nil
		snapshot.Releases = nil
		for _, r := range routes {
			if !originSeen[r.OriginRef] {
				originSeen[r.OriginRef] = true
				snapshot.Origins = append(snapshot.Origins, originsByRef[r.OriginRef]...)
			}
			if !appSeen[r.AppID] {
				appSeen[r.AppID] = true
				for _, tc := range trafficConstraintsByApp[r.AppID] {
					filteredPolicy.TrafficConstraints = append(filteredPolicy.TrafficConstraints, tc)
					if !releaseSeen[tc.StableReleaseID] {
						releaseSeen[tc.StableReleaseID] = true
						snapshot.Releases = append(snapshot.Releases, releasesByID[tc.StableReleaseID]...)
					}
					if !releaseSeen[tc.CandidateReleaseID] {
						releaseSeen[tc.CandidateReleaseID] = true
						snapshot.Releases = append(snapshot.Releases, releasesByID[tc.CandidateReleaseID]...)
					}
				}
			}
		}
		return compilePlacementHostnameRoutes(routes, snapshot, filteredPolicy, host, projectRoutes)
	}
	return func(record platformconfig.DNSIntent) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
		return placementRecordRoutesWithReader(record, readHostname)
	}
}

func placementRecordRoutesWithReader(record platformconfig.DNSIntent, readHostname func(string) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error)) ([]platformconfig.CompiledRoute, []model.EdgeRouteIntent, error) {
	compiled := []platformconfig.CompiledRoute{}
	projected := []model.EdgeRouteIntent{}
	for _, host := range platformconfig.DNSPlacementHostnames(record) {
		c, p, err := readHostname(host)
		if err != nil {
			return nil, nil, err
		}
		compiled = append(compiled, c...)
		projected = append(projected, p...)
	}
	if err := platformconfig.ValidateDNSRouteOwners(record, compiled); err != nil {
		return nil, nil, err
	}
	return compiled, projected, nil
}
