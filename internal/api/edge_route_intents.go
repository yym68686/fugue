package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"time"

	"fugue/internal/auth"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/projectrouting"
	"fugue/internal/routeartifact"
	"fugue/internal/trafficepoch"
)

type edgeRouteIntentSource interface {
	EdgeRoutePolicyTime() (time.Time, error)
	ListAppsMetadata(string, bool) ([]model.App, error)
	ListVerifiedAppDomains() ([]model.AppDomain, error)
	ListProjectRouteTables(string, bool) ([]model.ProjectRouteTable, error)
	ListRuntimes(string, bool) ([]model.Runtime, error)
	ListEdgeRoutePolicies() ([]model.EdgeRoutePolicy, error)
	ListAppReleases(model.AppReleaseFilter) ([]model.AppRelease, error)
	ListAppTrafficPolicies(string, bool) ([]model.AppTrafficPolicy, error)
}

func (s *Server) handleEdgeRouteIntents(w http.ResponseWriter, r *http.Request) {
	claims, ok := auth.PlatformComponentIdentityFromContext(r.Context())
	if !ok {
		httpx.WriteError(w, http.StatusInternalServerError, "verified platform component identity missing")
		return
	}
	if !edgeRouteIntentClaimsAllowed(claims) {
		httpx.WriteError(w, http.StatusForbidden, "platform component identity is not authorized for edge route intents")
		return
	}
	groups, present := r.URL.Query()["edge_group_id"]
	if !present || len(groups) != 1 || len(groups[0]) > 128 || !trafficSourceGroup.MatchString(groups[0]) {
		httpx.WriteError(w, http.StatusBadRequest, "one canonical edge_group_id is required")
		return
	}
	group := groups[0]
	// Authority scope is an explicit signed claim, never inferred from a
	// physical node, country label or the caller's requested query.
	if (claims.AuthorityID != "" && claims.AuthorityID != group) ||
		(platformcontrol.ConsumerAuthorityID(group) != "" && claims.AuthorityID != group) {
		httpx.WriteError(w, http.StatusForbidden, "Control identity cannot read another authority")
		return
	}
	if snapshot, dispatch, found, err := s.edgeRouteIntentSnapshotForRead(r.Context(), group, claims.ScopeKey); err != nil {
		s.logRouteIntentFailure(group, err)
		httpx.WriteError(w, http.StatusServiceUnavailable, "traffic release recovery state is unavailable; retain the current serving bundle")
		return
	} else if found {
		directive, err := dispatch.Directive()
		if err != nil {
			s.logRouteIntentFailure(group, routeSourceError{reason: "dispatch", cause: err})
			httpx.WriteError(w, http.StatusServiceUnavailable, "route transition unconfirmed")
			return
		}
		w.Header().Set("ETag", edgeRouteBundleETag(snapshot.Generation))
		w.Header().Set("Cache-Control", "private, no-store")
		w.Header().Set("X-Fugue-Route-Intent-Source", "traffic-release")
		w.Header().Set("X-Fugue-Route-Dispatch", directive)
		w.Header().Set("X-Fugue-Route-Dispatch-Reason", string(dispatch.Reason))
		w.Header().Set("X-Fugue-Route-Intent-Generation", snapshot.Generation)
		// A promotion can change the release binding without changing the route generation.
		httpx.WriteJSON(w, http.StatusOK, snapshot)
		return
	}
	s.logRouteIntentFailure(group, nil)
	httpx.WriteError(w, http.StatusServiceUnavailable, "no published traffic release for this group; retain the current serving artifact")
}

func projectPlatformRouteArtifact(artifact model.PlatformArtifact) (model.EdgeRouteIntentSnapshot, error) {
	return routeartifact.Project(artifact)
}

func edgeRouteIntentClaimsAllowed(claims platformcontrol.PlatformComponentIdentityClaims) bool {
	return strings.EqualFold(strings.TrimSpace(claims.Component), model.PlatformConsumerComponentEdgeControl) &&
		(claims.ScopeKey == "global" || claims.AuthorityID != "" && claims.ScopeKey == trafficRouteScope(claims.AuthorityID)) &&
		len(claims.ArtifactKinds) == 1 &&
		strings.EqualFold(strings.TrimSpace(claims.ArtifactKinds[0]), model.PlatformArtifactKindEdgeRouteIntent)
}

func (s *Server) deriveEdgeRouteIntentSnapshot(r *http.Request, source edgeRouteIntentSource) (model.EdgeRouteIntentSnapshot, error) {
	return s.deriveEdgeRouteIntentSnapshotWithObservations(r.Context(), source, nil)
}

// The migration reader captures the same observations used by the legacy
// projection; a second cache read could incorrectly renew or mix evidence.
func (s *Server) deriveEdgeRouteIntentSnapshotWithObservations(ctx context.Context, source edgeRouteIntentSource, capture func([]model.App)) (model.EdgeRouteIntentSnapshot, error) {
	return s.deriveEdgeRouteIntentSnapshotWithStatic(ctx, source, capture, s.platformRoutes)
}

func (s *Server) deriveEdgeRouteIntentSnapshotWithStatic(ctx context.Context, source edgeRouteIntentSource, capture func([]model.App), configuredRoutes []model.PlatformRoute) (model.EdgeRouteIntentSnapshot, error) {
	return s.deriveEdgeRouteIntentSnapshotWithDomains(ctx, source, capture, configuredRoutes, s.legacyApplicationDomains())
}

func (s *Server) deriveEdgeRouteIntentSnapshotWithDomains(ctx context.Context, source edgeRouteIntentSource, capture func([]model.App), configuredRoutes []model.PlatformRoute, domainsConfig applicationDomainConfig) (model.EdgeRouteIntentSnapshot, error) {
	return s.deriveEdgeRouteIntentSnapshotWithCapture(ctx, source, capture, configuredRoutes, domainsConfig, true)
}

func (s *Server) deriveEdgeRouteIntentSnapshotWithCapture(ctx context.Context, source edgeRouteIntentSource, capture func([]model.App), configuredRoutes []model.PlatformRoute, domainsConfig applicationDomainConfig, collectRuntime bool) (model.EdgeRouteIntentSnapshot, error) {
	return s.projectRouteSnapshot(ctx, source, capture, configuredRoutes, domainsConfig, collectRuntime, &routeProjectionStats{})
}

func (s *Server) projectRouteSnapshot(ctx context.Context, source edgeRouteIntentSource, capture func([]model.App), configuredRoutes []model.PlatformRoute, domainsConfig applicationDomainConfig, collectRuntime bool, stats *routeProjectionStats) (model.EdgeRouteIntentSnapshot, error) {
	if err := ctx.Err(); err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	apps, err := source.ListAppsMetadata("", true)
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	domains, err := source.ListVerifiedAppDomains()
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	projectRouteTables, err := source.ListProjectRouteTables("", true)
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	runtimes, err := source.ListRuntimes("", true)
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	policies, err := source.ListEdgeRoutePolicies()
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	releases, err := source.ListAppReleases(model.AppReleaseFilter{PlatformAdmin: true, ActiveOnly: true})
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	trafficPolicies, err := source.ListAppTrafficPolicies("", true)
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	policyTime, err := source.EdgeRoutePolicyTime()
	if err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}

	runtimeByID := make(map[string]model.Runtime, len(runtimes))
	for _, runtimeObj := range runtimes {
		runtimeByID[strings.TrimSpace(runtimeObj.ID)] = runtimeObj
	}
	stats.apps = len(apps)
	stats.phase("node_inventory")
	var runtimeNodeLabelsByID map[string]map[string]string
	var provenanceByAppID map[string]managedAppObservationProvenance
	if collectRuntime {
		runtimeNodeLabelsByID = s.edgeRouteRuntimeNodeLabels(ctx)
	}
	if err := ctx.Err(); err != nil {
		return model.EdgeRouteIntentSnapshot{}, err
	}
	stats.phase("observation_merge")
	// Every route in this snapshot evaluates the same observation at the same time.
	evaluatedAt := time.Now().UTC()
	snapshotGeneratedAt := evaluatedAt
	if collectRuntime {
		apps, provenanceByAppID = s.overlayManagedAppStatusesForEdgeRoutesCachedWithProvenanceAt(apps, runtimeByID, evaluatedAt)
		for _, app := range apps {
			if app.ObservedStatus != nil && app.ObservedStatus.ObservedAt.After(snapshotGeneratedAt) {
				snapshotGeneratedAt = app.ObservedStatus.ObservedAt.UTC()
			}
		}
	}
	stats.phase("route_compile")
	compileBinding := func(app model.App, hostname, path string, port int, kind, tls string, created, updated time.Time) model.EdgeRouteBinding {
		input := s.edgeRouteBindingInputWithCaptureAt(ctx, app, hostname, path, port, kind, tls, created, updated, runtimeByID, runtimeNodeLabelsByID, false, evaluatedAt)
		return trafficepoch.CompileRouteBinding(input)
	}
	if capture != nil {
		capture(apps)
	}
	sort.Slice(apps, func(i, j int) bool { return strings.TrimSpace(apps[i].ID) < strings.TrimSpace(apps[j].ID) })
	sort.Slice(domains, func(i, j int) bool {
		left, right := normalizeExternalAppDomain(domains[i].Hostname), normalizeExternalAppDomain(domains[j].Hostname)
		if left != right {
			return left < right
		}
		return strings.TrimSpace(domains[i].AppID) < strings.TrimSpace(domains[j].AppID)
	})
	sort.Slice(projectRouteTables, func(i, j int) bool {
		left := strings.TrimSpace(projectRouteTables[i].TenantID) + "\x00" + strings.TrimSpace(projectRouteTables[i].ProjectID)
		right := strings.TrimSpace(projectRouteTables[j].TenantID) + "\x00" + strings.TrimSpace(projectRouteTables[j].ProjectID)
		return left < right
	})
	platformRoutes := append([]model.PlatformRoute(nil), configuredRoutes...)
	sort.Slice(platformRoutes, func(i, j int) bool {
		left := normalizeExternalAppDomain(platformRoutes[i].Hostname) + "\x00" + strings.TrimSpace(platformRoutes[i].Kind) + "\x00" + strings.TrimSpace(platformRoutes[i].UpstreamURL)
		right := normalizeExternalAppDomain(platformRoutes[j].Hostname) + "\x00" + strings.TrimSpace(platformRoutes[j].Kind) + "\x00" + strings.TrimSpace(platformRoutes[j].UpstreamURL)
		return left < right
	})
	appByID := make(map[string]model.App, len(apps))
	appsByProjectID := make(map[string][]model.App)
	for _, app := range apps {
		appByID[strings.TrimSpace(app.ID)] = app
		appsByProjectID[strings.TrimSpace(app.ProjectID)] = append(appsByProjectID[strings.TrimSpace(app.ProjectID)], app)
	}
	domainByHostname := make(map[string]model.AppDomain, len(domains))
	for _, domain := range domains {
		if hostname := normalizeExternalAppDomain(domain.Hostname); hostname != "" {
			domainByHostname[hostname] = domain
		}
	}
	policyByHostname := edgeRoutePolicyByHostname(policies)
	if stats.safety != nil {
		stats.safety.policies, stats.safety.policyTime = policyByHostname, policyTime
	}
	releaseByID := appReleaseByID(releases)
	trafficPolicyByApp := appTrafficPolicyByApp(trafficPolicies)

	bindings := make([]model.EdgeRouteBinding, 0, len(apps)+len(domains))
	tlsAllowlist := make([]model.EdgeTLSAllowlistEntry, 0, len(domains))
	appendBinding := func(binding model.EdgeRouteBinding) { bindings = append(bindings, binding) }
	for _, app := range apps {
		if err := ctx.Err(); err != nil {
			return model.EdgeRouteIntentSnapshot{}, err
		}
		if app.Route == nil || strings.TrimSpace(app.Route.Hostname) == "" {
			continue
		}
		appendBinding(compileBinding(app, strings.TrimSpace(app.Route.Hostname), edgeRoutePathPrefix(app, model.EdgeRouteKindPlatform), 0, model.EdgeRouteKindPlatform, model.EdgeRouteTLSPolicyPlatform, app.CreatedAt, app.UpdatedAt))
	}
	platformStart := len(bindings)
	for _, domain := range domains {
		hostname := normalizeExternalAppDomain(domain.Hostname)
		app, ok := appByID[strings.TrimSpace(domain.AppID)]
		if hostname == "" || !ok {
			continue
		}
		routeKind := model.EdgeRouteKindCustomDomain
		tlsPolicy := model.EdgeRouteTLSPolicyCustomDomain
		switch {
		case domainsConfig.isPlatformOwnedDomainBinding(hostname):
			routeKind = model.EdgeRouteKindPlatformDomain
			tlsPolicy = model.EdgeRouteTLSPolicyPlatform
		case domainsConfig.managedEdgeCustomDomain(hostname):
		default:
			continue
		}
		binding := compileBinding(app, hostname, edgeRoutePathPrefix(app, routeKind), 0, routeKind, tlsPolicy, domain.CreatedAt, domain.UpdatedAt)
		binding = applyCustomDomainReadiness(binding, domain)
		appendBinding(binding)
		tlsAllowlist = append(tlsAllowlist, model.EdgeTLSAllowlistEntry{Hostname: hostname, AppID: domain.AppID, TenantID: domain.TenantID, Status: domain.Status, TLSStatus: domain.TLSStatus})
	}
	for _, table := range projectRouteTables {
		if err := ctx.Err(); err != nil {
			return model.EdgeRouteIntentSnapshot{}, err
		}
		for _, routeBinding := range projectrouting.TryCompileBindings(table, appsByProjectID[strings.TrimSpace(table.ProjectID)]) {
			app, ok := appByID[strings.TrimSpace(routeBinding.AppID)]
			if !ok {
				continue
			}
			hostname := normalizeExternalAppDomain(routeBinding.Hostname)
			routeKind, tlsPolicy, domain, ok := domainsConfig.projectRouteEdgePolicy(hostname, domainByHostname)
			if !ok {
				continue
			}
			if domain != nil {
				owner, exists := appByID[domain.AppID]
				if !exists || domain.TenantID != app.TenantID || owner.TenantID != app.TenantID || owner.ProjectID != app.ProjectID {
					continue
				}
			}
			binding := compileBinding(app, hostname, routeBinding.PathPrefix, routeBinding.ServicePort, routeKind, tlsPolicy, table.CreatedAt, table.UpdatedAt)
			if domain != nil {
				binding = applyCustomDomainReadiness(binding, *domain)
			}
			appendBinding(binding)
		}
	}
	stats.phase("service_resolution")
	if collectRuntime {
		if err := s.resolveRouteServices(ctx, bindings, appByID, stats); err != nil {
			return model.EdgeRouteIntentSnapshot{}, err
		}
	}
	stats.phase("route_compile")
	intents := make([]model.EdgeRouteIntent, 0, len(bindings)+len(platformRoutes))
	appendIntents := func(batch []model.EdgeRouteBinding) {
		for _, b := range batch {
			binding := applyAppReleaseTraffic(b, trafficPolicyByApp, releaseByID)
			intents = append(intents, edgeRouteIntentFromBinding(binding, policyByHostname[normalizeExternalAppDomain(binding.Hostname)], policyTime))
		}
	}
	appendIntents(bindings[:platformStart])
	for _, route := range platformRoutes {
		intents = append(intents, edgeRouteIntentFromPlatformRoute(route))
	}
	appendIntents(bindings[platformStart:])
	intents = dedupeEdgeRouteIntents(intents)
	sort.Slice(intents, func(i, j int) bool {
		if intents[i].Hostname != intents[j].Hostname {
			return intents[i].Hostname < intents[j].Hostname
		}
		if intents[i].PathPrefix != intents[j].PathPrefix {
			return intents[i].PathPrefix < intents[j].PathPrefix
		}
		return intents[i].RouteKind < intents[j].RouteKind
	})
	sort.Slice(tlsAllowlist, func(i, j int) bool { return tlsAllowlist[i].Hostname < tlsAllowlist[j].Hostname })
	snapshot := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, GeneratedAt: snapshotGeneratedAt, Routes: intents, TLSAllowlist: tlsAllowlist}
	for _, intent := range intents {
		if strings.TrimSpace(intent.CachePolicyID) != "" {
			snapshot.CachePolicies = defaultEdgeCachePolicies()
			break
		}
	}
	stats.routes = len(intents)
	for i := range intents {
		if i == 0 || intents[i].Hostname != intents[i-1].Hostname {
			stats.hosts++
		}
	}
	snapshot.Generation = edgeRouteIntentSnapshotGeneration(snapshot)
	if collectRuntime {
		s.logEdgeRouteIntentObservations(snapshot, appByID, provenanceByAppID)
	}
	return snapshot, nil
}

func edgeRouteIntentFromBinding(binding model.EdgeRouteBinding, policy model.EdgeRoutePolicy, policyTime time.Time) model.EdgeRouteIntent {
	policyMatches := edgeRoutePolicyMatchesBinding(policy, binding)
	routePolicy := model.EdgeRoutePolicyRouteAOnly
	if isDefaultEdgeRouteKind(binding.RouteKind) {
		routePolicy = model.EdgeRoutePolicyEnabled
	}
	targetMode := model.EdgeRouteIntentGroupModeAllGroups
	pinnedGroupID := ""
	minHealthy := defaultMinHealthyEdgeNodesForBinding(binding)
	if policyMatches {
		if normalized := model.NormalizeEdgeRoutePolicy(policy.RoutePolicy); normalized != "" {
			routePolicy = normalized
		}
		if policy.MinHealthyEdgeNodes > 0 {
			minHealthy = policy.MinHealthyEdgeNodes
		}
	}
	intent := model.EdgeRouteIntent{
		Hostname: binding.Hostname, PathPrefix: model.NormalizeAppRoutePathPrefix(binding.PathPrefix), RouteKind: binding.RouteKind,
		AppID: binding.AppID, TenantID: binding.TenantID, RuntimeID: binding.RuntimeID, RuntimeType: binding.RuntimeType,
		RuntimeEdgeGroupID: binding.RuntimeEdgeGroupID, RuntimeClusterNode: binding.RuntimeClusterNode,
		TargetGroupMode: targetMode, PinnedEdgeGroupID: pinnedGroupID, MinHealthyEdgeNodes: minHealthy, RoutePolicy: routePolicy,
		UpstreamKind: binding.UpstreamKind, UpstreamScope: binding.UpstreamScope, UpstreamURL: binding.UpstreamURL,
		Upstreams: append([]model.EdgeRouteUpstream(nil), binding.Upstreams...), ServicePort: binding.ServicePort, TLSPolicy: binding.TLSPolicy,
		CachePolicyID: binding.CachePolicyID, CacheNamespace: binding.CacheNamespace, DeploymentGeneration: binding.DeploymentGeneration,
		RequestBodyPolicies: model.CloneEdgeRequestBodyPolicies(binding.RequestBodyPolicies), Streaming: binding.Streaming,
		OriginStatus: binding.Status, OriginStatusReason: binding.StatusReason, OriginCode: binding.OriginCode,
	}
	if policyMatches {
		intent.ExcludedEdgeIDs = normalizeEdgeRouteExclusionIDs(policy.ExcludedEdgeIDs)
		intent.ExcludedEdgeGroupIDs = normalizeEdgeRouteExclusionIDs(policy.ExcludedEdgeGroupIDs)
		intent.ExclusionReason = strings.TrimSpace(policy.ExclusionReason)
		intent.ExclusionExpiresAt = policy.ExclusionExpiresAt
		intent.ExclusionLifecycle = model.EdgeRoutePolicyExclusionLifecycleAt(policy, policyTime)
	}
	intent.Generation = edgeRouteIntentGeneration(intent)
	return intent
}

// edgeRouteIntentDiagnosticBindings projects Core-owned route intent into the
// existing admin response shape without inventing Edge Control materialization
// facts such as the selected group, healthy instance count, or decision ID.
func edgeRouteIntentDiagnosticBindings(intents []model.EdgeRouteIntent) []model.EdgeRouteBinding {
	bindings := make([]model.EdgeRouteBinding, 0, len(intents))
	for _, intent := range intents {
		status := strings.TrimSpace(intent.OriginStatus)
		if status == "" {
			status = model.EdgeRouteStatusActive
		}
		binding := model.EdgeRouteBinding{
			Hostname:             normalizeExternalAppDomain(intent.Hostname),
			PathPrefix:           model.NormalizeAppRoutePathPrefix(intent.PathPrefix),
			RouteKind:            strings.TrimSpace(intent.RouteKind),
			AppID:                strings.TrimSpace(intent.AppID),
			TenantID:             strings.TrimSpace(intent.TenantID),
			RuntimeID:            strings.TrimSpace(intent.RuntimeID),
			RuntimeType:          strings.TrimSpace(intent.RuntimeType),
			RuntimeEdgeGroup:     strings.TrimSpace(intent.RuntimeEdgeGroupID),
			RuntimeEdgeGroupID:   strings.TrimSpace(intent.RuntimeEdgeGroupID),
			RuntimeClusterNode:   strings.TrimSpace(intent.RuntimeClusterNode),
			ExcludedEdgeIDs:      normalizeEdgeRouteExclusionIDs(intent.ExcludedEdgeIDs),
			ExcludedEdgeGroupIDs: normalizeEdgeRouteExclusionIDs(intent.ExcludedEdgeGroupIDs),
			ExclusionReason:      strings.TrimSpace(intent.ExclusionReason),
			ExclusionExpiresAt:   intent.ExclusionExpiresAt,
			MinHealthyEdgeNodes:  intent.MinHealthyEdgeNodes,
			RoutePolicy:          model.NormalizeEdgeRoutePolicy(intent.RoutePolicy),
			UpstreamKind:         strings.TrimSpace(intent.UpstreamKind),
			UpstreamScope:        strings.TrimSpace(intent.UpstreamScope),
			UpstreamURL:          strings.TrimSpace(intent.UpstreamURL),
			Upstreams:            append([]model.EdgeRouteUpstream(nil), intent.Upstreams...),
			ServicePort:          intent.ServicePort,
			TLSPolicy:            strings.TrimSpace(intent.TLSPolicy),
			CachePolicyID:        strings.TrimSpace(intent.CachePolicyID),
			CacheNamespace:       strings.TrimSpace(intent.CacheNamespace),
			DeploymentGeneration: strings.TrimSpace(intent.DeploymentGeneration),
			RequestBodyPolicies:  model.CloneEdgeRequestBodyPolicies(intent.RequestBodyPolicies),
			Streaming:            intent.Streaming,
			Status:               status,
			StatusReason:         strings.TrimSpace(intent.OriginStatusReason),
			RouteGeneration:      strings.TrimSpace(intent.Generation),
			CreatedAt:            intent.CreatedAt,
			UpdatedAt:            intent.UpdatedAt,
		}
		if strings.TrimSpace(intent.TargetGroupMode) == model.EdgeRouteIntentGroupModePinnedGroup {
			binding.PolicyEdgeGroupID = strings.TrimSpace(intent.PinnedEdgeGroupID)
		}
		if binding.Status != model.EdgeRouteStatusActive || !model.EdgeRoutePolicyAllowsTraffic(binding.RoutePolicy) {
			binding.UpstreamURL = ""
			binding.Upstreams = nil
		}
		bindings = append(bindings, binding)
	}
	return bindings
}

func validateEdgeRouteIntentSnapshotForDiagnostics(snapshot model.EdgeRouteIntentSnapshot) error {
	if snapshot.SchemaVersion != model.EdgeRouteIntentSchemaVersionV1 {
		return fmt.Errorf("route intent schema is %q", snapshot.SchemaVersion)
	}
	if strings.TrimSpace(snapshot.Generation) == "" || edgeRouteIntentSnapshotGeneration(snapshot) != snapshot.Generation {
		return fmt.Errorf("route intent snapshot generation is invalid")
	}
	for _, intent := range snapshot.Routes {
		hostname := normalizeExternalAppDomain(intent.Hostname)
		if hostname == "" || strings.TrimSpace(intent.RouteKind) == "" || strings.TrimSpace(intent.Generation) == "" || edgeRouteIntentGeneration(intent) != intent.Generation {
			return fmt.Errorf("route intent identity is invalid for hostname %q", hostname)
		}
		switch strings.TrimSpace(intent.TargetGroupMode) {
		case model.EdgeRouteIntentGroupModeAllGroups:
		case model.EdgeRouteIntentGroupModePinnedGroup:
			if strings.TrimSpace(intent.PinnedEdgeGroupID) == "" {
				return fmt.Errorf("pinned route intent is missing edge group for hostname %q", hostname)
			}
		default:
			return fmt.Errorf("route intent target group mode is invalid for hostname %q", hostname)
		}
		policy := model.NormalizeEdgeRoutePolicy(intent.RoutePolicy)
		if policy == "" {
			return fmt.Errorf("route intent policy is invalid for hostname %q", hostname)
		}
		status := strings.TrimSpace(intent.OriginStatus)
		if status == "" {
			status = model.EdgeRouteStatusActive
		}
		if status == model.EdgeRouteStatusActive && model.EdgeRoutePolicyAllowsTraffic(policy) && strings.TrimSpace(intent.UpstreamURL) == "" && len(intent.Upstreams) == 0 {
			return fmt.Errorf("active route intent has no upstream for hostname %q", hostname)
		}
	}
	return nil
}

func edgeRouteIntentFromPlatformRoute(route model.PlatformRoute) model.EdgeRouteIntent {
	return routeartifact.IntentFromPlatformRoute(route, defaultMinHealthyEdgeNodesForBinding(model.EdgeRouteBinding{RouteKind: route.Kind}))
}

func dedupeEdgeRouteIntents(intents []model.EdgeRouteIntent) []model.EdgeRouteIntent {
	indexByKey := make(map[string]int, len(intents))
	out := make([]model.EdgeRouteIntent, 0, len(intents))
	for _, intent := range intents {
		key := normalizeExternalAppDomain(intent.Hostname) + "\x00" + model.NormalizeAppRoutePathPrefix(intent.PathPrefix)
		if index, ok := indexByKey[key]; ok {
			out[index] = intent
			continue
		}
		indexByKey[key] = len(out)
		out = append(out, intent)
	}
	return out
}

func edgeRouteIntentGeneration(intent model.EdgeRouteIntent) string {
	return routeartifact.IntentGeneration(intent)
}

func edgeRouteIntentSnapshotGeneration(snapshot model.EdgeRouteIntentSnapshot) string {
	material := struct {
		SchemaVersion string                        `json:"schema_version"`
		Routes        []model.EdgeRouteIntent       `json:"routes"`
		TLSAllowlist  []model.EdgeTLSAllowlistEntry `json:"tls_allowlist"`
		CachePolicies []model.CachePolicy           `json:"cache_policies,omitempty"`
	}{snapshot.SchemaVersion, snapshot.Routes, snapshot.TLSAllowlist, snapshot.CachePolicies}
	payload, _ := json.Marshal(material)
	sum := sha256.Sum256(payload)
	return "routeintents_" + hex.EncodeToString(sum[:])
}
