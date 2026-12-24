package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"runtime/metrics"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/api/internal/appobservation"
	"fugue/internal/api/internal/appproxy"
	"fugue/internal/api/internal/runtimepreview"
	"fugue/internal/hosteddns"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/runtime"
	"fugue/internal/store"
)

type platformProjectionIssue struct {
	Code       string `json:"code"`
	Hostname   string `json:"hostname,omitempty"`
	PathPrefix string `json:"path_prefix,omitempty"`
	Reason     string `json:"reason,omitempty"`
}

type platformIntentProjectionResponse struct {
	// The pending observer needs the same source policy as the initial capture.
	// This producer-only strategy is never a DNS consumer field.
	qualityComparison string
	// Internal output of the actual inventory/recovery selection, never an
	// externally supplied preview field or a grant to publish.
	hostedAddressHolds       []platformconfig.HostedAddressHold
	RuntimeSummary           *runtimepreview.Summary        `json:"runtime_summary,omitempty"`
	PreviewMode              string                         `json:"preview_mode"`
	DNSExclusions            []platformDNSExclusion         `json:"dns_exclusions"`
	Intent                   platformconfig.PlatformIntent  `json:"intent"`
	Policy                   platformconfig.PolicySnapshot  `json:"policy"`
	RuntimeSnapshot          platformconfig.RuntimeSnapshot `json:"runtime_snapshot"`
	SourceGeneration         string                         `json:"source_generation"`
	CapturedAt               time.Time                      `json:"captured_at"`
	RouteCount               int                            `json:"route_count"`
	OmittedRuntimeFields     []string                       `json:"omitted_runtime_fields"`
	MigrationReady           bool                           `json:"migration_ready"`
	Issues                   []platformProjectionIssue      `json:"issues"`
	BusinessSnapshotRevision string                         `json:"business_snapshot_revision"`
	BusinessSnapshotAt       time.Time                      `json:"business_snapshot_at"`
}

type platformProjectionSource struct {
	edgeRouteIntentSource
	apps map[string]model.App
}

func (source *platformProjectionSource) ListAppsMetadata(tenant string, admin bool) ([]model.App, error) {
	apps, err := source.edgeRouteIntentSource.ListAppsMetadata(tenant, admin)
	if err != nil {
		return nil, err
	}
	// Keep the desired source detached from the observation overlay.
	raw, err := json.Marshal(apps)
	if err != nil {
		return nil, err
	}
	var original []model.App
	if err := json.Unmarshal(raw, &original); err != nil {
		return nil, err
	}
	source.apps = make(map[string]model.App, len(original))
	for _, app := range original {
		source.apps[app.ID] = app
	}
	return apps, nil
}

func (s *Server) handleProjectPlatformIntent(w http.ResponseWriter, r *http.Request) {
	if !mustPrincipal(r).IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "platform admin required")
		return
	}
	if _, retired := r.URL.Query()["static_intent_artifact_id"]; retired {
		httpx.WriteError(w, http.StatusGone, "static-only preview is retired; select a signed producer policy")
		return
	}
	refs := r.URL.Query()["producer_policy_artifact_id"]
	if len(refs) != 1 || strings.TrimSpace(refs[0]) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "one producer_policy_artifact_id required")
		return
	}
	view := "configuration"
	if values, exists := r.URL.Query()["view"]; exists {
		if len(values) != 1 || (values[0] != "configuration" && values[0] != "runtime" && values[0] != "runtime_summary") {
			httpx.WriteError(w, http.StatusBadRequest, "one view value required: configuration, runtime or runtime_summary")
			return
		}
		view = values[0]
	}
	var projection platformIntentProjectionResponse
	a, err := s.store.GetPlatformArtifact(refs[0])
	if err == nil && (a.ID != refs[0] || a.Status != model.PlatformArtifactStatusValidated || s.store.VerifyPlatformArtifactIntegrity(a) != nil || !platformsafety.EvaluateArtifactIntegrity(a, s.bundleKeyring()).Pass) {
		err = errors.New("producer policy reference not trusted")
	}
	if err == nil {
		var policy platformproducer.Policy
		policy, err = platformproducer.Decode(a)
		if err == nil {
			projection, err = s.projectPlatformIntentForProducer(r.Context(), mustPrincipal(r), policy, view != "configuration")
		}
	}
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	projection.PreviewMode = view
	if view == "configuration" {
		configurationPreview(&projection)
	} else if view == "runtime_summary" {
		if err := summarizeRuntimePreview(&projection); err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "complete runtime preview digest unavailable")
			return
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, projection)
}

func (s *Server) capturePlatformIntentWithInputs(ctx context.Context, principal model.Principal, static platformproducer.StaticIntentInput, dnsPolicy *platformproducer.ProjectionPolicyInput, templates []platformproducer.HostedZoneTemplate) (platformIntentProjectionResponse, error) {
	return s.projectPlatformIntentWithInputs(ctx, principal, static, dnsPolicy, templates, true)
}

func (s *Server) projectPlatformIntentWithInputs(ctx context.Context, principal model.Principal, static platformproducer.StaticIntentInput, dnsPolicy *platformproducer.ProjectionPolicyInput, templates []platformproducer.HostedZoneTemplate, collectRuntime bool, producerPolicies ...platformproducer.Policy) (result platformIntentProjectionResponse, resultErr error) {
	started, phaseStarted, phase := time.Now(), time.Now(), "business_snapshot"
	durations := map[string]int64{}
	var heapHigh uint64
	sample := []metrics.Sample{{Name: "/memory/classes/heap/objects:bytes"}}
	advance := func(next string) {
		now := time.Now()
		durations[phase] += now.Sub(phaseStarted).Milliseconds()
		phase, phaseStarted = next, now
		if collectRuntime && s.log != nil {
			metrics.Read(sample)
			heapHigh = max(heapHigh, sample[0].Value.Uint64())
		}
	}
	stats := routeProjectionStats{advance: advance}
	var concurrent int64
	if collectRuntime {
		concurrent = s.activeRouteCaptures.Add(1)
		defer s.activeRouteCaptures.Add(-1)
	}
	defer func() {
		if collectRuntime && s.log != nil {
			advance(phase)
			s.log.Printf("platform runtime capture phase timing scope=%s phase=%s elapsed_ms=%d durations_ms=%v apps=%d routes=%d hosts=%d services=%d dns_queries=%d service_cache_hits=%d legacy_hosts=%d concurrent_at_start=%d heap_bytes=%d heap_sample_max_bytes=%d failed=%t", static.Scope, phase, time.Since(started).Milliseconds(), durations, stats.apps, stats.routes, stats.hosts, stats.services, stats.queries, stats.hits, stats.legacy, concurrent, sample[0].Value.Uint64(), heapHigh, resultErr != nil)
		}
	}()
	domainsConfig, err := s.applicationDomainsForProjection(static.ApplicationDomains)
	if err != nil {
		return platformIntentProjectionResponse{}, err
	}
	if dnsPolicy == nil && len(static.Consumers) > 0 {
		return platformIntentProjectionResponse{}, errors.New("declared DNS consumers require pinned DNS policy")
	}
	if err := ctx.Err(); err != nil {
		return platformIntentProjectionResponse{}, err
	}
	business, err := s.store.CaptureRouteBusinessSnapshot(ctx)
	if err != nil {
		return platformIntentProjectionResponse{}, errors.New("business route snapshot unavailable")
	}
	business.Domains = sharedTLSDomains(business.Domains, business.SharedCertificateHosts, domainsConfig)
	source := &platformProjectionSource{edgeRouteIntentSource: routeBusinessSource{business}}
	observed := map[string]model.App{}
	advance("route_inputs")
	routeStarted := phaseStarted
	snapshot, err := s.projectRouteSnapshot(ctx, source, func(apps []model.App) {
		for _, app := range apps {
			observed[app.ID] = app
		}
	}, static.Routes, domainsConfig, collectRuntime, &stats)
	durations["route_projection"] = time.Since(routeStarted).Milliseconds()
	if err != nil {
		return platformIntentProjectionResponse{}, errors.New("business route projection unavailable")
	}
	if err := ctx.Err(); err != nil {
		return platformIntentProjectionResponse{}, err
	}
	advance("route_draft")
	var defaults *platformconfig.PolicySnapshot
	if dnsPolicy != nil {
		value, present, err := dnsPolicy.RouteDefaults()
		if err != nil {
			return platformIntentProjectionResponse{}, err
		}
		if present {
			defaults = &value
		}
	}
	projection, err := projectBusinessRouteDraftWithPolicy(snapshot, source.apps, observed, static.Routes, business.RoutePolicies, business.TrafficPolicies, business.Releases, business.HostedZones, business.DNSRecords, static.DNS, defaults, business.Domains...)
	if err != nil {
		return platformIntentProjectionResponse{}, errors.New("business route draft cannot be captured")
	}
	if static.EdgeTopology != nil {
		clone := static.EdgeTopology.Clone()
		projection.Intent.EdgeTopology = &clone
		if static.AuthorityCellID != "" {
			projection.Intent.PublicationRole = static.PublicationRole
			projection.Intent.Scope, projection.Intent.AuthorityCellID = static.Scope, static.AuthorityCellID
			projection.Intent.DNSConsumers = static.Consumers
		}
		projection.Intent.Generation, err = platformconfig.PlatformIntentGeneration(projection.Intent)
		if err != nil {
			return platformIntentProjectionResponse{}, err
		}
		projection.RuntimeSnapshot.IntentGeneration = projection.Intent.Generation
		if err := platformconfig.ValidatePlatformIntent(projection.Intent); err != nil {
			return platformIntentProjectionResponse{}, err
		}
	}
	// Freeze route/TLS authority before evaluating old partition reuse. DNS
	// observations added later do not authorize changes to HTTP route bindings.
	for _, policy := range producerPolicies {
		if policy.RoutePlacementTransition != nil {
			projection.Policy, err = platformproducer.ApplyRoutePlacementTransition(policy, projection.Policy)
			if err != nil {
				return platformIntentProjectionResponse{}, err
			}
			projection.RuntimeSnapshot.PolicyGeneration = projection.Policy.Generation
		}
	}
	advance("tls_lifecycle")
	if err := projectDomainTLSLifecycle(&projection, snapshot.TLSAllowlist, business.Domains); err != nil {
		return platformIntentProjectionResponse{}, errors.New("TLS domain lifecycle projection invalid")
	}
	advance("release_readiness")
	if collectRuntime {
		var retentionBudget time.Duration
		issueOriginBindings := false
		for _, policy := range producerPolicies {
			if policy.Serving != nil {
				retentionBudget = time.Duration(policy.Serving.GrayMinSeconds+policy.Serving.FullMinSeconds+3*policy.IntervalSeconds) * time.Second
			}
			issueOriginBindings = issueOriginBindings || policy.Mode == "serving"
		}
		if err := s.captureReleaseRuntimeReadinessWithIssuer(ctx, &projection, business, issueOriginBindings, retentionBudget); err != nil {
			return platformIntentProjectionResponse{}, err
		}
	}
	projection.BusinessSnapshotRevision = business.Revision
	projection.BusinessSnapshotAt = business.CapturedAt
	if static.PublicationRole == platformconfig.PublicationRoleCellRoutes {
		// The signed role owns route/TLS only. DNS rows still participate in
		// business hostname ownership, but are never projected as DNS authority.
		projection.Issues = slices.DeleteFunc(projection.Issues, func(issue platformProjectionIssue) bool {
			return issue.Code == "transaction_snapshot_not_frozen" || issue.Code == "dns_output_equivalence_not_verified" || issue.Code == "dns_acme_not_projected"
		})
		if err := ctx.Err(); err != nil {
			return platformIntentProjectionResponse{}, err
		}
		return projection, nil
	}
	if err := projectPlatformEntryDNS(&projection, static.Routes, static.DNS, []string{domainsConfig.AppBaseDomain, domainsConfig.CustomDomainBaseDomain}); err != nil {
		return platformIntentProjectionResponse{}, errors.New("platform DNS entry migration configuration invalid")
	}
	if err := projectPlatformDomainDNSWithDomains(&projection, business.Domains, static.DNS, domainsConfig); err != nil {
		return platformIntentProjectionResponse{}, errors.New("platform domain DNS ownership projection invalid")
	}
	if err := projectDefaultAppDNSWithTTL(&projection, source.apps, domainsConfig.AppBaseDomain, domainsConfig.DefaultDNSTTL); err != nil {
		return platformIntentProjectionResponse{}, errors.New("application DNS route migration configuration invalid")
	}
	if err := projectCustomDomainDNSWithDomains(&projection, business.Domains, source.apps, domainsConfig); err != nil {
		return platformIntentProjectionResponse{}, errors.New("managed custom-domain DNS projection invalid")
	}
	if err := projectAppMailDNS(&projection, business, domainsConfig.AppBaseDomain); err != nil {
		return platformIntentProjectionResponse{}, errors.New("application mail DNS policy invalid")
	}
	if err := projectSiteVerifications(&projection, business, source.apps, domainsConfig); err != nil {
		return platformIntentProjectionResponse{}, errors.New("website verification projection invalid")
	}
	if err := projectACMEChallengeIntents(&projection, business.ACMEChallenges); err != nil {
		return platformIntentProjectionResponse{}, errors.New("ACME migration configuration invalid")
	}
	if !collectRuntime {
		if dnsPolicy != nil {
			if err := projectConfigurationDNS(&projection, static.Consumers, *dnsPolicy, templates, business.HostedZones); err != nil {
				return platformIntentProjectionResponse{}, err
			}
		}
		return projection, nil
	}
	var dnsNodes []model.DNSNode
	var cellEdges []model.EdgeNode
	advance("dns_inputs")
	if static.AuthorityCellID != "" {
		cellEdges, dnsNodes, err = s.captureCellEndpoints(ctx, static)
	} else {
		dnsNodes, err = s.store.ListDNSNodes("")
	}
	if err != nil {
		return platformIntentProjectionResponse{}, errors.New("DNS consumer declarations unavailable")
	}
	if len(dnsNodes) > 0 && static.AuthorityCellID == "" {
		nodePolicies, policyErr := s.loadClusterNodePolicyStatuses(ctx, principal)
		if policyErr != nil || len(nodePolicies) == 0 {
			return platformIntentProjectionResponse{}, errors.New("authoritative DNS consumer topology unavailable")
		}
		dnsNodes = activeDNSNodesForPolicy(dnsNodes, nodePolicies)
		if len(dnsNodes) == 0 {
			return platformIntentProjectionResponse{}, errors.New("authoritative DNS consumer topology is empty")
		}
	}
	if dnsPolicy != nil {
		if err := projectPinnedDNSInputs(&projection, static.Consumers, *dnsPolicy, templates, dnsNodes, business.HostedZones, time.Now().UTC()); err != nil {
			return platformIntentProjectionResponse{}, err
		}
	} else {
		var dnsZones map[string][]string
		var dnsClientRules map[string][]platformconfig.DNSClientRule
		var dnsAuthorities map[string]platformconfig.DNSAuthorityPolicy
		if len(dnsNodes) > 0 {
			dnsZones, dnsClientRules, dnsAuthorities, err = s.captureDNSConsumerConfiguration(ctx, business.HostedZones)
			if err != nil {
				return platformIntentProjectionResponse{}, errors.New("DNS workload zone declarations unavailable")
			}
		}
		if err := projectDNSConsumerDeclarations(&projection, dnsNodes, dnsZones, domainsConfig.DefaultDNSTTL, time.Now().UTC()); err != nil {
			return platformIntentProjectionResponse{}, errors.New("DNS consumer declaration ownership invalid")
		}
		if err := projectDNSAuthorityPolicies(&projection, dnsAuthorities); err != nil {
			return platformIntentProjectionResponse{}, errors.New("DNS authority declarations invalid")
		}
		if err := projectDNSClientPolicies(&projection, dnsClientRules); err != nil {
			return platformIntentProjectionResponse{}, errors.New("DNS client policy declaration invalid")
		}
	}
	advance("dns_readiness")
	if len(dnsNodes) > 0 {
		edges := cellEdges
		if static.AuthorityCellID == "" {
			var edgeErr error
			edges, _, edgeErr = s.store.ListEdgeNodes("")
			if edgeErr != nil {
				return platformIntentProjectionResponse{}, errors.New("DNS readiness edge topology unavailable")
			}
			nodePolicies, policyErr := s.loadClusterNodePolicyStatuses(ctx, principal)
			if policyErr != nil || len(nodePolicies) == 0 {
				return platformIntentProjectionResponse{}, errors.New("DNS readiness authoritative topology unavailable")
			}
			edges = activeEdgeNodesForPolicy(edges, nodePolicies)
		}
		var deferred []platformproducer.OfflineEdge
		if len(producerPolicies) != 0 {
			deferred, err = s.deferredHostedRecoveries(producerPolicies[0], static, dnsPolicy)
			if err != nil {
				return platformIntentProjectionResponse{}, fmt.Errorf("hosted recovery handoff: %w", err)
			}
		}
		if err := s.projectDNSReadinessWithRecoveryChecked(ctx, &projection, edges, time.Now().UTC(), dnsPolicy, deferred, s.store.RetiredPlatformConsumerTargets); err != nil {
			return platformIntentProjectionResponse{}, fmt.Errorf("DNS readiness topology invalid: %w", err)
		}
	}
	advance("dns_queries")
	if len(dnsNodes) > 0 && dnsPolicy != nil && dnsPolicy.DNSQueryPolicy != nil {
		if err := s.captureDirectDNSQueriesWithNodes(ctx, &projection, *dnsPolicy.DNSQueryPolicy, cellEdges); err != nil {
			return platformIntentProjectionResponse{}, err
		}
	} else if len(dnsNodes) > 0 {
		if err := s.projectDNSQueryRules(&projection, dnsNodes); err != nil {
			return platformIntentProjectionResponse{}, fmt.Errorf("signed DNS query migration input unavailable: %w", err)
		}
	}
	advance("dns_flatten")
	resolver := hosteddns.NewResolver()
	if err := projectAppStaticEdgeDNS(&projection, business, domainsConfig.AppBaseDomain); err != nil {
		return platformIntentProjectionResponse{}, err
	}
	captureDNSFlattenFacts(ctx, &projection, resolver.Resolve)
	advance("placements")
	s.capturePlatformPlacements(ctx, &projection)
	issues := projection.Issues[:0]
	for _, issue := range projection.Issues {
		if issue.Code != "transaction_snapshot_not_frozen" {
			issues = append(issues, issue)
		}
	}
	projection.Issues = issues
	if err := ctx.Err(); err != nil {
		return platformIntentProjectionResponse{}, err
	}
	return projection, nil
}

// Only the captured data is visible through this adapter. The compiler-side
// projection cannot accidentally read a newer business row between methods.
type routeBusinessSource struct{ store.RouteBusinessSnapshot }

func (source routeBusinessSource) EdgeRoutePolicyTime() (time.Time, error) {
	return source.CapturedAt, nil
}
func (source routeBusinessSource) ListAppsMetadata(tenant string, admin bool) ([]model.App, error) {
	if !admin || tenant != "" {
		return nil, store.ErrInvalidInput
	}
	return source.Apps, nil
}
func (source routeBusinessSource) ListVerifiedAppDomains() ([]model.AppDomain, error) {
	return source.Domains, nil
}
func (source routeBusinessSource) ListProjectRouteTables(tenant string, admin bool) ([]model.ProjectRouteTable, error) {
	if !admin || tenant != "" {
		return nil, store.ErrInvalidInput
	}
	return source.RouteTables, nil
}
func (source routeBusinessSource) ListRuntimes(tenant string, admin bool) ([]model.Runtime, error) {
	if !admin || tenant != "" {
		return nil, store.ErrInvalidInput
	}
	return source.Runtimes, nil
}
func (source routeBusinessSource) ListEdgeRoutePolicies() ([]model.EdgeRoutePolicy, error) {
	return source.RoutePolicies, nil
}
func (source routeBusinessSource) ListAppTrafficPolicies(tenant string, admin bool) ([]model.AppTrafficPolicy, error) {
	if !admin || tenant != "" {
		return nil, store.ErrInvalidInput
	}
	return source.TrafficPolicies, nil
}
func (source routeBusinessSource) ListAppReleases(filter model.AppReleaseFilter) ([]model.AppRelease, error) {
	if !filter.PlatformAdmin || filter.TenantID != "" || filter.AppID != "" || filter.Role != "" {
		return nil, store.ErrInvalidInput
	}
	releases := make([]model.AppRelease, 0, len(source.Releases))
	for _, release := range source.Releases {
		if !filter.IncludeRetired && release.Role == model.AppReleaseRoleRetired {
			continue
		}
		if filter.ActiveOnly {
			switch release.Role {
			case model.AppReleaseRoleStable, model.AppReleaseRoleCandidate, model.AppReleaseRolePrevious:
			default:
				continue
			}
			switch release.Status {
			case model.AppReleaseStatusReady, model.AppReleaseStatusServing, model.AppReleaseStatusDraining:
			default:
				continue
			}
		}
		releases = append(releases, release)
	}
	return releases, nil
}

// This diagnostic does not turn runtime-selected targets into desired intent.
// Unsupported migration semantics are explicit issues until a complete
// business/constraint/fact snapshot can be frozen and compared.
func projectBusinessRouteDraft(snapshot model.EdgeRouteIntentSnapshot, apps, observed map[string]model.App, platformRoutes []model.PlatformRoute, routePolicies []model.EdgeRoutePolicy, trafficPolicies []model.AppTrafficPolicy, releases []model.AppRelease, hostedZones []model.HostedZone, dnsRecords []model.DNSRecord, staticRecords []model.EdgeDNSRecord) (platformIntentProjectionResponse, error) {
	return projectBusinessRouteDraftWithPolicy(snapshot, apps, observed, platformRoutes, routePolicies, trafficPolicies, releases, hostedZones, dnsRecords, staticRecords, nil)
}

func projectBusinessRouteDraftWithPolicy(snapshot model.EdgeRouteIntentSnapshot, apps, observed map[string]model.App, platformRoutes []model.PlatformRoute, routePolicies []model.EdgeRoutePolicy, trafficPolicies []model.AppTrafficPolicy, releases []model.AppRelease, hostedZones []model.HostedZone, dnsRecords []model.DNSRecord, staticRecords []model.EdgeDNSRecord, defaults *platformconfig.PolicySnapshot, domains ...model.AppDomain) (platformIntentProjectionResponse, error) {
	result := platformIntentProjectionResponse{SourceGeneration: snapshot.Generation, CapturedAt: snapshot.GeneratedAt,
		Issues:               []platformProjectionIssue{{Code: "transaction_snapshot_not_frozen"}, {Code: "dns_output_equivalence_not_verified"}, {Code: "dns_acme_not_projected"}},
		OmittedRuntimeFields: []string{"selected_edge_group", "decision_id", "exclusion_evidence"},
	}
	addIssue := func(code string, route model.EdgeRouteIntent) {
		result.Issues = append(result.Issues, platformProjectionIssue{Code: code, Hostname: route.Hostname, PathPrefix: model.NormalizeAppRoutePathPrefix(route.PathPrefix)})
	}
	platformByHost := map[string]model.PlatformRoute{}
	for _, route := range platformRoutes {
		platformByHost[normalizeExternalAppDomain(route.Hostname)] = route
	}
	intent := platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Scope: platformconfig.GlobalScopeKey, CachePolicies: platformconfig.CloneCachePolicies(snapshot.CachePolicies)}
	facts := platformconfig.RuntimeSnapshot{CapturedAt: &result.CapturedAt}
	routeApps := map[string]bool{}
	routeHosts := map[string]bool{}
	for _, route := range snapshot.Routes {
		if route.AppID != "" {
			routeApps[route.AppID] = true
		}
		routeHosts[normalizeExternalAppDomain(route.Hostname)] = true
	}
	// Compile only policies and facts that are referenced by the frozen route
	// graph. Unrelated app release ledgers must not make a route migration
	// appear unhealthy or authorize traffic for an app absent from intent.
	referencedTrafficPolicies := make([]model.AppTrafficPolicy, 0, len(trafficPolicies))
	for _, traffic := range trafficPolicies {
		if routeApps[traffic.AppID] {
			referencedTrafficPolicies = append(referencedTrafficPolicies, traffic)
		}
	}
	referencedRoutePolicies := make([]model.EdgeRoutePolicy, 0, len(routePolicies))
	for _, policy := range routePolicies {
		if routeHosts[normalizeExternalAppDomain(policy.Hostname)] {
			referencedRoutePolicies = append(referencedRoutePolicies, policy)
		}
	}
	referencedReleases := make(map[string]bool)
	for _, traffic := range referencedTrafficPolicies {
		for _, id := range []string{traffic.StableReleaseID, traffic.CandidateReleaseID} {
			if id != "" {
				referencedReleases[id] = true
			}
		}
	}
	for _, release := range releases {
		if !referencedReleases[release.ID] {
			continue
		}
		var observedAt time.Time
		status := model.EdgeRouteStatusUnavailable
		reason := "exact healthy serving release evidence is unavailable"
		if app, ok := observed[release.AppID]; ok && app.ID == release.AppID && app.TenantID == release.TenantID &&
			appobservation.ReadyForServing(app, snapshot.GeneratedAt) &&
			app.ObservedStatus.ServingReleaseID == release.ID && release.RuntimeID != "" &&
			app.ObservedStatus.RuntimeID == release.RuntimeID && release.ResolvedImageRef != "" &&
			app.ObservedStatus.ImageRef == release.ResolvedImageRef &&
			slices.Contains(app.ObservedStatus.EvidenceSources, "app_release_traffic_policy") &&
			!app.ObservedStatus.ObservedAt.After(snapshot.GeneratedAt) {
			// Business-row UpdatedAt is never a runtime observation, even when
			// it is newer than the independently captured health evidence.
			observedAt = app.ObservedStatus.ObservedAt
			if release.Status == model.AppReleaseStatusReady || release.Status == model.AppReleaseStatusServing {
				status, reason = model.EdgeRouteStatusActive, ""
			} else {
				reason = "release lifecycle does not permit traffic"
			}
		}
		var code platformconfig.ReleaseStatusCode
		if status == model.EdgeRouteStatusUnavailable {
			code = platformconfig.ReleaseUnavailable
		}
		facts.Releases = append(facts.Releases, platformconfig.ReleaseObservation{StatusCode: code, ID: release.ID, AppID: release.AppID, TenantID: release.TenantID, ObservedAt: observedAt, Status: status, StatusReason: reason, UpstreamURL: release.UpstreamURL, RuntimeID: release.RuntimeID, DeploymentGeneration: firstNonEmpty(release.ResolvedImageRef, release.SourceRef)})
	}
	sort.Slice(facts.Releases, func(i, j int) bool { return facts.Releases[i].ID < facts.Releases[j].ID })
	for _, source := range snapshot.Routes {
		host, path := normalizeExternalAppDomain(source.Hostname), model.NormalizeAppRoutePathPrefix(source.PathPrefix)
		if host == "" {
			return result, fmt.Errorf("empty route hostname")
		}
		streaming := source.Streaming
		route := platformconfig.RouteIntent{Hostname: host, PathPrefix: path, Kind: source.RouteKind, AppID: source.AppID, TenantID: source.TenantID,
			UpstreamKind: source.UpstreamKind, UpstreamScope: source.UpstreamScope, ServicePort: source.ServicePort,
			TLSPolicy: source.TLSPolicy, RoutePolicy: source.RoutePolicy, CachePolicyID: source.CachePolicyID, CacheNamespace: source.CacheNamespace,
			DeploymentGeneration: source.DeploymentGeneration, RequestBodyPolicies: model.CloneEdgeRequestBodyPolicies(source.RequestBodyPolicies), Streaming: &streaming,
			EdgeGroupMode: model.PlatformRouteEdgeGroupModeAllHealthy,
		}
		if source.TargetGroupMode == model.EdgeRouteIntentGroupModePinnedGroup {
			route.EdgeGroupMode, route.EdgeGroupID = model.PlatformRouteEdgeGroupModePinned, source.PinnedEdgeGroupID
		} else if source.TargetGroupMode != model.EdgeRouteIntentGroupModeAllGroups {
			addIssue("unknown_group_mode", source)
		}
		if source.AppID != "" {
			app, exists := apps[source.AppID]
			if !exists || app.TenantID != source.TenantID {
				return result, fmt.Errorf("route owner is missing")
			}
			route.Enabled, route.RuntimeID = app.Spec.Replicas > 0, strings.TrimSpace(app.Spec.RuntimeID)
			route.UpstreamURL = "http://" + appproxy.ServiceHost(runtime.NamespaceForTenant(app.TenantID), runtime.RuntimeAppServiceName(app)) + ":" + strconv.Itoa(source.ServicePort)
			if source.ServicePort <= 0 {
				addIssue("desired_service_port_missing", source)
			}
			ref, err := platformconfig.OriginObservationRef(host, path, source.AppID, route.RuntimeID)
			if err != nil {
				return result, err
			}
			route.OriginRef = ref
			observation := platformconfig.OriginObservation{Ref: route.OriginRef, Status: source.OriginStatus, StatusReason: source.OriginStatusReason,
				RuntimeID: source.RuntimeID, RuntimeType: source.RuntimeType, RuntimeEdgeGroupID: source.RuntimeEdgeGroupID, RuntimeClusterNode: source.RuntimeClusterNode}
			if evidence := observed[source.AppID].ObservedStatus; evidence != nil {
				observation.ObservedAt = evidence.ObservedAt
				if !evidence.Fresh {
					addIssue("origin_observation_not_fresh", source)
				}
			}
			if observation.ObservedAt.IsZero() {
				addIssue("origin_observation_time_missing", source)
			}
			if observation.Status == "" {
				observation.Status = model.EdgeRouteStatusUnavailable
				addIssue("origin_status_missing", source)
			}
			if observation.Status == model.EdgeRouteStatusRuntimeMissing {
				observation.Status = model.EdgeRouteStatusUnavailable
			}
			if observation.Status == model.EdgeRouteStatusUnavailable {
				observation.StatusCode = model.OriginUnavailable
				if source.OriginCode == model.OriginImageMismatch {
					observation.StatusCode = source.OriginCode
				}
			}
			if route.RuntimeID == "" || route.RuntimeID != observation.RuntimeID {
				addIssue("desired_runtime_not_resolved", source)
			}
			if source.UpstreamURL != "" && source.UpstreamURL != route.UpstreamURL {
				addIssue("resolved_upstream_differs", source)
			}
			facts.Origins = append(facts.Origins, observation)
		} else {
			configured, exists := platformByHost[host]
			if !exists {
				return result, fmt.Errorf("platform route configuration missing")
			}
			route.UpstreamURL, route.Status, route.StatusReason = configured.UpstreamURL, configured.Status, configured.StatusReason
			// EdgeRouteIntent deliberately collapses region-aware to all-groups
			// for execution and has no TTL field. Restore these desired fields
			// from the pinned static input, never from that lossy projection.
			route.EdgeGroupMode, route.EdgeGroupID, route.TTL = configured.EdgeGroupMode, configured.EdgeGroupID, configured.TTL
			route.Enabled = configured.Status != model.EdgeRouteStatusDisabled
		}
		intent.Routes = append(intent.Routes, route)
	}
	intent = platformconfig.NormalizePlatformIntent(intent)
	if defaults == nil || defaults.PublicationRole != platformconfig.PublicationRoleCellRoutes {
		result.Intent.Routes = intent.Routes
		intent.DNS, result.DNSExclusions = projectBusinessDNSDraft(&result, apps, hostedZones, dnsRecords, staticRecords, domains...)
	}
	// TLS policy is desired route configuration and can be projected without
	// copying certificate readiness or other runtime facts.
	tlsByHost := make(map[string]platformconfig.TLSIntent, len(intent.Routes))
	for _, route := range intent.Routes {
		if strings.TrimSpace(route.TLSPolicy) == "" {
			continue
		}
		tlsByHost[route.Hostname] = platformconfig.TLSIntent{Hostname: route.Hostname, Policy: strings.TrimSpace(route.TLSPolicy)}
	}
	for _, tls := range tlsByHost {
		intent.TLS = append(intent.TLS, tls)
	}
	sort.Slice(intent.TLS, func(i, j int) bool { return intent.TLS[i].Hostname < intent.TLS[j].Hostname })
	generation, err := platformconfig.PlatformIntentGeneration(intent)
	if err != nil {
		return result, err
	}
	intent.Generation = generation
	if err := platformconfig.ValidatePlatformIntent(intent); err != nil {
		result.Issues = append(result.Issues, platformProjectionIssue{Code: "intent_requires_validation_repair"})
	}
	facts.IntentGeneration = generation
	sort.Slice(facts.Origins, func(i, j int) bool { return facts.Origins[i].Ref < facts.Origins[j].Ref })
	sort.Slice(result.Issues, func(i, j int) bool {
		a, b := result.Issues[i], result.Issues[j]
		return a.Code+"\x00"+a.Hostname+"\x00"+a.PathPrefix < b.Code+"\x00"+b.Hostname+"\x00"+b.PathPrefix
	})
	base := platformconfig.PolicySnapshot{SchemaVersion: platformconfig.SchemaVersion, Scope: platformconfig.GlobalScopeKey, MinimumHealthyEdges: 1, MaxStaleSeconds: 86400}
	if defaults != nil {
		base = *defaults
	}
	facts.IsolateTrafficAvailability = true
	policy, err := platformconfig.ProjectPolicySnapshot(base, referencedRoutePolicies, referencedTrafficPolicies, "policy-draft")
	if err != nil {
		return result, err
	}
	if defaults == nil {
		// Legacy migration alone imports historical code defaults. A pinned source
		// must express all exceptions with explicit hostname constraints.
		constraints := map[string]bool{}
		for _, rule := range policy.RouteConstraints {
			constraints[rule.Hostname] = true
		}
		for _, route := range intent.Routes {
			if constraints[route.Hostname] {
				continue
			}
			minimum := defaultMinHealthyEdgeNodesForBinding(model.EdgeRouteBinding{RouteKind: route.Kind})
			if minimum <= policy.MinimumHealthyEdges {
				continue
			}
			policy.RouteConstraints = append(policy.RouteConstraints, platformconfig.RoutePolicyConstraint{ID: "migration-default:" + route.Hostname, Hostname: route.Hostname, AppID: route.AppID, TenantID: route.TenantID, MinHealthyEdgeNodes: minimum, RoutePolicy: route.RoutePolicy, Enabled: route.Enabled})
			constraints[route.Hostname] = true
		}
		policy.DNSRouteStateConstraints = []platformconfig.DNSRouteStateConstraint{{RecordKind: model.EdgeDNSRecordKindCustomDomainTarget, InactiveBehavior: "serve_error_page"}}
	} else {
		explicit := map[string]bool{}
		for _, rule := range policy.RouteConstraints {
			explicit[rule.Hostname] = true
		}
		hosts := map[string]bool{}
		for _, route := range intent.Routes {
			hosts[route.Hostname] = true
		}
		for _, rule := range defaults.RouteConstraints {
			if !hosts[rule.Hostname] {
				return result, fmt.Errorf("base route policy references a hostname outside the intent")
			}
			if !explicit[rule.Hostname] {
				policy.RouteConstraints = append(policy.RouteConstraints, rule)
			}
		}
	}
	policy = platformconfig.NormalizePolicySnapshot(policy)
	if err := platformconfig.ValidatePolicySnapshot(policy); err != nil {
		return result, err
	}
	policy.Generation, err = platformconfig.PolicySnapshotGeneration(policy)
	if err != nil {
		return result, err
	}
	facts.PolicyGeneration = policy.Generation
	if len(policy.TrafficConstraints) > 0 {
		// Capturing facts is not equivalent to proving the legacy serving output.
		result.Issues = append(result.Issues, platformProjectionIssue{Code: "release_target_equivalence_not_verified"})
		compiled := make([]platformconfig.CompiledRoute, len(intent.Routes))
		for i, route := range intent.Routes {
			compiled[i].RouteIntent = route
		}
		if _, err := platformconfig.ApplyTrafficPolicyConstraints(compiled, policy, facts); err != nil {
			result.Issues = append(result.Issues, platformProjectionIssue{Code: "release_observations_require_repair"})
		}
	}
	result.Intent, result.Policy, result.RuntimeSnapshot, result.RouteCount = intent, policy, facts, len(intent.Routes)
	return result, nil
}
