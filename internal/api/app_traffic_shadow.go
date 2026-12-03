package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformsafety"
	"fugue/internal/routeartifact"
	"fugue/internal/store"
	"fugue/internal/trafficepoch"

	"github.com/jackc/pgx/v5"
)

const (
	appTrafficShadowLock   = "app-traffic-shadow-v1"
	appTrafficShadowPoll   = 5 * time.Second
	appTrafficShadowMaxAge = 30 * time.Minute
)

var errAppTrafficShadowIneligible = errors.New("unsupported application traffic change")

type appTrafficShadowEligibilityError struct{ reason string }

func (e *appTrafficShadowEligibilityError) Error() string {
	return errAppTrafficShadowIneligible.Error() + ": " + e.reason
}
func (e *appTrafficShadowEligibilityError) Unwrap() error { return errAppTrafficShadowIneligible }
func appTrafficShadowIneligible(reason string) error {
	return &appTrafficShadowEligibilityError{reason: reason}
}

func earlierAppTrafficTime(a, b time.Time) time.Time {
	if b.Before(a) {
		return b
	}
	return a
}

type appTrafficShadowProposal struct {
	Baseline   model.PlatformPublicationPrecondition `json:"baseline"`
	ComputedAt time.Time                             `json:"computed_at"`
	Authority  string                                `json:"authority"`
	Readiness  string                                `json:"readiness_digest"`
	Selection  string                                `json:"edge_selection_digest"`
	Routes     []platformconfig.CompiledRoute        `json:"routes"`
	Plan       *model.PlatformArtifact               `json:"signed_plan,omitempty"`
}

func decodeAppTrafficShadowProposal(raw json.RawMessage) (appTrafficShadowProposal, error) {
	var p appTrafficShadowProposal
	if !json.Valid(raw) {
		return p, errors.New("invalid shadow proposal JSON")
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	// The embedded signed artifact stores its content in map[string]any. A
	// JSONB round trip must not round an exact revision through float64.
	d.UseNumber()
	err := d.Decode(&p)
	return p, err
}

type appTrafficShadowBaseline struct {
	Release             model.PlatformPublicationPrecondition
	Authority           string
	Routes              []platformconfig.CompiledRoute
	DNS                 platformconfig.DNSArtifactPayload
	Route               model.PlatformArtifact
	DNSArtifact, Parent model.PlatformArtifact
	Full                model.PlatformArtifactRelease
	LKG                 model.PlatformLKGSnapshot
}

// The worker has no serving write port. It exercises the application-local
// inputs while the existing producer supplies independently verified outputs.
func (s *Server) StartBackgroundAppTrafficShadow(ctx context.Context, databaseURL string) {
	if databaseURL == "" {
		return
	}
	for ctx.Err() == nil {
		_, err := s.store.WithAdvisoryLock(ctx, appTrafficShadowLock, func() error {
			s.runAppTrafficShadow(ctx, databaseURL)
			return nil
		})
		if err != nil && ctx.Err() == nil {
			s.log.Printf("app traffic shadow worker lock unavailable")
		}
		if !waitAppTrafficShadow(ctx, appTrafficShadowPoll) {
			return
		}
	}
}

// The platform producer wait has a 30-second floor. The queue's fallback
// and leadership retries must not inherit that unrelated cadence.
func waitAppTrafficShadow(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func (s *Server) runAppTrafficShadow(ctx context.Context, databaseURL string) {
	var conn *pgx.Conn
	defer func() {
		if conn != nil {
			closeCtx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			_ = conn.Close(closeCtx)
		}
	}()
	queueAvailable := false
	for ctx.Err() == nil {
		if conn == nil {
			listenCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			conn, _ = pgx.Connect(listenCtx, databaseURL)
			if conn != nil {
				if _, err := conn.Exec(listenCtx, "LISTEN fugue_app_traffic_shadow"); err != nil {
					_ = conn.Close(listenCtx)
					conn = nil
				}
			}
			cancel()
		}
		for i := 0; i < 8 && ctx.Err() == nil; i++ {
			workCtx, cancel := context.WithTimeout(ctx, 12*time.Second)
			w, err := s.store.NextAppTrafficShadow(workCtx)
			if err == nil || errors.Is(err, store.ErrNotFound) {
				if !queueAvailable {
					s.log.Printf("app traffic shadow worker active")
				}
				queueAvailable = true
			} else if queueAvailable && ctx.Err() == nil {
				s.log.Printf("app traffic shadow queue temporarily unavailable")
				queueAvailable = false
			}
			if err == nil {
				err = s.processAppTrafficShadow(workCtx, w)
				if err != nil && ctx.Err() == nil {
					s.log.Printf("app traffic shadow result temporarily unavailable")
				}
			}
			cancel()
			if err != nil {
				break
			}
		}
		if conn == nil {
			waitAppTrafficShadow(ctx, appTrafficShadowPoll)
			continue
		}
		waitCtx, cancel := context.WithTimeout(ctx, appTrafficShadowPoll)
		_, err := conn.WaitForNotification(waitCtx)
		cancel()
		if conn.IsClosed() || (err != nil && !errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil) {
			closeCtx, cancel := context.WithTimeout(ctx, time.Second)
			_ = conn.Close(closeCtx)
			cancel()
			conn = nil
		}
	}
}

func (s *Server) processAppTrafficShadow(ctx context.Context, w store.AppTrafficShadowWork) error {
	workCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	outcome, proposal, evalErr := s.evaluateAppTrafficShadow(workCtx, w)
	cancel()
	if errors.Is(evalErr, store.ErrConflict) || errors.Is(evalErr, store.ErrNotFound) {
		outcome = "superseded"
	} else if errors.Is(evalErr, errAppTrafficShadowIneligible) {
		outcome = "ineligible"
	} else if evalErr != nil {
		outcome, proposal = "pending", w.Proposal
		if len(proposal) != 0 {
			outcome = "computed"
		}
	}
	if (outcome == "pending" || outcome == "computed") && time.Since(w.EnqueuedAt) >= appTrafficShadowMaxAge {
		outcome = "expired"
	}
	next := time.Now().UTC().Add(time.Duration(5<<min(w.Attempts, 3)) * time.Second)
	saved, err := s.store.RecordAppTrafficShadow(ctx, w, outcome, proposal, next)
	if saved && (outcome != "pending" && (outcome != "computed" || len(w.Proposal) == 0)) {
		reason := "none"
		var eligibility *appTrafficShadowEligibilityError
		if errors.As(evalErr, &eligibility) {
			reason = eligibility.reason
		}
		// Enqueue time comes from PostgreSQL and observation time comes from
		// the API host. Small clock skew must not produce negative latency.
		s.log.Printf("app traffic shadow app=%s revision=%d outcome=%s reason=%s elapsed_ms=%d", w.AppID, w.Revision, outcome, reason, max(0, time.Since(w.EnqueuedAt).Milliseconds()))
	}
	return err
}

func (s *Server) evaluateAppTrafficShadow(ctx context.Context, w store.AppTrafficShadowWork) (string, json.RawMessage, error) {
	app, rt, policy, releases, err := s.store.CaptureAppTrafficShadow(ctx, w)
	if err != nil {
		return "", nil, err
	}
	if !appTrafficShadowUsesLocalRuntime(app, rt) {
		return "", nil, appTrafficShadowIneligible("runtime")
	}
	if appUsesKnownNonHTTPRouteProtocol(app) {
		return "", nil, appTrafficShadowIneligible("non_http")
	}
	for _, target := range appTrafficShadowReleaseTargets(policy, releases) {
		if target.RuntimeID != rt.ID {
			return "", nil, appTrafficShadowIneligible("release_placement")
		}
	}
	baseline, err := s.readAppTrafficShadowBaseline(ctx, w)
	if err != nil {
		return "", nil, err
	}
	routes := baseline.Routes
	if len(w.Proposal) != 0 {
		p, err := decodeAppTrafficShadowProposal(w.Proposal)
		if err != nil {
			return "invalid", nil, nil
		}
		if p.Readiness != "" && p.Selection != "" {
			if p.Baseline == baseline.Release {
				return "computed", w.Proposal, nil
			}
			if p.Baseline.FencingToken >= baseline.Release.FencingToken || p.ComputedAt.IsZero() || p.Authority != baseline.Authority {
				return "baseline_changed", w.Proposal, nil
			}
			if reflect.DeepEqual(p.Routes, routes) {
				digest, err := platformconfig.AppVersionReadinessDigest(baseline.DNS.ReadinessPlan, routes)
				if err != nil {
					return "", nil, err
				}
				grants, err := platformconfig.AppVersionEdgeSelectionGrants(baseline.Route)
				if err != nil {
					return "", nil, err
				}
				selection, err := platformconfig.AppVersionEdgeSelectionDigest(grants, routes)
				if err != nil {
					return "", nil, err
				}
				if digest == p.Readiness && selection == p.Selection {
					return "equivalent", w.Proposal, nil
				}
				return "different", w.Proposal, nil
			}
			// A successor can be an unrelated periodic refresh. Keep waiting
			// unless it selected the proposed release IDs and weights.
			if !appTrafficTargetsEqual(p.Routes, routes) {
				return "computed", w.Proposal, nil
			}
			return "different", w.Proposal, nil
		}
		// Proposals from before paired ingress proof cannot establish equivalence.
		// Recompute from the current authenticated baseline instead.
	}
	if len(routes) == 0 || len(routes) > 32 {
		return "", nil, appTrafficShadowIneligible("route_count")
	}
	for _, r := range routes {
		if !r.Enabled || r.Status != model.EdgeRouteStatusActive || r.RuntimeID != app.Spec.RuntimeID ||
			r.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService ||
			(r.RoutePolicy != "" && !model.EdgeRoutePolicyAllowsTraffic(r.RoutePolicy)) || len(r.Upstreams) == 0 {
			return "", nil, appTrafficShadowIneligible("route_not_version_only")
		}
	}
	facts, err := s.observeAppTrafficReleases(ctx, app, policy, releases)
	if err != nil {
		return "", nil, err
	}
	now := time.Now().UTC()
	proposed, err := calculateAppTrafficShadow(app, policy, routes, facts, now)
	if err != nil {
		return "", nil, err
	}
	if !reflect.DeepEqual(proposed, routes) {
		projected, err := platformconfig.ProjectPolicySnapshot(baseline.DNS.Policy, nil, []model.AppTrafficPolicy{policy}, "app-traffic-shadow")
		if err != nil {
			return "", nil, appTrafficShadowIneligible("policy")
		}
		dns := baseline.DNS
		intent, err := s.readAppTrafficShadowIntent(baseline.Route, dns.Lineage)
		if err != nil {
			return "", nil, err
		}
		plan, err := platformconfig.PlanAppVersionProofs(intent, baseline.Route, dns, projected.TrafficConstraints[0], rt.ID, edgeRouteDeploymentGeneration(app), routes, proposed)
		if err != nil {
			return "", nil, appTrafficShadowIneligible("paired_proof")
		}
		readiness, err := platformconfig.AppVersionReadinessDigest(plan.DNS, proposed)
		if err != nil {
			return "", nil, err
		}
		selection, err := platformconfig.AppVersionEdgeSelectionDigest(plan.Edge, proposed)
		if err != nil {
			return "", nil, err
		}
		proposal := appTrafficShadowProposal{Baseline: baseline.Release, ComputedAt: now, Authority: baseline.Authority, Readiness: readiness, Selection: selection, Routes: proposed}
		if plan.DNSDelta != nil {
			base := routeartifact.AppVersionBase{Parent: baseline.Parent, Route: baseline.Route, DNS: baseline.DNSArtifact, Release: baseline.Full, LKG: baseline.LKG, Intent: intent}
			signed, signErr := routeartifact.SignAppVersionPlan(routeartifact.AppVersionPlan{
				Parent: baseline.Release, LKGID: baseline.LKG.ID, LKGEvidence: baseline.LKG.VerificationEvidenceHash,
				RouteDigest: baseline.Route.ContentHash, DNSDigest: baseline.DNSArtifact.ContentHash,
				Revision: w.Revision, Runtime: rt.ID, Epoch: edgeRouteDeploymentGeneration(app), Policy: projected.TrafficConstraints[0],
				Routes: proposed, DNS: *plan.DNSDelta, EdgeDigest: selection,
				ObservedAt: now, ExpiresAt: earlierAppTrafficTime(now.Add(time.Minute), baseline.LKG.ExpiresAt),
			}, base, s.bundleKeyring(), time.Now().UTC())
			if signErr != nil {
				return "", nil, signErr
			}
			proposal.Plan = &signed
		}
		payload, err := json.Marshal(proposal)
		return "computed", payload, err
	}
	return "already_published", nil, nil
}

func appTrafficShadowUsesLocalRuntime(app model.App, rt model.Runtime) bool {
	if app.Spec.Replicas <= 0 || rt.ID == "" || rt.ID != app.Spec.RuntimeID || rt.Status != model.RuntimeStatusActive ||
		(app.Status.CurrentRuntimeID != "" && app.Status.CurrentRuntimeID != rt.ID) || !model.RuntimeIsInternal(rt) {
		return false
	}
	// The default runtime predates explicit connection modes; named shared
	// pools must independently identify themselves as local cluster runtimes.
	return rt.ConnectionMode == model.MachineConnectionModeCluster ||
		(rt.ID == model.DefaultManagedRuntimeID && rt.Type == model.RuntimeTypeManagedShared && rt.ConnectionMode == "")
}

func calculateAppTrafficShadow(app model.App, policy model.AppTrafficPolicy, routes []platformconfig.CompiledRoute, releases []platformconfig.ReleaseObservation, at time.Time) ([]platformconfig.CompiledRoute, error) {
	rules, err := platformconfig.ProjectPolicySnapshot(platformconfig.PolicySnapshot{
		SchemaVersion: platformconfig.SchemaVersion, Scope: platformconfig.GlobalScopeKey, MinimumHealthyEdges: 1, MaxStaleSeconds: 15,
	}, nil, []model.AppTrafficPolicy{policy}, "app-traffic-shadow")
	if err != nil {
		return nil, errAppTrafficShadowIneligible
	}
	// The comparison waits for the intended weights, even if legacy temporarily
	// falls back while a candidate is unready.
	rules.TrafficConstraints[0].UnavailableCandidate = "reject"
	subset := slices.Clone(routes)
	for i := range subset {
		r := &subset[i]
		r.Upstreams = nil
		binding := trafficepoch.CompileRouteBinding(trafficepoch.RouteBindingInput{
			AppID: app.ID, DeploymentGeneration: edgeRouteDeploymentGeneration(app), CachePolicyID: r.CachePolicyID,
		})
		r.DeploymentGeneration, r.CacheNamespace = binding.DeploymentGeneration, binding.CacheNamespace
	}
	return platformconfig.ApplyTrafficPolicyConstraints(subset, rules, platformconfig.RuntimeSnapshot{CapturedAt: &at, Releases: releases})
}

func appTrafficTargetsEqual(a, b []platformconfig.CompiledRoute) bool {
	return slices.EqualFunc(a, b, func(x, y platformconfig.CompiledRoute) bool {
		return x.Hostname == y.Hostname && x.PathPrefix == y.PathPrefix && slices.EqualFunc(x.Upstreams, y.Upstreams, func(u, v platformconfig.UpstreamIntent) bool {
			return u.ReleaseID == v.ReleaseID && u.Role == v.Role && u.Weight == v.Weight
		})
	})
}

func (s *Server) readAppTrafficShadowBaseline(ctx context.Context, w store.AppTrafficShadowWork) (appTrafficShadowBaseline, error) {
	read := func(id string) (model.PlatformArtifact, error) { return s.store.GetPlatformArtifactContext(ctx, id) }
	kind, scope := model.PlatformArtifactKindReleaseSet, platformconfig.GlobalScopeKey
	parent, release, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, kind, scope, "full", read)
	if err != nil || !found || release.VerificationState != model.PlatformArtifactVerificationStateVerified {
		return appTrafficShadowBaseline{}, errors.New("verified traffic baseline unavailable")
	}
	lkg, err := s.store.GetPlatformLKGContext(ctx, kind, scope)
	keyring := s.bundleKeyring()
	if err != nil || lkg == nil || lkg.VerifiedByReleaseID != release.ID || !platformsafety.EvaluatePlatformLKGSnapshot(*lkg, parent, keyring, time.Now().UTC()).Pass {
		return appTrafficShadowBaseline{}, errors.New("positive traffic baseline unavailable")
	}
	route, err := consumerAssignmentChild(parent, model.PlatformArtifactKindEdgeRouteBundle, read)
	if err != nil || route.ScopeKey != scope || route.Status != model.PlatformArtifactStatusValidated ||
		route.Metadata["release_set_generation"] != parent.Generation || platformconfig.LineageFromArtifact(route) != platformconfig.LineageFromArtifact(parent) ||
		!platformsafety.EvaluateArtifactIntegrity(route, keyring).Pass {
		return appTrafficShadowBaseline{}, errors.New("signed route baseline unavailable")
	}
	dnsArtifact, err := consumerAssignmentChild(parent, model.PlatformArtifactKindDNSAnswerBundle, read)
	if err != nil || dnsArtifact.ScopeKey != scope || dnsArtifact.Status != model.PlatformArtifactStatusValidated ||
		dnsArtifact.Metadata["release_set_generation"] != parent.Generation || platformconfig.LineageFromArtifact(dnsArtifact) != platformconfig.LineageFromArtifact(parent) ||
		!platformsafety.EvaluateArtifactIntegrity(dnsArtifact, keyring).Pass {
		return appTrafficShadowBaseline{}, errors.New("signed DNS baseline unavailable")
	}
	dns, err := platformconfig.DecodeDNSArtifact(dnsArtifact)
	if err != nil || dns.Policy.PublicationRole != "" || dns.PreviousTrafficPublication != nil ||
		len(dns.CellRoutePublications) != 0 || dns.CellDNSSource != nil {
		return appTrafficShadowBaseline{}, appTrafficShadowIneligible("dns_authority")
	}
	// Lineage is hashed from the typed policy, not the JSONB map (whose
	// field order differs). Decode using the same wire contract as Edge.
	var routePolicy platformconfig.PolicySnapshot
	rawPolicy, err := json.Marshal(route.Content["policy"])
	if err != nil || json.Unmarshal(rawPolicy, &routePolicy) != nil {
		return appTrafficShadowBaseline{}, errors.New("signed route policy unavailable")
	}
	routePolicyDigest, err := platformconfig.Digest(routePolicy)
	if err != nil || routePolicyDigest != dns.Lineage.PolicyDigest {
		return appTrafficShadowBaseline{}, errors.New("DNS and route baselines have different policies")
	}
	routes, authority, err := appTrafficShadowRouteScope(w, parent, route)
	if err != nil {
		return appTrafficShadowBaseline{}, err
	}
	_, current, found, err := s.store.GetActivePlatformArtifactWithReaderContext(ctx, kind, scope, "full", func(id string) (model.PlatformArtifact, error) {
		if id != parent.ID {
			return model.PlatformArtifact{}, store.ErrConflict
		}
		return parent, nil
	})
	if err != nil || !found || current.ID != release.ID || current.FencingToken != release.FencingToken ||
		current.VerificationState != model.PlatformArtifactVerificationStateVerified {
		return appTrafficShadowBaseline{}, errors.New("traffic selection changed during read")
	}
	latest, err := s.store.GetPlatformLKGContext(ctx, kind, scope)
	if err != nil || latest == nil || latest.ID != lkg.ID || latest.VerificationEvidenceHash != lkg.VerificationEvidenceHash || !lkg.ExpiresAt.After(time.Now().UTC()) {
		return appTrafficShadowBaseline{}, errors.New("traffic baseline changed during read")
	}
	baseline := model.PlatformPublicationPrecondition{ArtifactID: parent.ID, ContentHash: parent.ContentHash, ReleaseID: release.ID, FencingToken: release.FencingToken}
	return appTrafficShadowBaseline{Release: baseline, Authority: authority, Routes: routes, DNS: dns, Route: route, DNSArtifact: dnsArtifact, Parent: parent, Full: release, LKG: *lkg}, nil
}

func (s *Server) readAppTrafficShadowIntent(route model.PlatformArtifact, lineage platformconfig.Lineage) (platformconfig.PlatformIntent, error) {
	var intent platformconfig.PlatformIntent
	a, err := s.store.GetPlatformArtifactByIdentity(model.PlatformArtifactKindPlatformIntent, route.ScopeKey, lineage.IntentGeneration)
	if err != nil || a.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluateArtifactIntegrity(a, s.bundleKeyring()).Pass {
		return intent, errors.New("signed traffic intent unavailable")
	}
	raw, err := json.Marshal(a.Content)
	if err != nil || json.Unmarshal(raw, &intent) != nil || platformconfig.ValidatePlatformIntent(intent) != nil {
		return intent, errors.New("signed traffic intent invalid")
	}
	digest, err := platformconfig.Digest(intent)
	if err != nil || intent.Generation != lineage.IntentGeneration || digest != lineage.IntentDigest {
		return intent, errors.New("signed traffic intent lineage differs")
	}
	return intent, nil
}

// A version-only signal is comparable only while the signed host/path owners,
// TLS authorization, managed DNS bindings and cache policies agree.
func appTrafficShadowRouteScope(w store.AppTrafficShadowWork, parent, route model.PlatformArtifact) ([]platformconfig.CompiledRoute, string, error) {
	items, ok := route.Content["routes"].([]any)
	if !ok || len(items) > 10000 {
		return nil, "", errors.New("route baseline exceeds bounds")
	}
	hosts, cacheIDs := map[string]bool{}, map[string]bool{}
	var routes []platformconfig.CompiledRoute
	for _, item := range items {
		row, ok := item.(map[string]any)
		if !ok || row["app_id"] != w.AppID || row["tenant_id"] != w.TenantID {
			continue
		}
		var r platformconfig.CompiledRoute
		raw, err := json.Marshal(row)
		if err != nil || json.Unmarshal(raw, &r) != nil {
			return nil, "", fmt.Errorf("application route baseline invalid")
		}
		routes = append(routes, r)
		hosts[r.Hostname] = true
		if r.CachePolicyID != "" {
			cacheIDs[strings.ToLower(r.CachePolicyID)] = true
		}
	}
	type pathOwner struct{ Hostname, Path, TenantID, AppID, RouteKind string }
	var owners []pathOwner
	for _, item := range items {
		row, ok := item.(map[string]any)
		host, _ := row["hostname"].(string)
		if !ok || !hosts[host] {
			continue
		}
		path, _ := row["path_prefix"].(string)
		tenant, _ := row["tenant_id"].(string)
		app, _ := row["app_id"].(string)
		kind, _ := row["kind"].(string)
		owners = append(owners, pathOwner{host, path, tenant, app, kind})
	}
	input := map[string]any{
		"path_owners": owners, "publication_role": parent.Content["publication_role"],
		"consumer_topology": parent.Content["consumer_topology"], "traffic_rollout_cohorts": parent.Content["traffic_rollout_cohorts"],
	}
	for field, key := range map[string]string{"tls_allowlist": "hostname", "managed_host_dns_bindings": "hostname", "cache_policies": "id"} {
		value, exists := route.Content[field]
		rows, ok := value.([]any)
		if exists && (!ok || len(rows) > 10000) {
			return nil, "", fmt.Errorf("application route baseline %s invalid", field)
		}
		for _, item := range rows {
			row, ok := item.(map[string]any)
			name, _ := row[key].(string)
			if !ok || name == "" {
				return nil, "", fmt.Errorf("application route baseline %s identity invalid", field)
			}
			if key == "hostname" && hosts[name] || key == "id" && cacheIDs[strings.ToLower(name)] {
				selected, _ := input[field].([]any)
				input[field] = append(selected, row)
			}
		}
	}
	authority, err := platformconfig.Digest(input)
	return routes, authority, err
}
