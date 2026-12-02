package api

import (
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

type appTrafficShadowProposal struct {
	Baseline   model.PlatformPublicationPrecondition `json:"baseline"`
	ComputedAt time.Time                             `json:"computed_at"`
	Authority  string                                `json:"authority"`
	Routes     []platformconfig.CompiledRoute        `json:"routes"`
}

type appTrafficShadowBaseline struct {
	Release   model.PlatformPublicationPrecondition
	Authority string
	Routes    []platformconfig.CompiledRoute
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
	outcome, proposal, err := s.evaluateAppTrafficShadow(workCtx, w)
	cancel()
	if errors.Is(err, store.ErrConflict) || errors.Is(err, store.ErrNotFound) {
		outcome = "superseded"
	} else if errors.Is(err, errAppTrafficShadowIneligible) {
		outcome = "ineligible"
	} else if err != nil {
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
		s.log.Printf("app traffic shadow app=%s revision=%d outcome=%s elapsed_ms=%d", w.AppID, w.Revision, outcome, time.Since(w.EnqueuedAt).Milliseconds())
	}
	return err
}

func (s *Server) evaluateAppTrafficShadow(ctx context.Context, w store.AppTrafficShadowWork) (string, json.RawMessage, error) {
	app, rt, policy, releases, err := s.store.CaptureAppTrafficShadow(ctx, w)
	if err != nil {
		return "", nil, err
	}
	if !appTrafficShadowUsesLocalRuntime(app, rt) || appUsesKnownNonHTTPRouteProtocol(app) {
		return "", nil, errAppTrafficShadowIneligible
	}
	for _, target := range appTrafficShadowReleaseTargets(policy, releases) {
		if target.RuntimeID != rt.ID {
			return "", nil, errAppTrafficShadowIneligible
		}
	}
	baseline, err := s.readAppTrafficShadowBaseline(ctx, w)
	if err != nil {
		return "", nil, err
	}
	routes := baseline.Routes
	if len(w.Proposal) != 0 {
		var p appTrafficShadowProposal
		if err := json.Unmarshal(w.Proposal, &p); err != nil {
			return "invalid", nil, nil
		}
		if p.Baseline == baseline.Release {
			return "computed", w.Proposal, nil
		}
		if p.Baseline.FencingToken >= baseline.Release.FencingToken || p.ComputedAt.IsZero() || p.Authority != baseline.Authority {
			return "baseline_changed", w.Proposal, nil
		}
		if reflect.DeepEqual(p.Routes, routes) {
			return "equivalent", w.Proposal, nil
		}
		// A successor can be an unrelated periodic refresh. Keep waiting unless
		// it actually selected the same release IDs and weights as the proposal.
		if !appTrafficTargetsEqual(p.Routes, routes) {
			return "computed", w.Proposal, nil
		}
		return "different", w.Proposal, nil
	}
	if len(routes) == 0 || len(routes) > 32 {
		return "", nil, errAppTrafficShadowIneligible
	}
	for _, r := range routes {
		if !r.Enabled || r.Status != model.EdgeRouteStatusActive || r.RuntimeID != app.Spec.RuntimeID ||
			r.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService ||
			(r.RoutePolicy != "" && !model.EdgeRoutePolicyAllowsTraffic(r.RoutePolicy)) || len(r.Upstreams) == 0 {
			return "", nil, errAppTrafficShadowIneligible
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
		payload, err := json.Marshal(appTrafficShadowProposal{Baseline: baseline.Release, ComputedAt: now, Authority: baseline.Authority, Routes: proposed})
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
	return appTrafficShadowBaseline{Release: baseline, Authority: authority, Routes: routes}, nil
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
