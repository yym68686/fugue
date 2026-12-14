package api

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformsafety"
	"fugue/internal/routeartifact"
	"fugue/internal/store"
)

var errDiscoveryRoutesUnavailable = errors.New("verified discovery platform routes unavailable; retain current discovery")

// Public bootstrap metadata may summarize only the static platform entry names
// explicitly pinned to the verified traffic baseline. The full traffic graph
// also contains tenant routes and cannot be exposed as this summary.
func (s *Server) publishedDiscoveryPlatformRoutes(ctx context.Context) ([]model.PlatformRoute, error) {
	if ctx == nil {
		return nil, errDiscoveryRoutesUnavailable
	}
	lkg, err := s.store.GetPlatformLKGContext(ctx, model.PlatformArtifactKindReleaseSet, "global")
	if err != nil {
		return nil, errDiscoveryRoutesUnavailable
	}
	return s.discoveryRoutesForSelection(ctx, lkg)
}

func (s *Server) discoveryRoutesForSelection(ctx context.Context, lkg *model.PlatformLKGSnapshot) ([]model.PlatformRoute, error) {
	if lkg == nil {
		if s.store.CheckPlatformInputRead(ctx, []store.PlatformInputReadSelection{{LKGKind: model.PlatformArtifactKindReleaseSet, LKGScope: "global"}}) != nil {
			return nil, errDiscoveryRoutesUnavailable
		}
		return []model.PlatformRoute{}, nil
	}
	// A rollback can verify the same artifact under a new release. Discard the
	// entire projection on that race, including the request-local reader.
	for attempt := 0; attempt < 2; attempt++ {
		routes, err := s.discoveryStaticRoutes(ctx, *lkg)
		if err != nil || ctx.Err() != nil {
			return nil, errDiscoveryRoutesUnavailable
		}
		selection := store.PlatformInputReadSelection{LKGKind: model.PlatformArtifactKindReleaseSet, LKGScope: "global", LKG: lkg}
		failure, readErr := s.store.CheckPlatformInputReadObserved(ctx, []store.PlatformInputReadSelection{selection})
		if readErr != nil && !discoverySelectionConflict(failure) {
			return nil, errDiscoveryRoutesUnavailable
		}
		current, err := s.store.GetPlatformLKGContext(ctx, selection.LKGKind, selection.LKGScope)
		if err != nil || current == nil || ctx.Err() != nil {
			return nil, errDiscoveryRoutesUnavailable
		}
		if current.VerifiedByReleaseID != lkg.VerifiedByReleaseID && attempt == 0 {
			s.operationObservations().Observe("discovery-selection-retry", 0)
			lkg = current
			continue
		}
		if readErr != nil || !reflect.DeepEqual(current, lkg) || !current.ExpiresAt.After(time.Now()) {
			return nil, errDiscoveryRoutesUnavailable
		}
		if attempt > 0 {
			s.operationObservations().Observe("discovery-selection-recovered", 0)
		}
		return routes, nil
	}
	return nil, errDiscoveryRoutesUnavailable
}

// The store also wraps database and pin failures in ErrConflict. Only a
// selector conflict can warrant checking for a different verified release.
func discoverySelectionConflict(f store.PlatformInputReadFailure) bool {
	if f.ErrorClass != "conflict" {
		return false
	}
	if f.Phase == "prepare" {
		return f.Check == "read_roots"
	}
	return f.Phase == "admission" && f.Check == "dependency_changed" && f.Relation == "fugue_platform_lkg_snapshots"
}

func (s *Server) discoveryStaticRoutes(ctx context.Context, lkg model.PlatformLKGSnapshot) ([]model.PlatformRoute, error) {
	read := newConsumerArtifactReader(func(id string) (model.PlatformArtifact, error) {
		return s.store.GetPlatformArtifactReadOnlyContext(ctx, id)
	})
	parent, err := read(lkg.ArtifactID)
	if err != nil || parent.ArtifactKind != model.PlatformArtifactKindReleaseSet || parent.ScopeKey != "global" || parent.Status != model.PlatformArtifactStatusValidated || !platformsafety.EvaluatePlatformLKGSnapshot(lkg, parent, s.bundleKeyring(), time.Now().UTC()).Pass || !validateReleaseSetReferences(parent, read).Pass {
		return nil, errDiscoveryRoutesUnavailable
	}
	var child model.PlatformArtifact
	for _, kind := range []string{model.PlatformArtifactKindEdgeRouteBundle, model.PlatformArtifactKindDNSAnswerBundle, model.PlatformArtifactKindCaddyRouteConfig} {
		member, err := consumerAssignmentChild(parent, kind, read)
		if err != nil || member.ScopeKey != parent.ScopeKey || !platformsafety.EvaluateArtifactIntegrity(member, s.bundleKeyring()).Pass || !reflect.DeepEqual(platformconfig.LineageFromArtifact(parent), platformconfig.LineageFromArtifact(member)) {
			return nil, errDiscoveryRoutesUnavailable
		}
		if kind == model.PlatformArtifactKindEdgeRouteBundle {
			child = member
		}
	}
	staticID, digest := parent.Metadata[platformproducer.StaticIntentIDMetadata], parent.Metadata[platformproducer.StaticIntentDigestMetadata]
	if staticID == "" || !platformproducer.ValidDigest(digest) {
		return nil, errDiscoveryRoutesUnavailable
	}
	base, err := s.loadStaticPlatformIntentContext(ctx, staticID, digest)
	if err != nil {
		return nil, errDiscoveryRoutesUnavailable
	}
	return discoveryPlatformRouteSummary(child, base.Routes)
}

func discoveryPlatformRouteSummary(child model.PlatformArtifact, declared []model.PlatformRoute) ([]model.PlatformRoute, error) {
	// Reuse the executor's typed route validation before narrowing the public
	// view. Decode compiled fields to retain their original group mode and TTL.
	if _, err := routeartifact.Project(child); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(child.Content["routes"])
	if err != nil {
		return nil, err
	}
	var routes []platformconfig.CompiledRoute
	if err = json.Unmarshal(raw, &routes); err != nil {
		return nil, err
	}
	allowed := map[string]bool{}
	for _, r := range declared {
		allowed[r.Hostname] = true
	}
	out := []model.PlatformRoute{}
	for _, r := range routes {
		if !allowed[r.Hostname] || model.NormalizeAppRoutePathPrefix(r.PathPrefix) != "/" {
			continue
		}
		// An explicit business binding can own a former platform entry. Such
		// ownership never grants the anonymous bootstrap endpoint its origin.
		if r.AppID != "" || r.TenantID != "" || r.RuntimeID != "" || r.OriginRef != "" {
			continue
		}
		if len(r.Upstreams) > 0 {
			return nil, errors.New("static platform entry cannot summarize weighted targets")
		}
		status := r.Status
		if !r.Enabled {
			status = model.EdgeRouteStatusDisabled
		} else if status == "" {
			status = model.EdgeRouteStatusActive
		}
		out = append(out, model.PlatformRoute{Hostname: r.Hostname, Kind: r.Kind, UpstreamKind: r.UpstreamKind, UpstreamScope: r.UpstreamScope, UpstreamURL: r.UpstreamURL, TLSPolicy: r.TLSPolicy, RoutePolicy: r.RoutePolicy, EdgeGroupMode: r.EdgeGroupMode, EdgeGroupID: r.EdgeGroupID, Status: status, StatusReason: r.StatusReason, TTL: r.TTL})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Hostname < out[j].Hostname })
	return out, nil
}
