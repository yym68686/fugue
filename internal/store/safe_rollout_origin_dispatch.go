package store

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/originbinding"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
	"fugue/internal/routeproof"
)

// ExpectedSafeRolloutOriginDispatch resolves the selected VIP from the
// verified route artifact, not from the Workers whose dispatch we are proving.
// A compatible bundle without a binding has no authority to retire old Pods.
func (s *Store) ExpectedSafeRolloutOriginDispatch(ctx context.Context, group string, app model.App, release model.AppRelease, digest string, now time.Time) (string, error) {
	const kind, channel = model.PlatformArtifactKindReleaseSet, model.PlatformArtifactReleaseChannelFull
	if group == "" {
		return "", fmt.Errorf("origin VIP route observer has no authority group")
	}
	scope := platformcontrol.ConsumerScopeKey(group)
	read := func(id string) (model.PlatformArtifact, error) { return s.GetPlatformArtifactContext(ctx, id) }
	parent, publication, found, err := s.GetActivePlatformArtifactWithReaderContext(ctx, kind, scope, channel, read)
	if err != nil || !found || publication.VerificationState != model.PlatformArtifactVerificationStateVerified || publication.Status != model.PlatformArtifactReleaseStatusActive || publication.FencingToken <= 0 {
		return "", err
	}
	lkg, err := s.GetPlatformLKGContext(ctx, kind, scope)
	if err != nil || lkg == nil || lkg.ArtifactID != parent.ID || lkg.VerifiedByReleaseID != publication.ID {
		return "", err
	}
	if !platformsafety.EvaluatePlatformLKGSnapshot(*lkg, parent, s.platformArtifactSigningKeyring(), now).Pass || !originDispatchPublicationOwnsGroup(parent, group) {
		return "", nil
	}
	grayParent, gray, grayFound, err := s.GetActivePlatformArtifactWithReaderContext(ctx, kind, scope, model.PlatformArtifactReleaseChannelGray, read)
	if err != nil {
		return "", err
	}
	if grayFound && gray.ReleasedAt.After(publication.ReleasedAt) {
		if !originDispatchPublicationOwnsGroup(grayParent, group) || s.VerifyPlatformArtifactIntegrity(grayParent) != nil {
			return "", nil
		}
		groups, err := platformconfig.ResolveTrafficCanary(grayParent, gray.CanaryRuleRef)
		if err != nil || platformconfig.TrafficCanaryContains(groups, group) {
			return "", nil
		}
	}
	routeID, err := safeRolloutRouteMember(parent.Content)
	if err != nil {
		return "", err
	}
	routes, err := read(routeID)
	if err != nil {
		return "", err
	}
	if routes.ID != routeID || routes.ArtifactKind != model.PlatformArtifactKindEdgeRouteBundle || routes.ScopeKey != scope ||
		routes.Status != model.PlatformArtifactStatusValidated || routes.Metadata["release_set_generation"] != parent.Generation ||
		platformconfig.LineageFromArtifact(routes) != platformconfig.LineageFromArtifact(parent) || s.VerifyPlatformArtifactIntegrity(routes) != nil {
		return "", fmt.Errorf("verified origin VIP route artifact identity differs")
	}
	return expectedSafeRolloutOriginInRoutes(routes.Content["routes"], app, release, digest, now)
}

func originDispatchPublicationOwnsGroup(parent model.PlatformArtifact, group string) bool {
	if parent.ScopeKey != platformcontrol.ConsumerScopeKey(group) {
		return false
	}
	topology, err := platformconfig.TrafficConsumersFromRelease(parent)
	if err != nil {
		return false
	}
	if cell := platformcontrol.ConsumerAuthorityID(group); cell != "" {
		return topology != nil && topology.AuthorityCellID == cell && topology.PublicationRole != platformconfig.PublicationRoleCellDNS
	}
	return topology == nil
}

func safeRolloutRouteMember(content map[string]any) (string, error) {
	ids, idsOK := content["artifact_ids"].([]any)
	kinds, kindsOK := content["artifact_kinds"].([]any)
	if !idsOK || !kindsOK || len(ids) != len(kinds) {
		return "", fmt.Errorf("verified origin VIP publication members are invalid")
	}
	var result string
	for i, rawKind := range kinds {
		if rawKind == model.PlatformArtifactKindEdgeRouteBundle {
			id, ok := ids[i].(string)
			if !ok || id == "" || result != "" {
				return "", fmt.Errorf("verified origin VIP publication route member is ambiguous")
			}
			result = id
		}
	}
	if result == "" {
		return "", fmt.Errorf("verified origin VIP publication route member is missing")
	}
	return result, nil
}

func expectedSafeRolloutOriginInRoutes(value any, app model.App, release model.AppRelease, digest string, now time.Time) (string, error) {
	rows, ok := value.([]any)
	if !ok || len(rows) > 10000 {
		return "", fmt.Errorf("verified origin VIP routes are invalid or exceed bounds")
	}
	if app.Route == nil || digest == "" || release.TenantID != app.TenantID || release.AppID != app.ID {
		return "", fmt.Errorf("verified origin VIP release target is invalid")
	}
	normalizeHost := func(host string) string { return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".") }
	wantHost, wantPath := normalizeHost(app.Route.Hostname), model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix)
	var row map[string]any
	for _, raw := range rows {
		candidate, ok := raw.(map[string]any)
		if !ok {
			return "", fmt.Errorf("verified origin VIP route is invalid")
		}
		host, _ := candidate["hostname"].(string)
		path, _ := candidate["path_prefix"].(string)
		if normalizeHost(host) != wantHost || model.NormalizeAppRoutePathPrefix(path) != wantPath {
			continue
		}
		if row != nil {
			return "", fmt.Errorf("verified origin VIP route is ambiguous")
		}
		row = candidate
	}
	if row == nil || row["tenant_id"] != app.TenantID || row["app_id"] != app.ID {
		return "", nil
	}
	var route platformconfig.CompiledRoute
	raw, err := json.Marshal(row)
	if err != nil || json.Unmarshal(raw, &route) != nil {
		return "", fmt.Errorf("verified origin VIP route cannot be decoded")
	}
	if !route.Enabled || len(route.Upstreams) != 1 || (route.Status != "" && route.Status != model.EdgeRouteStatusActive) ||
		(route.RoutePolicy != "" && !model.EdgeRoutePolicyAllowsTraffic(route.RoutePolicy)) {
		return "", nil
	}
	upstreams := platformconfig.ProjectUpstreamIntents(route.Upstreams)
	u := upstreams[0]
	if u.OriginBinding == nil || u.Role != model.AppReleaseRoleStable || u.Weight != 100 || u.ReleaseID != release.ID ||
		u.UpstreamURL != release.UpstreamURL || u.RuntimeID != release.RuntimeID || route.RuntimeID != release.RuntimeID {
		return "", nil
	}
	binding := model.EdgeRouteBinding{Hostname: wantHost, PathPrefix: wantPath, AppID: app.ID, TenantID: app.TenantID,
		RuntimeID: route.RuntimeID, RouteKind: route.Kind, UpstreamKind: route.UpstreamKind, UpstreamScope: route.UpstreamScope,
		UpstreamURL: u.UpstreamURL, ServicePort: route.ServicePort, Upstreams: upstreams}
	actualDigest, err := routeproof.AppTrafficDigest(binding)
	if err != nil || actualDigest != digest {
		return "", nil
	}
	if _, _, err := originbinding.Target(binding, u, u.OriginBinding.ClusterID, now); err != nil {
		return "", nil
	}
	return routeproof.OriginDispatchIdentity(binding, u), nil
}
