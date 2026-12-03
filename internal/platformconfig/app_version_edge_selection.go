package platformconfig

import (
	"encoding/json"
	"maps"
	"reflect"
	"slices"

	"fugue/internal/edgetopology"
	"fugue/internal/model"
)

// PlanAppVersionEdgeSelection recomputes grants for the affected hosts from
// immutable intent and the complete host routes, including sibling paths.
// The prior grants must match that same compiler, and only route digests may
// change. Unaffected grants are not replaced or renewed.
func PlanAppVersionEdgeSelection(intent PlatformIntent, route model.PlatformArtifact, policy PolicySnapshot,
	desired TrafficPolicyConstraint, runtime, generation string, before, after []CompiledRoute) ([]edgetopology.RouteGrant, error) {
	bad := ErrAppVersionChangeNotIsolated
	if err := ValidateAppVersionRouteEdit(desired.TenantID, desired.AppID, runtime, generation, before, after); err != nil {
		return nil, err
	}
	if policy.Scope != GlobalScopeKey || policy.PublicationRole != "" || intent.Scope != GlobalScopeKey || intent.PublicationRole != "" {
		return nil, bad
	}
	base, err := AppVersionEdgeSelectionGrants(route)
	if err != nil || len(base) != len(policy.EdgeSelectionConstraints) {
		return nil, bad
	}
	if len(base) == 0 {
		return nil, nil
	}
	nextPolicy, err := appVersionSuccessorPolicy(policy, desired)
	if err != nil {
		return nil, err
	}
	hosts := make(map[string]bool, len(before))
	for _, r := range before {
		hosts[r.Hostname] = true
	}
	oldPolicy := policy
	oldPolicy.EdgeSelectionConstraints = slices.DeleteFunc(slices.Clone(policy.EdgeSelectionConstraints), func(c EdgeSelectionConstraint) bool { return !hosts[c.Hostname] })
	if len(oldPolicy.EdgeSelectionConstraints) == 0 {
		return base, nil
	}
	nextPolicy.EdgeSelectionConstraints = oldPolicy.EdgeSelectionConstraints
	var rows []CompiledRoute
	raw, err := json.Marshal(route.Content["routes"])
	if err != nil || json.Unmarshal(raw, &rows) != nil || len(rows) > 10000 {
		return nil, bad
	}
	priorRows := slices.DeleteFunc(rows, func(r CompiledRoute) bool { return !hosts[r.Hostname] })
	nextRows := slices.Clone(priorRows)
	edits := make(map[appVersionPath]CompiledRoute, len(after))
	for _, r := range after {
		edits[appVersionPath{r.Hostname, model.NormalizeAppRoutePathPrefix(r.PathPrefix)}] = r
	}
	var matched []CompiledRoute
	for i, r := range priorRows {
		if r.TenantID != desired.TenantID || r.AppID != desired.AppID {
			continue
		}
		k := appVersionPath{r.Hostname, model.NormalizeAppRoutePathPrefix(r.PathPrefix)}
		n, ok := edits[k]
		if !ok {
			return nil, bad
		}
		delete(edits, k)
		matched = append(matched, r)
		nextRows[i] = n
	}
	if len(edits) > 0 || !slices.EqualFunc(matched, before, func(a, b CompiledRoute) bool { return reflect.DeepEqual(a, b) }) {
		return nil, bad
	}
	compile := func(rows []CompiledRoute, p PolicySnapshot) ([]edgetopology.RouteGrant, error) {
		a := model.PlatformArtifact{Content: maps.Clone(route.Content)}
		a.Content["routes"], a.Content["policy"] = rows, p
		// Ownership and TLS authorization are unchanged. A full allowlist can
		// name hosts outside this local projection, so omit it here.
		delete(a.Content, "tls_allowlist")
		projected, err := ProjectRouteArtifact(a)
		if err != nil {
			return nil, err
		}
		return CompileEdgeSelectionGrants(intent, p, rows, projected)
	}
	prior, err := compile(priorRows, oldPolicy)
	if err != nil {
		return nil, err
	}
	next, err := compile(nextRows, nextPolicy)
	if err != nil {
		return nil, err
	}
	byHost := make(map[string]int, len(base))
	for i, g := range base {
		if _, exists := byHost[g.Hostname]; exists {
			return nil, bad
		}
		byHost[g.Hostname] = i
	}
	for i, g := range prior {
		j, ok := byHost[g.Hostname]
		if !ok || !reflect.DeepEqual(base[j], g) || !sameAppVersionGrantBoundary(g, next[i]) {
			return nil, bad
		}
		base[j] = next[i]
	}
	return base, nil
}

func sameAppVersionGrantBoundary(a, b edgetopology.RouteGrant) bool {
	if len(a.RequiredRouteDigestsByCell) != len(b.RequiredRouteDigestsByCell) {
		return false
	}
	for cell, digests := range a.RequiredRouteDigestsByCell {
		if len(digests) != len(b.RequiredRouteDigestsByCell[cell]) {
			return false
		}
	}
	a.RequiredRouteDigestsByCell, b.RequiredRouteDigestsByCell = nil, nil
	return reflect.DeepEqual(a, b)
}

func AppVersionEdgeSelectionGrants(route model.PlatformArtifact) ([]edgetopology.RouteGrant, error) {
	var grants []edgetopology.RouteGrant
	if value, ok := route.Content["edge_selection_grants"]; ok {
		raw, err := json.Marshal(value)
		if err != nil || json.Unmarshal(raw, &grants) != nil || len(grants) == 0 || len(grants) > 4096 {
			return nil, ErrAppVersionChangeNotIsolated
		}
	}
	return grants, nil
}

func AppVersionEdgeSelectionDigest(grants []edgetopology.RouteGrant, routes []CompiledRoute) (string, error) {
	hosts := make(map[string]bool, len(routes))
	for _, r := range routes {
		hosts[r.Hostname] = true
	}
	var scoped []edgetopology.RouteGrant
	for _, g := range grants {
		if hosts[g.Hostname] {
			scoped = append(scoped, g)
		}
	}
	return Digest(scoped)
}
