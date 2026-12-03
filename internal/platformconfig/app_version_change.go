package platformconfig

import (
	"errors"
	"reflect"
	"strings"

	"fugue/internal/model"
	"fugue/internal/trafficepoch"
)

var ErrAppVersionChangeNotIsolated = errors.New("application version change is not an isolated HTTP route edit")

// ValidateAppVersionRouteEdit checks only the change to compiled route rows.
// It does not authorize serving. A publisher must independently authenticate
// both the live predecessor and the current policy, target workload evidence,
// ingress dependencies, and the exact recipient set at selection time.
func ValidateAppVersionRouteEdit(tenant, app, runtime, generation string, before, after []CompiledRoute) error {
	if tenant == "" || app == "" || runtime == "" || generation == "" || generation != strings.TrimSpace(generation) ||
		len(before) == 0 || len(before) > 32 || len(before) != len(after) {
		return ErrAppVersionChangeNotIsolated
	}
	type routeKey struct{ host, path string }
	key := func(r CompiledRoute) routeKey {
		return routeKey{r.Hostname, model.NormalizeAppRoutePathPrefix(r.PathPrefix)}
	}
	valid := func(r CompiledRoute) bool {
		if !validDNSConsumerZone(r.Hostname) || (r.PathPrefix != "" && r.PathPrefix != key(r).path) ||
			r.TenantID != tenant || r.AppID != app || r.RuntimeID != runtime || !r.Enabled || r.Status != model.EdgeRouteStatusActive ||
			r.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService || (r.RoutePolicy != "" && !model.EdgeRoutePolicyAllowsTraffic(r.RoutePolicy)) ||
			len(r.Upstreams) == 0 || ValidateUpstreamIntents(r.Upstreams) != nil {
			return false
		}
		for _, u := range r.Upstreams {
			if u.ReleaseID == "" || u.DeploymentGeneration == "" || u.RuntimeID != runtime || u.Weight <= 0 ||
				u.UpstreamKind != r.UpstreamKind || u.UpstreamScope != r.UpstreamScope || u.ServicePort != r.ServicePort {
				return false
			}
		}
		return true
	}
	prior := make(map[routeKey]CompiledRoute, len(before))
	for _, r := range before {
		k := key(r)
		if _, exists := prior[k]; exists || !valid(r) {
			return ErrAppVersionChangeNotIsolated
		}
		prior[k] = r
	}
	for _, r := range after {
		k := key(r)
		old, exists := prior[k]
		if !exists || !valid(r) {
			return ErrAppVersionChangeNotIsolated
		}
		delete(prior, k)
		// Epoch and cache namespace are compiler-derived. The cache policy
		// itself and all other route semantics must remain byte-for-byte equal
		// at this layer. A new field is denied unless consciously admitted.
		epoch := trafficepoch.CompileRouteBinding(trafficepoch.RouteBindingInput{
			AppID: app, DeploymentGeneration: generation, CachePolicyID: old.CachePolicyID,
		})
		if r.DeploymentGeneration != generation || r.CacheNamespace != epoch.CacheNamespace {
			return ErrAppVersionChangeNotIsolated
		}
		old.Upstreams, old.DeploymentGeneration, old.CacheNamespace = r.Upstreams, generation, epoch.CacheNamespace
		if !reflect.DeepEqual(old, r) {
			return ErrAppVersionChangeNotIsolated
		}
	}
	return nil
}
