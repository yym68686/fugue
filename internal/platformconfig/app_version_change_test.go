package platformconfig

import (
	"errors"
	"testing"

	"fugue/internal/model"
)

func TestValidateAppVersionRouteEdit(t *testing.T) {
	const service = model.EdgeRouteUpstreamKindKubernetesService
	stable := CompiledRoute{RouteIntent: RouteIntent{
		Hostname: "example.test", PathPrefix: "/", TenantID: "tenant", AppID: "app", RuntimeID: "local",
		Enabled: true, Status: model.EdgeRouteStatusActive, RoutePolicy: model.EdgeRoutePolicyEnabled,
		UpstreamKind: service, UpstreamURL: "http://canonical:8080", ServicePort: 8080,
		CachePolicyID: "assets", CacheNamespace: "app_previous", DeploymentGeneration: "previous",
		Upstreams: []UpstreamIntent{{ReleaseID: "old", Role: model.AppReleaseRoleStable, Weight: 100,
			UpstreamKind: service, UpstreamURL: "http://old:8080", ServicePort: 8080, RuntimeID: "local", DeploymentGeneration: "old-image"}},
	}, ExcludedEdgeIDs: []string{"excluded"}}
	canary := stable
	canary.CacheNamespace, canary.DeploymentGeneration = "app_next", "next"
	canary.Upstreams = append([]UpstreamIntent(nil), stable.Upstreams...)
	canary.Upstreams[0].Weight = 80
	canary.Upstreams = append(canary.Upstreams, UpstreamIntent{ReleaseID: "new", Role: model.AppReleaseRoleCandidate, Weight: 20,
		UpstreamKind: service, UpstreamURL: "http://new:8080", ServicePort: 8080, RuntimeID: "local", DeploymentGeneration: "new-image"})
	accept := func(generation string, from, to CompiledRoute) {
		t.Helper()
		if err := ValidateAppVersionRouteEdit("tenant", "app", "local", generation, []CompiledRoute{from}, []CompiledRoute{to}); err != nil {
			t.Fatal(err)
		}
	}
	accept("next", stable, canary)
	promoted := canary
	promoted.Upstreams = []UpstreamIntent{canary.Upstreams[1]}
	promoted.Upstreams[0].Weight = 100
	accept("next", canary, promoted)
	accept("previous", promoted, stable)
	for _, tc := range []struct {
		name string
		edit func(*CompiledRoute)
	}{
		{"domain", func(r *CompiledRoute) { r.Hostname = "other.example.test" }},
		{"path", func(r *CompiledRoute) { r.PathPrefix = "/other" }},
		{"noncanonical path", func(r *CompiledRoute) { r.PathPrefix = "/same/.." }},
		{"foreign owner", func(r *CompiledRoute) { r.AppID = "other" }},
		{"foreign tenant", func(r *CompiledRoute) { r.TenantID = "other" }},
		{"disabled route", func(r *CompiledRoute) { r.Enabled = false }},
		{"TLS", func(r *CompiledRoute) { r.TLSPolicy = "changed" }},
		{"cache policy", func(r *CompiledRoute) { r.CachePolicyID = "other" }},
		{"cache namespace not derived", func(r *CompiledRoute) { r.CacheNamespace = "foreign_next" }},
		{"wrong deploy generation", func(r *CompiledRoute) { r.DeploymentGeneration = "wrong" }},
		{"placement", func(r *CompiledRoute) { r.ExcludedEdgeIDs = []string{"other"} }},
		{"fallback origin", func(r *CompiledRoute) { r.UpstreamURL = "http://other:8080" }},
		{"remote upstream", func(r *CompiledRoute) { r.Upstreams[1].RuntimeID = "remote" }},
		{"different upstream scope", func(r *CompiledRoute) { r.Upstreams[1].UpstreamScope = model.EdgeRouteUpstreamScopeMesh }},
		{"different upstream port", func(r *CompiledRoute) { r.Upstreams[1].ServicePort = 9090 }},
		{"wrong weights", func(r *CompiledRoute) { r.Upstreams[1].Weight = 21 }},
		{"missing release ID", func(r *CompiledRoute) { r.Upstreams[1].ReleaseID = "" }},
		{"missing workload generation", func(r *CompiledRoute) { r.Upstreams[1].DeploymentGeneration = "" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			route := canary
			route.Upstreams = append([]UpstreamIntent(nil), canary.Upstreams...)
			tc.edit(&route)
			if err := ValidateAppVersionRouteEdit("tenant", "app", "local", "next", []CompiledRoute{stable}, []CompiledRoute{route}); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
				t.Fatalf("unexpected result %v", err)
			}
		})
	}
	second := stable
	second.PathPrefix = "/api"
	if err := ValidateAppVersionRouteEdit("tenant", "app", "local", "next", []CompiledRoute{stable, second}, []CompiledRoute{canary, canary}); !errors.Is(err, ErrAppVersionChangeNotIsolated) {
		t.Fatalf("duplicate paths omitted one route: %v", err)
	}
}
