package store

import (
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/routeproof"
)

func TestExpectedSafeRolloutOriginInRoutes(t *testing.T) {
	now := time.Now().UTC()
	app := model.App{ID: "app", TenantID: "tenant", Route: &model.AppRoute{Hostname: "app.example.test", PathPrefix: "/api", ServicePort: 8080}}
	release := model.AppRelease{ID: "revision", AppID: app.ID, TenantID: app.TenantID, RuntimeID: "runtime", UpstreamURL: "http://app.namespace.svc.cluster.local:8080"}
	for _, name := range []string{"valid", "missing", "expired", "wrong release", "wrong tenant", "wrong runtime", "duplicate", "wrong traffic"} {
		t.Run(name, func(t *testing.T) {
			grant := &model.EdgeOriginServiceBinding{ClusterID: "cluster", TenantID: app.TenantID, AppID: app.ID, ReleaseID: release.ID, RuntimeID: release.RuntimeID, ServiceUID: "uid", ClusterIP: "10.43.1.2", Port: 8080, IssuedAt: now.Add(-time.Minute), ValidUntil: now.Add(10 * time.Minute)}
			upstream := platformconfig.UpstreamIntent{Role: model.AppReleaseRoleStable, ReleaseID: release.ID, Weight: 100, RuntimeID: release.RuntimeID, UpstreamURL: release.UpstreamURL, UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService, ServicePort: 8080, OriginBinding: grant}
			route := platformconfig.CompiledRoute{RouteIntent: platformconfig.RouteIntent{Hostname: app.Route.Hostname, PathPrefix: app.Route.PathPrefix, AppID: app.ID, TenantID: app.TenantID, RuntimeID: release.RuntimeID, Enabled: true, UpstreamKind: upstream.UpstreamKind, UpstreamScope: upstream.UpstreamScope, ServicePort: 8080, Upstreams: []platformconfig.UpstreamIntent{upstream}}}
			logical := model.EdgeRouteBinding{Hostname: app.Route.Hostname, PathPrefix: app.Route.PathPrefix, AppID: app.ID, TenantID: app.TenantID, Upstreams: platformconfig.ProjectUpstreamIntents(route.Upstreams)}
			digest, err := routeproof.AppTrafficDigest(logical)
			if err != nil {
				t.Fatal(err)
			}
			want := routeproof.OriginDispatchIdentity(logical, logical.Upstreams[0])
			switch name {
			case "missing":
				route.Upstreams[0].OriginBinding = nil
			case "expired":
				grant.ValidUntil = now
			case "wrong release":
				grant.ReleaseID = "other"
			case "wrong tenant":
				route.TenantID = "other"
			case "wrong runtime":
				grant.RuntimeID = "other"
			case "wrong traffic":
				digest = "other"
			}
			routes := []platformconfig.CompiledRoute{route}
			if name == "duplicate" {
				routes = append(routes, route)
			}
			raw, err := json.Marshal(routes)
			if err != nil {
				t.Fatal(err)
			}
			var rows []any
			if err := json.Unmarshal(raw, &rows); err != nil {
				t.Fatal(err)
			}
			got, err := expectedSafeRolloutOriginInRoutes(rows, app, release, digest, now)
			if name == "valid" && (err != nil || got != want) || name != "valid" && got != "" {
				t.Fatalf("identity=%q, error=%v", got, err)
			}
		})
	}
}
