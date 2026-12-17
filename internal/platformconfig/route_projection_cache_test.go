package platformconfig

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"reflect"
	"testing"
	"time"
)

func TestProjectRouteArtifactCacheOwnsResultAndRevalidatesMutation(t *testing.T) {
	compiled := testkit.Must(Compile(CompileRequest{Intent: PlatformIntent{Generation: "intent-cache-test", Scope: "global", Routes: []RouteIntent{{Hostname: "a.example.test", UpstreamURL: "http://a:8080", Enabled: true}, {Hostname: "b.example.test", UpstreamURL: "http://b:8080", Enabled: true}}}, Policy: PolicySnapshot{Generation: "policy-cache-test", Scope: "global"}}))(t)
	artifact := compiled.RouteArtifact
	artifact.CreatedAt = time.Date(2026, 12, 7, 1, 2, 3, 0, time.UTC)
	first := testkit.Must(ProjectRouteArtifact(artifact))(t)
	direct := testkit.Must(ProjectRouteArtifactOnce(artifact))(t)
	testkit.Require(t, direct.TLSAllowlist == nil && reflect.DeepEqual(first, direct), "direct projection changed the signed representation of the empty TLS list")
	second := testkit.Must(ProjectRouteArtifact(artifact))(t)
	testkit.Require(t, reflect.DeepEqual(first, second), "cached route projection differed from uncached result")
	// Mutating the returned snapshot must not poison the cache.
	first.Routes[0].Hostname = "mutated.example.test"
	third := testkit.Must(ProjectRouteArtifact(artifact))(t)
	testkit.Requiref(t, third.Routes[0].Hostname == "a.example.test", "caller mutation poisoned route projection cache: got %q", third.Routes[0].Hostname)
	// Mutating the input artifact body must invalidate the cache key.
	routes := artifact.Content["routes"].([]any)
	routes[0].(map[string]any)["hostname"] = "changed.example.test"
	fourth := testkit.Must(ProjectRouteArtifact(artifact))(t)
	testkit.Requiref(t, !(fourth.Routes[0].Hostname != "b.example.test" || fourth.Routes[1].Hostname != "changed.example.test"), "input mutation returned stale projection: %+v", fourth.Routes)
}

func TestRouteProjectionCacheSkipsUnsupportedContent(t *testing.T) {
	artifact := model.PlatformArtifact{Generation: "gen-unsupported", Content: map[string]any{"routes": []RouteIntent{{Hostname: "typed.example.test", UpstreamURL: "http://a:8080", Enabled: true}}}}
	if _, ok := routeProjectionCacheKey(artifact); ok {
		t.Fatal("non-JSON-native slice must not be keyed by route projection cache")
	}
}

func TestCloneRouteProjectionSeparatesOriginIdentityAndCurrentBinding(t *testing.T) {
	binding := &model.EdgeOriginServiceBinding{ServiceUID: "instance"}
	input := model.EdgeRouteIntentSnapshot{
		TrafficRelease: &model.TrafficReleaseBinding{ReleaseID: "old"},
		Routes: []model.EdgeRouteIntent{{
			Upstreams: []model.EdgeRouteUpstream{{OriginBinding: binding}},
		}},
	}
	out := CloneRouteProjection(input)
	if out.TrafficRelease != nil {
		t.Fatal("projection retained an earlier authorization")
	}
	out.Routes[0].Upstreams[0].OriginBinding.ServiceUID = "other"
	if binding.ServiceUID != "instance" {
		t.Fatal("caller mutation changed the original upstream identity")
	}
}
