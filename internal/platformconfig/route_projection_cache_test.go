package platformconfig

import (
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestProjectRouteArtifactCacheOwnsResultAndRevalidatesMutation(t *testing.T) {
	compiled, err := Compile(CompileRequest{
		Intent: PlatformIntent{
			Generation: "intent-cache-test",
			Scope:      "global",
			Routes: []RouteIntent{
				{Hostname: "a.example.test", UpstreamURL: "http://a:8080", Enabled: true},
				{Hostname: "b.example.test", UpstreamURL: "http://b:8080", Enabled: true},
			},
		},
		Policy: PolicySnapshot{
			Generation: "policy-cache-test",
			Scope:      "global",
		},
	})
	mustNoErr(t, err)
	artifact := compiled.RouteArtifact
	artifact.CreatedAt = time.Date(2026, 12, 7, 1, 2, 3, 0, time.UTC)

	first, err := ProjectRouteArtifact(artifact)
	mustNoErr(t, err)
	second, err := ProjectRouteArtifact(artifact)
	mustNoErr(t, err)
	testkit.Require(t, reflect.DeepEqual(first, second), "cached route projection differed from uncached result")

	// Mutating the returned snapshot must not poison the cache.
	first.Routes[0].Hostname = "mutated.example.test"
	third, err := ProjectRouteArtifact(artifact)
	mustNoErr(t, err)
	if third.Routes[0].Hostname != "a.example.test" {
		t.Fatalf("caller mutation poisoned route projection cache: got %q", third.Routes[0].Hostname)
	}

	// Mutating the input artifact body must invalidate the cache key.
	routes := artifact.Content["routes"].([]any)
	routes[0].(map[string]any)["hostname"] = "changed.example.test"
	fourth, err := ProjectRouteArtifact(artifact)
	mustNoErr(t, err)
	testkit.Requiref(t, !(fourth.Routes[0].Hostname != "b.example.test" || fourth.Routes[1].Hostname != "changed.example.test"), "input mutation returned stale projection: %+v", fourth.Routes)
}

func TestRouteProjectionCacheSkipsUnsupportedContent(t *testing.T) {
	artifact := model.PlatformArtifact{
		Generation: "gen-unsupported",
		Content: map[string]any{
			"routes": []RouteIntent{{Hostname: "typed.example.test", UpstreamURL: "http://a:8080", Enabled: true}},
		},
	}
	if _, ok := routeProjectionCacheKey(artifact); ok {
		t.Fatal("non-JSON-native slice must not be keyed by route projection cache")
	}
}
