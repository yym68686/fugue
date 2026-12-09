package api

import (
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestComparePlatformRouteSnapshotsReportsSemanticDrift(t *testing.T) {
	source := model.EdgeRouteIntentSnapshot{
		SchemaVersion: model.EdgeRouteIntentSchemaVersionV1,
		Generation:    "source-generation",
		Routes: []model.EdgeRouteIntent{
			{Hostname: "same.example", PathPrefix: "/", RouteKind: "platform", RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamKind: "runtime", UpstreamURL: "http://same", TLSPolicy: "platform"},
			{Hostname: "missing.example", PathPrefix: "/", RouteKind: "custom", RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamKind: "runtime", UpstreamURL: "http://missing", TLSPolicy: "custom"},
		},
	}
	artifact := model.EdgeRouteIntentSnapshot{
		SchemaVersion: model.EdgeRouteIntentSchemaVersionV1,
		Generation:    "artifact-generation",
		Routes: []model.EdgeRouteIntent{
			{Hostname: "same.example", PathPrefix: "/", RouteKind: "platform", RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamKind: "runtime", UpstreamURL: "http://changed", TLSPolicy: "platform"},
			{Hostname: "extra.example", PathPrefix: "/", RouteKind: "custom", RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamKind: "runtime", UpstreamURL: "http://extra", TLSPolicy: "custom"},
		},
	}
	result, err := comparePlatformRouteSnapshots(source, artifact)
	mustNoErr(t, err)
	testkit.Requiref(t, !(result.Equivalent || result.MatchingRouteCount != 0 || len(result.Differences) != 3), "unexpected comparison: %+v", result)
	if result.Differences[2].Kind != "changed" || !reflect.DeepEqual(result.Differences[2].Fields, []string{"upstream_url"}) {
		t.Fatalf("changed route was not reported precisely: %+v", result.Differences[2])
	}
}

func TestComparePlatformRouteSnapshotsIgnoresIdentityTimestamps(t *testing.T) {
	left := model.EdgeRouteIntent{Hostname: "Example.TEST.", PathPrefix: "", RouteKind: "platform", RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamKind: "runtime", UpstreamURL: "http://origin", TLSPolicy: "platform"}
	right := left
	left.Generation, right.Generation = "routeintent_old", "routeintent_new"
	left.CreatedAt = time.Now().UTC()
	right.UpdatedAt = left.CreatedAt.Add(time.Hour)
	result, err := comparePlatformRouteSnapshots(model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{left}}, model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{right}})
	testkit.Requiref(t, !(err != nil || !result.Equivalent || result.MatchingRouteCount != 1), "representation-only changes should compare equal: %+v %v", result, err)
}

func TestComparePlatformRouteSnapshotsPreservesPathsAndNestedSemantics(t *testing.T) {
	base := model.EdgeRouteIntent{Hostname: "route.example", PathPrefix: "/", UpstreamURL: "http://origin"}
	path := base
	path.PathPrefix = "/api"
	source := model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{base, path}}
	changed := path
	changed.Upstreams = []model.EdgeRouteUpstream{{UpstreamURL: "http://candidate", Weight: 10}}
	changed.ExcludedEdgeIDs = []string{"edge-test"}
	result, err := comparePlatformRouteSnapshots(source, model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{changed, base}})
	testkit.Requiref(t, !(err != nil || result.MatchingRouteCount != 1 || len(result.Differences) != 1 || result.Differences[0].PathPrefix != "/api" ||
		!reflect.DeepEqual(result.Differences[0].Fields, []string{"excluded_edge_ids", "upstreams"})), "path or nested route semantics lost: %+v %v", result, err)
	source.TLSAllowlist = []model.EdgeTLSAllowlistEntry{{Hostname: "route.example"}}
	source.CachePolicies = []model.CachePolicy{{ID: "test-cache"}}
	result, err = comparePlatformRouteSnapshots(source, model.EdgeRouteIntentSnapshot{Routes: source.Routes})
	testkit.Requiref(t, !(err != nil || result.Equivalent || result.MatchingRouteCount != 2 || !reflect.DeepEqual(result.SnapshotDifferences, []string{"tls_allowlist", "cache_policies"})), "non-route drift was hidden: %+v %v", result, err)
	for _, duplicate := range []model.EdgeRouteIntentSnapshot{
		{Routes: []model.EdgeRouteIntent{base, base}},
		{Routes: []model.EdgeRouteIntent{{Hostname: ""}}},
	} {
		if _, err := comparePlatformRouteSnapshots(source, duplicate); err == nil {
			t.Fatal("ambiguous route identity accepted")
		}
	}
}

func TestRouteMigrationCachePolicyIdentityAndNestedSemantics(t *testing.T) {
	policies := defaultEdgeCachePolicies()
	source := model.EdgeRouteIntentSnapshot{CachePolicies: policies}
	artifact := model.EdgeRouteIntentSnapshot{CachePolicies: []model.CachePolicy{policies[1], policies[0]}}
	beforeSource := platformconfig.CloneCachePolicies(source.CachePolicies)
	beforeArtifact := platformconfig.CloneCachePolicies(artifact.CachePolicies)
	result, err := comparePlatformRouteSnapshots(source, artifact)
	testkit.Requiref(t, !(err != nil || !result.Equivalent || len(result.SnapshotDifferences) != 0), "compiler collection normalization changed cache semantics: %+v %v", result, err)
	testkit.Require(t, !(!reflect.DeepEqual(source.CachePolicies, beforeSource) || !reflect.DeepEqual(artifact.CachePolicies, beforeArtifact)), "comparison mutated a captured snapshot")
	for _, scenario := range []string{"ttl", "nested order", "missing policy", "extra policy"} {
		t.Run(scenario, func(t *testing.T) {
			changed := model.EdgeRouteIntentSnapshot{CachePolicies: platformconfig.CloneCachePolicies(artifact.CachePolicies)}
			switch scenario {
			case "ttl":
				changed.CachePolicies[0].TTLSeconds++
			case "nested order":
				patterns := changed.CachePolicies[0].PathPatterns
				patterns[0], patterns[1] = patterns[1], patterns[0]
			case "missing policy":
				changed.CachePolicies = changed.CachePolicies[:1]
			case "extra policy":
				changed.CachePolicies = append(changed.CachePolicies, model.CachePolicy{ID: "extra", Kind: model.CachePolicyKindDisabled})
			}
			result, err := comparePlatformRouteSnapshots(source, changed)
			testkit.Requiref(t, !(err != nil || result.Equivalent || !reflect.DeepEqual(result.SnapshotDifferences, []string{"cache_policies"})), "cache behavior change hidden: %+v %v", result, err)
		})
	}
	for _, policies := range [][]model.CachePolicy{{{ID: ""}}, {{ID: " a"}}, {{ID: "duplicate"}, {ID: "DUPLICATE"}}} {
		for _, left := range []bool{true, false} {
			a, b := source, artifact
			if left {
				a.CachePolicies = policies
			} else {
				b.CachePolicies = policies
			}
			if _, err := comparePlatformRouteSnapshots(a, b); err == nil {
				t.Fatal("ambiguous cache policy collection accepted")
			}
		}
	}
	// Static routes implicitly try HTML policies in bundle order. A reorder
	// can change the selected TTL, so collection normalization must retain it.
	first := model.CachePolicy{ID: "html-a", Kind: model.CachePolicyKindHTMLDocuments, TTLSeconds: 30}
	second := model.CachePolicy{ID: "html-b", Kind: model.CachePolicyKindHTMLDocuments, TTLSeconds: 60}
	result, err = comparePlatformRouteSnapshots(model.EdgeRouteIntentSnapshot{CachePolicies: []model.CachePolicy{first, second}},
		model.EdgeRouteIntentSnapshot{CachePolicies: []model.CachePolicy{second, first}})
	testkit.Requiref(t, !(err != nil || result.Equivalent || !reflect.DeepEqual(result.SnapshotDifferences, []string{"cache_policies"})), "implicit HTML fallback precedence was lost: %+v %v", result, err)
}

func TestRouteMigrationEmptyExclusionLifecycleEquivalence(t *testing.T) {
	for _, scenario := range []struct {
		name, left, right string
		edges, groups     []string
		equal             bool
	}{
		{name: "empty and clear", right: model.EdgeExclusionLifecycleClear, equal: true},
		{name: "clear and empty", left: model.EdgeExclusionLifecycleClear, equal: true},
		{name: "edge exclusion", right: model.EdgeExclusionLifecycleClear, edges: []string{"edge-a"}},
		{name: "group exclusion", right: model.EdgeExclusionLifecycleClear, groups: []string{"edge-group-a"}},
		{name: "legacy hold", right: model.EdgeExclusionLifecycleLegacyHold},
		{name: "expired hold", right: model.EdgeExclusionLifecycleExpiredHold},
		{name: "active to expired", left: model.EdgeExclusionLifecycleActive, right: model.EdgeExclusionLifecycleExpiredHold, edges: []string{"edge-a"}},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			a := model.EdgeRouteIntent{Hostname: "route.example.test", PathPrefix: "/", ExclusionLifecycle: scenario.left, ExcludedEdgeIDs: scenario.edges, ExcludedEdgeGroupIDs: scenario.groups}
			b := a
			b.ExclusionLifecycle = scenario.right
			result, err := comparePlatformRouteSnapshots(model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{a}}, model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{b}})
			testkit.Requiref(t, !(err != nil || result.Equivalent != scenario.equal), "unsafe lifecycle comparison: %+v %v", result, err)
			testkit.Requiref(t, !(!scenario.equal && (len(result.Differences) != 1 || !reflect.DeepEqual(result.Differences[0].Fields, []string{"exclusion_lifecycle"}))), "lifecycle difference hidden: %+v", result)
		})
	}
	base := model.EdgeRouteIntent{Hostname: "route.example.test", ExclusionLifecycle: model.EdgeExclusionLifecycleClear}
	for _, field := range []string{"excluded_edge_ids", "excluded_edge_group_ids", "exclusion_reason", "exclusion_expires_at"} {
		changed := base
		switch field {
		case "excluded_edge_ids":
			changed.ExcludedEdgeIDs = []string{"edge-a"}
		case "excluded_edge_group_ids":
			changed.ExcludedEdgeGroupIDs = []string{"edge-group-a"}
		case "exclusion_reason":
			changed.ExclusionReason = "maintenance"
		case "exclusion_expires_at":
			at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			changed.ExclusionExpiresAt = &at
		}
		result, err := comparePlatformRouteSnapshots(model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{base}}, model.EdgeRouteIntentSnapshot{Routes: []model.EdgeRouteIntent{changed}})
		testkit.Requiref(t, !(err != nil || result.Equivalent || len(result.Differences) != 1), "exclusion field %s was lost: %+v %v", field, result, err)
		found := false
		for _, difference := range result.Differences[0].Fields {
			found = found || difference == field
		}
		testkit.Requiref(t, found, "missing exclusion field diagnostic %s: %+v", field, result)
	}
}
