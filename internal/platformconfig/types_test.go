package platformconfig

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgetopology"
	"fugue/internal/testkit"
)

func TestRoutePathCompilerPreservesLegacyIntentDigest(t *testing.T) {
	legacy := []byte(`{"schema_version":"fugue.platform.config/v1","generation":"legacy","scope":"global","routes":[{"hostname":"app.example","upstream_url":"http://origin","enabled":true}],"created_at":"0001-01-01T00:00:00Z"}`)
	var input PlatformIntent
	mustNoErr(t, json.Unmarshal(legacy, &input))
	encoded, err := json.Marshal(NormalizePlatformIntent(input))
	testkit.Requiref(t, !(err != nil || string(encoded) != string(legacy)), "legacy intent digest input changed: %s, error: %v", encoded, err)
}

func TestEdgeTopologyIsSignedIntentWithoutChangingServingContent(t *testing.T) {
	topology := edgetopology.Intent{
		SchemaVersion: edgetopology.SchemaVersion,
		Cells:         []edgetopology.AuthorityCell{{ID: "cell-a", LegacyGroupID: "edge-group-a"}},
		Pools:         []edgetopology.ServingPool{{ID: "pool-a"}},
		Edges:         []edgetopology.Edge{{ID: "edge-a", AuthorityCellID: "cell-a", ServingPoolIDs: []string{"pool-a"}, Capabilities: []string{"http", "tls"}, FailureDomains: map[string]string{"host": "host-a"}}},
	}
	request := CompileRequest{
		Intent: PlatformIntent{Generation: "intent-a", Routes: []RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://origin", Enabled: true}}, DNS: []DNSIntent{{Hostname: "example.test", Type: "TXT", Values: []string{"proof"}, TTL: 60}}},
		Policy: PolicySnapshot{Generation: "policy-a"},
	}
	without, err := Compile(request)
	mustNoErr(t, err)
	request.Intent.EdgeTopology = &topology
	with, err := Compile(request)
	mustNoErr(t, err)
	testkit.Require(t, !(reflect.DeepEqual(with.Lineage.IntentDigest, without.Lineage.IntentDigest) ||
		!reflect.DeepEqual(with.RouteArtifact.Content["routes"], without.RouteArtifact.Content["routes"]) ||
		!reflect.DeepEqual(with.DNSArtifact.Content["records"], without.DNSArtifact.Content["records"]) ||
		with.IntentArtifact.Content["edge_topology"] == nil), "topology was not signed independently of serving route and DNS content")
	normalized := NormalizePlatformIntent(request.Intent)
	topology.Edges[0].FailureDomains["host"] = "changed"
	testkit.Require(t, normalized.EdgeTopology.Edges[0].FailureDomains["host"] == "host-a", "topology normalization aliased caller input")
	request.Intent.EdgeTopology.Cells[0].ID = "unknown"
	if _, err := Compile(request); err == nil {
		t.Fatal("invalid topology was accepted")
	}
}

func TestCompileOriginsAreFixedFactsAndNeverMutateIntent(t *testing.T) {
	captured := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	request := CompileRequest{
		Intent:          PlatformIntent{Generation: "intent-origin", Routes: []RouteIntent{{Hostname: "origin.example", UpstreamURL: "http://service:8080", Enabled: true, RuntimeID: "runtime-a", OriginRef: "origin-a"}}},
		Policy:          PolicySnapshot{Generation: "policy-origin", MaxStaleSeconds: 60},
		RuntimeSnapshot: RuntimeSnapshot{CapturedAt: &captured, Origins: []OriginObservation{{Ref: "origin-a", ObservedAt: captured.Add(-time.Second), Status: "unavailable", StatusReason: "endpoint pending", RuntimeID: "runtime-a", RuntimeType: "managed", RuntimeEdgeGroupID: "edge-group-test", RuntimeClusterNode: "node-test"}}},
	}
	failed, err := Compile(request)
	mustNoErr(t, err)
	testkit.Require(t, !(request.Intent.Routes[0].Status != "" || !request.Intent.Routes[0].Enabled), "runtime facts mutated intent")
	readRoutes := func(artifact map[string]any) []CompiledRoute {
		raw, _ := json.Marshal(artifact["routes"])
		var routes []CompiledRoute
		mustNoErr(t, json.Unmarshal(raw, &routes))
		return routes
	}
	if route := readRoutes(failed.RouteArtifact.Content)[0]; route.Status != "unavailable" || route.RuntimeClusterNode != "node-test" {
		t.Fatalf("fixed observation lost: %+v", route)
	}
	request.CreatedAt = captured.Add(time.Hour)
	replay, err := Compile(request)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(failed.RouteArtifact.Content, replay.RouteArtifact.Content)), "wall clock changed origin compilation", err)
	request.RuntimeSnapshot.Origins[0].Status = "active"
	healthy, err := Compile(request)
	mustNoErr(t, err)
	testkit.Require(t, !(healthy.Lineage.IntentDigest != failed.Lineage.IntentDigest || healthy.Lineage.PolicyDigest != failed.Lineage.PolicyDigest || healthy.Lineage.InputSnapshotDigest == failed.Lineage.InputSnapshotDigest || reflect.DeepEqual(healthy.RouteArtifact.Content, failed.RouteArtifact.Content)), "origin facts did not remain separate in lineage")
	testkit.Require(t, readRoutes(healthy.RouteArtifact.Content)[0].Status == "", "origin recovery did not restore declared state")
	for _, mutate := range []func(*CompileRequest){
		func(r *CompileRequest) { r.RuntimeSnapshot.Origins = nil },
		func(r *CompileRequest) { r.RuntimeSnapshot.CapturedAt = nil },
		func(r *CompileRequest) { r.RuntimeSnapshot.Origins[0].ObservedAt = captured.Add(-61 * time.Second) },
		func(r *CompileRequest) { r.RuntimeSnapshot.Origins[0].ObservedAt = captured.Add(time.Second) },
		func(r *CompileRequest) { r.RuntimeSnapshot.Origins[0].RuntimeID = "runtime-other" },
		func(r *CompileRequest) {
			r.RuntimeSnapshot.Origins = append(r.RuntimeSnapshot.Origins, r.RuntimeSnapshot.Origins[0])
		},
	} {
		invalid := request
		invalid.RuntimeSnapshot.Origins = append([]OriginObservation(nil), request.RuntimeSnapshot.Origins...)
		mutate(&invalid)
		if _, err := Compile(invalid); err == nil {
			t.Fatal("invalid origin facts accepted")
		}
	}
}

func TestRoutePathCompilerDeterminismAndValidation(t *testing.T) {
	disabledStreaming := false
	input := CompileRequest{
		Intent: PlatformIntent{Generation: "paths", Routes: []RouteIntent{
			{Hostname: "app.example", PathPrefix: "/api", UpstreamURL: "http://api:9000", Enabled: true, ServicePort: 9000, Streaming: &disabledStreaming},
			{Hostname: "app.example", UpstreamURL: "http://web:8080", Enabled: true},
		}}, Policy: PolicySnapshot{Generation: "paths-policy"},
	}
	first, err := Compile(input)
	mustNoErr(t, err)
	input.Intent.Routes[0], input.Intent.Routes[1] = input.Intent.Routes[1], input.Intent.Routes[0]
	second, err := Compile(input)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(first.RouteArtifact.Content, second.RouteArtifact.Content)), "path route ordering changed compiler output", err)
	for name, bad := range map[string]RouteIntent{
		"root alias":    {Hostname: "APP.example.", PathPrefix: "/", UpstreamURL: "http://dup"},
		"path":          {Hostname: "other.example", PathPrefix: "api", UpstreamURL: "http://origin"},
		"negative port": {Hostname: "other.example", ServicePort: -1, UpstreamURL: "http://origin"},
		"large port":    {Hostname: "other.example", ServicePort: 65536, UpstreamURL: "http://origin"},
	} {
		t.Run(name, func(t *testing.T) {
			invalid := input
			invalid.Intent.Routes = append(append([]RouteIntent(nil), input.Intent.Routes...), bad)
			if _, err := Compile(invalid); err == nil {
				t.Fatal("invalid route accepted")
			}
		})
	}
}

func TestRouteIntentWeightedUpstreamsAreCanonicalAndBounded(t *testing.T) {
	input := CompileRequest{
		Intent: PlatformIntent{Generation: "weighted", Routes: []RouteIntent{{Hostname: "weighted.example", UpstreamURL: "http://fallback", Enabled: true, Upstreams: []UpstreamIntent{
			{Role: "canary", ReleaseID: "release-b", Weight: 20, UpstreamURL: "http://b"},
			{Role: "stable", ReleaseID: "release-a", Weight: 80, UpstreamURL: "http://a"},
		}}}},
		Policy: PolicySnapshot{Generation: "weighted-policy"},
	}
	first, err := Compile(input)
	mustNoErr(t, err)
	input.Intent.Routes[0].Upstreams[0], input.Intent.Routes[0].Upstreams[1] = input.Intent.Routes[0].Upstreams[1], input.Intent.Routes[0].Upstreams[0]
	second, err := Compile(input)
	testkit.Require(t, !(err != nil || reflect.DeepEqual(first.RouteArtifact.Content, second.RouteArtifact.Content)), "upstream order must remain part of traffic semantics", err)
	raw, _ := json.Marshal(first.RouteArtifact.Content["routes"])
	var routes []RouteIntent
	if err := json.Unmarshal(raw, &routes); err != nil || len(routes) != 1 || len(routes[0].Upstreams) != 2 {
		t.Fatalf("upstreams missing: %v", err)
	}
	for _, total := range []int{99, 101} {
		invalid := input
		invalid.Intent.Routes = append([]RouteIntent(nil), input.Intent.Routes...)
		invalid.Intent.Routes[0].Upstreams = append([]UpstreamIntent(nil), input.Intent.Routes[0].Upstreams...)
		invalid.Intent.Routes[0].Upstreams[0].Weight = total - invalid.Intent.Routes[0].Upstreams[1].Weight
		if _, err := Compile(invalid); err == nil {
			t.Fatalf("weight total %d accepted", total)
		}
	}
}

func TestCompileIsDeterministicAndCarriesLineage(t *testing.T) {
	request := CompileRequest{
		Intent: PlatformIntent{
			Generation: "intent-0001",
			Routes:     []RouteIntent{{Hostname: "b.example", UpstreamURL: "http://b", Enabled: true}, {Hostname: "a.example", UpstreamURL: "http://a", Enabled: true}},
		},
		Policy: PolicySnapshot{
			Generation:          "policy-0001",
			MinimumHealthyEdges: 2,
			DependencyOrder:     []string{"route", "tls", "dns"},
		},
	}
	first, err := Compile(request)
	mustNoErr(t, err)
	second, err := Compile(request)
	mustNoErr(t, err)
	firstDigest, err := Digest(first.RouteArtifact.Content)
	mustNoErr(t, err)
	secondDigest, err := Digest(second.RouteArtifact.Content)
	mustNoErr(t, err)
	testkit.Requiref(t, firstDigest == secondDigest, "route compiler is not deterministic: %s != %s", firstDigest, secondDigest)
	testkit.Requiref(t, !(first.Lineage.IntentDigest == "" || first.Lineage.PolicyDigest == "" || first.Lineage.CompilerVersion == ""), "lineage is incomplete: %+v", first.Lineage)
	testkit.Requiref(t, !(first.Lineage.IntentGeneration != request.Intent.Generation || first.Lineage.PolicyGeneration != request.Policy.Generation), "lineage generation binding is incomplete: %+v", first.Lineage)
	testkit.Requiref(t, first.RouteArtifact.Metadata["intent_digest"] == first.Lineage.IntentDigest, "route artifact did not retain intent lineage: %+v", first.RouteArtifact.Metadata)
	testkit.Requiref(t, !(len(first.ReleaseSet.Dependencies) != 2 || first.ReleaseSet.Dependencies[0].Relation != "requires"), "release set dependency graph is incomplete: %+v", first.ReleaseSet.Dependencies)
	testkit.Requiref(t, strings.HasPrefix(first.ReleaseSet.Generation, "release-"), "unexpected release set generation: %s", first.ReleaseSet.Generation)
}

func TestCompileRejectsDuplicateRoutesAndInvalidDependencyOrder(t *testing.T) {
	_, err := Compile(CompileRequest{
		Intent: PlatformIntent{Generation: "intent-0001", Routes: []RouteIntent{{Hostname: "a", UpstreamURL: "http://a"}, {Hostname: "a", UpstreamURL: "http://b"}}},
		Policy: PolicySnapshot{Generation: "policy-0001"},
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "duplicate route")), "expected duplicate route rejection, got %v", err)
	_, err = Compile(CompileRequest{
		Intent: PlatformIntent{Generation: "intent-0001"},
		Policy: PolicySnapshot{Generation: "policy-0001", DependencyOrder: []string{"route", "route"}},
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "duplicate node")), "expected dependency rejection, got %v", err)
}

func TestCompileRejectsRuntimeSnapshotGenerationDrift(t *testing.T) {
	_, err := Compile(CompileRequest{
		Intent:          PlatformIntent{Generation: "intent-0001"},
		Policy:          PolicySnapshot{Generation: "policy-0001"},
		RuntimeSnapshot: RuntimeSnapshot{IntentGeneration: "intent-old", PolicyGeneration: "policy-0001", Facts: map[string]any{"edges": 2}},
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "runtime snapshot generations")), "expected runtime snapshot generation mismatch, got %v", err)
}

func TestCompileFixedRuntimeSnapshotIsStableAcrossWallClockChanges(t *testing.T) {
	request := CompileRequest{
		Intent:          PlatformIntent{Generation: "intent-fixed-snapshot"},
		Policy:          PolicySnapshot{Generation: "policy-fixed-snapshot"},
		RuntimeSnapshot: RuntimeSnapshot{IntentGeneration: "intent-fixed-snapshot", PolicyGeneration: "policy-fixed-snapshot", Facts: map[string]any{"healthy_edges": 2}},
		CreatedAt:       time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	first, err := Compile(request)
	mustNoErr(t, err)
	request.CreatedAt = request.CreatedAt.Add(24 * time.Hour)
	second, err := Compile(request)
	mustNoErr(t, err)
	firstDigest, err := Digest(first.RouteArtifact.Content)
	mustNoErr(t, err)
	secondDigest, err := Digest(second.RouteArtifact.Content)
	mustNoErr(t, err)
	testkit.Requiref(t, firstDigest == secondDigest, "fixed runtime snapshot produced different artifact digest: %s != %s", firstDigest, secondDigest)
}

func TestImportEnvironmentBuildsAuditableIntent(t *testing.T) {
	result, err := ImportEnvironment(map[string]string{
		"FUGUE_PLATFORM_ROUTES_JSON":    `[{"hostname":"App.Example.","upstream_url":"http://app:8080","enabled":true}]`,
		"FUGUE_DNS_STATIC_RECORDS_JSON": `[{"name":"App.Example.","type":"A","values":["203.0.113.10"],"ttl":60}]`,
		"FUGUE_BUNDLE_SIGNING_KEY":      "must-not-be-imported",
	}, "env-import-1")
	mustNoErr(t, err)
	testkit.Requiref(t, !(result.SourceDigest == "" || len(result.ImportedKeys) != 2 || len(result.Intent.Routes) != 1 || len(result.Intent.DNS) != 1), "unexpected import result: %+v", result)
	testkit.Requiref(t, !(result.Intent.Routes[0].Hostname != "app.example" || result.Intent.DNS[0].Type != "A"), "environment values were not normalized: %+v", result.Intent)
}

func TestImportEnvironmentAcceptsLegacyEnvelopesAndPreservesRouteState(t *testing.T) {
	result, err := ImportEnvironment(map[string]string{
		"FUGUE_PLATFORM_ROUTES_JSON":    `{"routes":[{"hostname":"Active.Example.","upstream_url":"http://active:8080"},{"hostname":"Disabled.Example.","upstream_url":"http://disabled:8080","status":"disabled","edge_group_id":"edge-group-country-us"}]}`,
		"FUGUE_DNS_STATIC_RECORDS_JSON": `{"records":[{"name":"Active.Example.","type":"A","values":["203.0.113.10"],"ttl":60}]}`,
	}, "env-envelope-1")
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(result.Intent.Routes) != 2 || len(result.Intent.DNS) != 1), "legacy envelope records were lost: %+v", result.Intent)
	testkit.Requiref(t, !(!result.Intent.Routes[0].Enabled || result.Intent.Routes[1].Enabled || result.Intent.Routes[1].EdgeGroupID != "edge-group-country-us"), "legacy route state was not preserved: %+v", result.Intent.Routes)
}

func TestCompileRejectsConstraintGraphCyclesAndUnknownNodes(t *testing.T) {
	base := CompileRequest{
		Intent: PlatformIntent{Generation: "intent-graph-0001"},
		Policy: PolicySnapshot{
			Generation: "policy-graph-0001",
			ConstraintGraph: ConstraintGraph{
				Nodes: []string{"route", "tls", "dns"},
				Edges: []ConstraintEdge{{From: "route", To: "tls", Relation: "requires"}, {From: "tls", To: "dns", Relation: "before"}},
			},
		},
	}
	if _, err := Compile(base); err != nil {
		t.Fatalf("valid constraint graph rejected: %v", err)
	}
	base.Policy.ConstraintGraph.Edges = append(base.Policy.ConstraintGraph.Edges, ConstraintEdge{From: "dns", To: "route", Relation: "requires"})
	if _, err := Compile(base); err == nil || !strings.Contains(err.Error(), "cycle") {
		t.Fatalf("expected graph cycle rejection, got %v", err)
	}
	base.Policy.ConstraintGraph.Edges = []ConstraintEdge{{From: "route", To: "unknown", Relation: "requires"}}
	if _, err := Compile(base); err == nil || !strings.Contains(err.Error(), "unknown node") {
		t.Fatalf("expected unknown node rejection, got %v", err)
	}
}
