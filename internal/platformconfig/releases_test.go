package platformconfig

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"reflect"
	"testing"
	"time"
)

func releaseCompileFixture() CompileRequest {
	captured := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	return CompileRequest{
		Intent:          PlatformIntent{Generation: "release-intent", Routes: []RouteIntent{{Hostname: "release.example", UpstreamURL: "http://fallback:8080", AppID: "app", TenantID: "tenant", Enabled: true, RoutePolicy: model.EdgeRoutePolicyEnabled, ServicePort: 8080}}},
		Policy:          PolicySnapshot{Generation: "release-policy", MaxStaleSeconds: 60, TrafficConstraints: []TrafficPolicyConstraint{{ID: "traffic", AppID: "app", TenantID: "tenant", Mode: model.AppTrafficModeCanary, StableReleaseID: "stable", CandidateReleaseID: "candidate", StableWeight: 80, CandidateWeight: 20, UnavailableCandidate: "stable"}}},
		RuntimeSnapshot: RuntimeSnapshot{CapturedAt: &captured, Releases: []ReleaseObservation{{ID: "stable", AppID: "app", TenantID: "tenant", ObservedAt: captured.Add(-time.Second), Status: model.EdgeRouteStatusActive, UpstreamURL: "http://stable:8080", RuntimeID: "runtime-stable"}, {ID: "candidate", AppID: "app", TenantID: "tenant", ObservedAt: captured.Add(-time.Second), Status: model.EdgeRouteStatusActive, UpstreamURL: "http://candidate:8080", RuntimeID: "runtime-candidate"}}},
	}
}

func TestSingleReleaseIgnoresUnusedStickyConsumerRequirement(t *testing.T) {
	now := time.Now().UTC()
	r := CompileRequest{Intent: PlatformIntent{Generation: "sticky-single", Routes: []RouteIntent{{Hostname: "single.example", AppID: "app-a", TenantID: "tenant-a", UpstreamURL: "http://origin", Enabled: true}}}, Policy: PolicySnapshot{Generation: "sticky-policy", TrafficConstraints: []TrafficPolicyConstraint{{ID: "traffic", AppID: "app-a", TenantID: "tenant-a", Mode: "single", StableReleaseID: "stable", StableWeight: 100, CandidateWeight: 0, StickyCookie: "Fugue-Release-Stickiness"}}}, RuntimeSnapshot: RuntimeSnapshot{CapturedAt: &now, Releases: []ReleaseObservation{{ID: "stable", AppID: "app-a", TenantID: "tenant-a", RuntimeID: "runtime-a", DeploymentGeneration: "deploy-a", ObservedAt: now, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://origin"}}}}
	result, err := Compile(r)
	testkit.Requiref(t, !(err != nil || len(result.RouteArtifact.Content) == 0), "single stable release with unused sticky requirement rejected: %v", err)
}

func compiledReleaseRoutes(t *testing.T, result CompileResult) []CompiledRoute {
	t.Helper()
	raw := testkit.Must(json.Marshal(result.RouteArtifact.Content["routes"]))(t)
	var routes []CompiledRoute
	mustNoErr(t, json.Unmarshal(raw, &routes))
	return routes
}

func TestReleaseCompilerSeparatesPolicyFromAvailability(t *testing.T) {
	request := releaseCompileFixture()
	before, _ := json.Marshal(request)
	ready, err := Compile(request)
	mustNoErr(t, err)
	routes := compiledReleaseRoutes(t, ready)
	testkit.Requiref(t, !(len(routes[0].Upstreams) != 2 || routes[0].Upstreams[0].Weight != 80 || routes[0].Upstreams[1].Weight != 20 || routes[0].Upstreams[1].RuntimeID != "runtime-candidate"), "unexpected targets: %+v", routes)
	after, _ := json.Marshal(request)
	testkit.Require(t, string(before) == string(after), "compiler mutated caller input")
	request.RuntimeSnapshot.Releases[0], request.RuntimeSnapshot.Releases[1] = request.RuntimeSnapshot.Releases[1], request.RuntimeSnapshot.Releases[0]
	request.CreatedAt = time.Now().Add(24 * time.Hour)
	replay, err := Compile(request)
	mustNoErr(t, err)
	testkit.Require(t, reflect.DeepEqual(ready.RouteArtifact.Content, replay.RouteArtifact.Content), "wall clock or observation order changed artifact")
	request.RuntimeSnapshot.Releases[0].Status = model.EdgeRouteStatusUnavailable
	fallback, err := Compile(request)
	mustNoErr(t, err)
	routes = compiledReleaseRoutes(t, fallback)
	testkit.Requiref(t, !(len(routes[0].Upstreams) != 1 || routes[0].Upstreams[0].ReleaseID != "stable" || routes[0].Upstreams[0].Weight != 100), "bad fallback: %+v", routes)
	testkit.Require(t, !(ready.Lineage.IntentDigest != fallback.Lineage.IntentDigest || ready.Lineage.PolicyDigest != fallback.Lineage.PolicyDigest || ready.Lineage.InputSnapshotDigest == fallback.Lineage.InputSnapshotDigest), "availability leaked into intent/policy or was absent from fact digest")
	request.Policy.TrafficConstraints[0].StableWeight, request.Policy.TrafficConstraints[0].CandidateWeight = 0, 100
	fallback, err = Compile(request)
	testkit.Require(t, !(err != nil || compiledReleaseRoutes(t, fallback)[0].Upstreams[0].Weight != 100), "100% candidate failed to use verified stable fallback", err)
}

func TestReleaseCompilerRejectsUntrustedOrAmbiguousInputs(t *testing.T) {
	tests := map[string]func(*CompileRequest){
		"missing candidate": func(r *CompileRequest) { r.RuntimeSnapshot.Releases = r.RuntimeSnapshot.Releases[:1] },
		"missing stable":    func(r *CompileRequest) { r.RuntimeSnapshot.Releases = r.RuntimeSnapshot.Releases[1:] },
		"stale": func(r *CompileRequest) {
			r.RuntimeSnapshot.Releases[0].ObservedAt = r.RuntimeSnapshot.CapturedAt.Add(-61 * time.Second)
		},
		"future": func(r *CompileRequest) {
			r.RuntimeSnapshot.Releases[0].ObservedAt = r.RuntimeSnapshot.CapturedAt.Add(time.Second)
		},
		"missing timestamp":   func(r *CompileRequest) { r.RuntimeSnapshot.Releases[0].ObservedAt = time.Time{} },
		"missing captured at": func(r *CompileRequest) { r.RuntimeSnapshot.CapturedAt = nil },
		"duplicate": func(r *CompileRequest) {
			r.RuntimeSnapshot.Releases = append(r.RuntimeSnapshot.Releases, r.RuntimeSnapshot.Releases[0])
		},
		"wrong release tenant": func(r *CompileRequest) { r.RuntimeSnapshot.Releases[1].TenantID = "other" },
		"wrong release app":    func(r *CompileRequest) { r.RuntimeSnapshot.Releases[1].AppID = "other" },
		"wrong policy tenant":  func(r *CompileRequest) { r.Policy.TrafficConstraints[0].TenantID = "other" },
		"unknown app":          func(r *CompileRequest) { r.Policy.TrafficConstraints[0].AppID = "other" },
		"bad status":           func(r *CompileRequest) { r.RuntimeSnapshot.Releases[1].Status = "healthy-ish" },
		"credential URL":       func(r *CompileRequest) { r.RuntimeSnapshot.Releases[1].UpstreamURL = "http://user:secret@candidate" },
		"stable unavailable":   func(r *CompileRequest) { r.RuntimeSnapshot.Releases[0].Status = model.EdgeRouteStatusUnavailable },
		"unauthorized fallback": func(r *CompileRequest) {
			r.RuntimeSnapshot.Releases[1].Status = model.EdgeRouteStatusUnavailable
			r.Policy.TrafficConstraints[0].UnavailableCandidate = ""
		},
		"failed 100% candidate no stable": func(r *CompileRequest) {
			r.Policy.TrafficConstraints[0].StableWeight = 0
			r.Policy.TrafficConstraints[0].CandidateWeight = 100
			r.RuntimeSnapshot.Releases[1].Status = model.EdgeRouteStatusUnavailable
			r.RuntimeSnapshot.Releases = r.RuntimeSnapshot.Releases[1:]
		},
		"two sources of weights": func(r *CompileRequest) {
			r.Intent.Routes[0].Upstreams = []UpstreamIntent{{UpstreamURL: "http://other", Weight: 100}}
		},
		"unsupported sticky":        func(r *CompileRequest) { r.Policy.TrafficConstraints[0].StickyHeader = "X-Release" },
		"unsupported cookie":        func(r *CompileRequest) { r.Policy.TrafficConstraints[0].StickyCookie = "custom-session" },
		"cookie name case differs":  func(r *CompileRequest) { r.Policy.TrafficConstraints[0].StickyCookie = "fugue-release-stickiness" },
		"same stable and candidate": func(r *CompileRequest) { r.Policy.TrafficConstraints[0].CandidateReleaseID = "stable" },
	}
	for name, mutate := range tests {
		t.Run(name, func(t *testing.T) {
			r := releaseCompileFixture()
			mutate(&r)
			testkit.WantErr(t, testkit.Err(Compile(r)), "unsafe release input accepted")
		})
	}
}

func TestReleaseCompilerHonorsDisableAndMode(t *testing.T) {
	for _, mode := range []string{model.AppTrafficModeSingle, model.AppTrafficModePaused} {
		r := releaseCompileFixture()
		r.Policy.TrafficConstraints[0].Mode = mode
		compiled := testkit.Must(Compile(r))(t)
		upstreams := compiledReleaseRoutes(t, compiled)[0].Upstreams
		testkit.Requiref(t, !(len(upstreams) != 1 || upstreams[0].Weight != 100), "mode %s: %+v", mode, upstreams)
	}
	for _, mutate := range []func(*CompileRequest){
		func(r *CompileRequest) { r.Intent.Routes[0].Enabled = false },
		func(r *CompileRequest) { r.Intent.Routes[0].Status = model.EdgeRouteStatusUnavailable },
		func(r *CompileRequest) {
			r.Policy.RouteConstraints = []RoutePolicyConstraint{{ID: "off", Hostname: "release.example", RoutePolicy: model.EdgeRoutePolicyRouteAOnly, Enabled: false}}
		},
	} {
		r := releaseCompileFixture()
		mutate(&r)
		compiled := testkit.Must(Compile(r))(t)
		testkit.Require(t, len(compiledReleaseRoutes(t, compiled)[0].Upstreams) == 0, "release revived disabled or unavailable route")
	}
}

func TestTrafficDecisionsSurviveWireCompatibilityAndMessageChanges(t *testing.T) {
	for _, tc := range []struct {
		code    RouteBlock
		release int
		legacy  string
	}{
		{StableReleaseNotReady, 0, legacyStableBlock}, {CandidateUnavailable, 1, legacyCandidateBlock},
	} {
		t.Run(string(tc.code), func(t *testing.T) {
			request := releaseCompileFixture()
			request.Policy.TrafficConstraints[0].UnavailableCandidate = ""
			request.RuntimeSnapshot.IsolateTrafficAvailability = true
			request.RuntimeSnapshot.Releases[tc.release].Status = model.EdgeRouteStatusUnavailable
			result := testkit.Must(Compile(request))(t)
			artifact := result.RouteArtifact
			before := testkit.Must(json.Marshal(artifact))(t)
			read := testkit.Must(TrafficDecisionRoutes(artifact))(t)
			if read[0].BlockCode != tc.code || read[0].StatusReason != tc.legacy || len(read[0].Upstreams) > 0 {
				t.Fatalf("incorrect decision: %+v", read)
			}
			after := testkit.Must(json.Marshal(artifact))(t)
			if string(before) != string(after) {
				t.Fatal("decoding changed signed content")
			}
			// v1 consumers see the strict original route rows.
			if _, err := ProjectRouteArtifact(artifact); err != nil {
				t.Fatal(err)
			}
			row := artifact.Content["routes"].([]any)[0].(map[string]any)
			if _, added := row["block_code"]; added {
				t.Fatal("v1 decoder cannot read a new field")
			}
			row["status_reason"] = "暂时不可用"
			if testkit.Must(TrafficDecisionRoutes(artifact))(t)[0].BlockCode != tc.code {
				t.Fatal("wording changed the decision")
			}
			metadata := artifact.Metadata[routeBlocksMetadata]
			delete(artifact.Metadata, routeBlocksMetadata)
			if testkit.Must(TrafficDecisionRoutes(artifact))(t)[0].BlockCode != "" {
				t.Fatal("unknown historical text became authority")
			}
			row["status_reason"] = tc.legacy
			if testkit.Must(TrafficDecisionRoutes(artifact))(t)[0].BlockCode != tc.code {
				t.Fatal("missing legacy decision")
			}
			artifact.Metadata[routeBlocksMetadata] = "{}"
			if testkit.Must(TrafficDecisionRoutes(artifact))(t)[0].BlockCode != "" {
				t.Fatal("typed metadata was overridden by old text")
			}
			artifact.Metadata[routeBlocksMetadata] = metadata
			row["tenant_id"] = "changed-owner"
			if _, err := TrafficDecisionRoutes(artifact); err == nil {
				t.Fatal("reason replayed against a new owner")
			}
		})
	}
}
