package api

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	runtimepkg "fugue/internal/runtime"
	"fugue/internal/testkit"
)

func retainedTrafficAPIFixture(t *testing.T, configure ...func(*platformconfig.CompileRequest)) (*Server, platformconfig.CompileRequest, model.PlatformArtifact, string) {
	t.Helper()
	const path = "retained-traffic"
	st := newStoreTestDatabase(t, path)
	s := NewServer(st, auth.New(st, ""), nil, ServerConfig{BundleSigningKey: "synthetic-partition-signing", BundleSigningKeyID: "key"})
	s.clusterNodeInventoryCache = newClusterInventory(time.Hour, nil)
	s.clusterNodeInventoryCache.Set([]clusterNodeSnapshot{{node: model.ClusterNode{Name: "edge-a"}, labels: map[string]string{runtimepkg.EdgeRoleLabelKey: runtimepkg.NodeRoleLabelValue}}, {node: model.ClusterNode{Name: "dns-a"}, labels: map[string]string{runtimepkg.DNSRoleLabelKey: runtimepkg.NodeRoleLabelValue}}})
	if _, _, err := st.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8"}); err != nil {
		t.Fatal(err)
	}
	_, consumers, nodes := pinnedDNSFixture()
	if _, err := st.UpdateDNSHeartbeat(nodes[0]); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	r := platformconfig.CompileRequest{
		Intent: platformconfig.PlatformIntent{Scope: "global", Generation: "intent-old", Routes: []platformconfig.RouteIntent{
			{AppID: "app-a", TenantID: "tenant-a", Hostname: "a.example.test", Enabled: true, UpstreamURL: "http://a:8080", ServicePort: 8080},
			{AppID: "app-b", TenantID: "tenant-a", Hostname: "b.example.test", Enabled: true, UpstreamURL: "http://b:8080", ServicePort: 8080},
		}},
		Policy: platformconfig.PolicySnapshot{Scope: "global", Generation: "policy-old", MaxStaleSeconds: 3600, TrafficRolloutCohorts: []platformconfig.TrafficRolloutCohort{{ID: "complete", EdgeGroupIDs: []string{"edge-group-a"}}}, TrafficConstraints: []platformconfig.TrafficPolicyConstraint{
			{ID: "traffic-a", AppID: "app-a", TenantID: "tenant-a", Mode: "single", StableReleaseID: "release-a", StableWeight: 100},
			{ID: "traffic-b", AppID: "app-b", TenantID: "tenant-a", Mode: "single", StableReleaseID: "release-b", StableWeight: 100},
		}},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{IsolateTrafficAvailability: true, CapturedAt: &now, Releases: []platformconfig.ReleaseObservation{
			{ID: "release-a", AppID: "app-a", TenantID: "tenant-a", ObservedAt: now, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://a:8080"},
			{ID: "release-b", AppID: "app-b", TenantID: "tenant-a", ObservedAt: now, Status: model.EdgeRouteStatusActive, UpstreamURL: "http://b:8080"},
		}},
	}
	r.Intent.DNSConsumers = consumers
	r.RuntimeSnapshot.DNSConsumers = []platformconfig.DNSConsumerObservation{{NodeID: "dns-a", EdgeGroupID: "edge-group-a", ObservedAt: now, A: []string{"8.8.8.8"}}}
	for _, apply := range configure {
		apply(&r)
	}
	compiled, err := platformconfig.Compile(r)
	mustNoErr(t, err)
	response, err := s.materializePlatformCompilation(context.Background(), compiled, platformProducerPrincipal(), nil)
	mustNoErr(t, err)
	parent := response.ReleaseArtifact
	for _, channel := range []string{"shadow", "gray", "full"} {
		request := model.PlatformArtifactReleaseRequest{ReleaseChannel: channel}
		if channel == "gray" {
			request.CanaryRuleRef = "cohort=complete"
		}
		_, release, _, _, err := st.ReleasePlatformArtifact(parent.ID, request, platformProducerPrincipal())
		mustNoErr(t, err)
		reportServingProducerAPI(t, s, parent, release)
		if channel != "shadow" {
			_, _, _, _, err = st.VerifyPlatformArtifactReleaseLKG(release.ID, model.PlatformArtifactVerifyLKGRequest{FencingToken: release.FencingToken, AllowInitialLKG: channel == "gray", Reason: "explicit synthetic bootstrap", Evidence: model.PlatformArtifactVerificationEvidence{ConsumerConvergence: true, LocalProbe: true, PlatformEvidence: true, WatchWindow: true, BaselineMonotonic: true, DatabaseRollbackCompatible: true, EvidenceRefs: []string{"synthetic-bootstrap"}}}, platformProducerPrincipal())
			mustNoErr(t, err)
		}
	}
	return s, r, parent, path
}

func TestRetainedTrafficHostnameProjectionPreservesMultiHostAndSharedPaths(t *testing.T) {
	now := time.Now().UTC()
	r := platformconfig.CompileRequest{
		Intent: platformconfig.PlatformIntent{Scope: "global", Generation: "intent", Routes: []platformconfig.RouteIntent{
			{TenantID: "tenant-a", AppID: "app-a", Hostname: "shared.example.test", PathPrefix: "/a", Enabled: true, UpstreamURL: "http://a:8080"},
			{TenantID: "tenant-a", AppID: "app-a", Hostname: "alias.example.test", Enabled: true, UpstreamURL: "http://a:8080"},
			{TenantID: "tenant-a", AppID: "app-b", Hostname: "shared.example.test", PathPrefix: "/b", Enabled: true, UpstreamURL: "http://b:8080"},
		}},
		Policy: platformconfig.PolicySnapshot{Scope: "global", Generation: "policy", MaxStaleSeconds: 60, TrafficConstraints: []platformconfig.TrafficPolicyConstraint{
			{ID: "traffic-a", TenantID: "tenant-a", AppID: "app-a", Mode: "single", StableReleaseID: "release-a", StableWeight: 100},
			{ID: "traffic-b", TenantID: "tenant-a", AppID: "app-b", Mode: "single", StableReleaseID: "release-b", StableWeight: 100},
		}},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{IsolateTrafficAvailability: true, CapturedAt: &now, Releases: []platformconfig.ReleaseObservation{
			{ID: "release-a", TenantID: "tenant-a", AppID: "app-a", Status: model.EdgeRouteStatusActive, ObservedAt: now, UpstreamURL: "http://a:8080"},
			{ID: "release-b", TenantID: "tenant-a", AppID: "app-b", Status: model.EdgeRouteStatusActive, ObservedAt: now, UpstreamURL: "http://b:8080"},
		}},
	}
	old, err := platformconfig.Compile(r)
	mustNoErr(t, err)
	var routes []platformconfig.CompiledRoute
	raw, _ := json.Marshal(old.RouteArtifact.Content["routes"])
	mustNoErr(t, json.Unmarshal(raw, &routes))
	previous := []platformconfig.CompiledRoute{}
	for _, route := range routes {
		if route.AppID == "app-a" {
			previous = append(previous, route)
		}
	}
	digest, err := platformconfig.TrafficPartitionInputDigest(r.Intent, r.Policy, "tenant-a", "app-a")
	mustNoErr(t, err)
	r.RuntimeSnapshot.RetainedTrafficPartitions = []platformconfig.RetainedTrafficPartition{{TenantID: "tenant-a", AppID: "app-a", InputDigest: digest, Source: model.PlatformPublicationPrecondition{ArtifactID: "old-parent", ContentHash: "sha256:" + strings.Repeat("a", 64), ReleaseID: "old-full", FencingToken: 1}, RouteArtifactID: "old-routes", RouteArtifactDigest: "sha256:" + strings.Repeat("b", 64), ObservedAt: now, ExpiresAt: now.Add(time.Minute), Routes: platformconfig.NormalizeTrafficPartitionRoutes(previous)}}
	r.RuntimeSnapshot.Releases[0].Status = model.EdgeRouteStatusUnavailable
	r.RuntimeSnapshot.Releases[1].UpstreamURL = "http://b-new:8080"
	p := platformIntentProjectionResponse{Intent: r.Intent, Policy: r.Policy, RuntimeSnapshot: r.RuntimeSnapshot, CapturedAt: now}
	before, _ := json.Marshal(p)
	for host, count := range map[string]int{"shared.example.test": 2, "alias.example.test": 1} {
		got, _, err := placementHostnameRoutesFromSnapshot(p, p.Intent, p.Policy, host, func([]platformconfig.CompiledRoute) (model.EdgeRouteIntentSnapshot, error) {
			return model.EdgeRouteIntentSnapshot{}, nil
		})
		testkit.Require(t, !(err != nil || len(got) != count), host, err, len(got))
		for _, route := range got {
			testkit.Require(t, !(route.Hostname != host || len(route.Upstreams) != 1), "hostname partition lost binding", route)
			testkit.Require(t, !(route.AppID == "app-b" && route.Upstreams[0].UpstreamURL != "http://b-new:8080"), "healthy shared-host peer blocked")
		}
	}
	after, _ := json.Marshal(p)
	testkit.Require(t, string(before) == string(after), "hostname projection mutated complete partition")
}

func TestRetainedTrafficDoesNotRestoreReboundReleaseService(t *testing.T) {
	now := time.Now().UTC()
	const candidate = "http://revision.tenant-ns.svc.cluster.local:8080"
	const canonical = "http://canonical.tenant-ns.svc.cluster.local:8080"
	const peer = "http://peer.tenant-ns.svc.cluster.local:8080"
	r := platformconfig.CompileRequest{
		Intent: platformconfig.PlatformIntent{Scope: "global", Generation: "intent", Routes: []platformconfig.RouteIntent{
			{TenantID: "tenant", AppID: "app", Hostname: "app.example.test", Enabled: true, UpstreamURL: canonical},
			{TenantID: "tenant", AppID: "peer", Hostname: "peer.example.test", Enabled: true, UpstreamURL: peer},
		}},
		Policy: platformconfig.PolicySnapshot{Scope: "global", Generation: "policy", MaxStaleSeconds: 3600, TrafficConstraints: []platformconfig.TrafficPolicyConstraint{
			{ID: "app-traffic", TenantID: "tenant", AppID: "app", Mode: "single", StableReleaseID: "release", StableWeight: 100},
			{ID: "peer-traffic", TenantID: "tenant", AppID: "peer", Mode: "single", StableReleaseID: "peer-release", StableWeight: 100},
		}},
		RuntimeSnapshot: platformconfig.RuntimeSnapshot{CapturedAt: &now, IsolateTrafficAvailability: true, Releases: []platformconfig.ReleaseObservation{
			{ID: "release", TenantID: "tenant", AppID: "app", Status: model.EdgeRouteStatusActive, ObservedAt: now, UpstreamURL: candidate},
			{ID: "peer-release", TenantID: "tenant", AppID: "peer", Status: model.EdgeRouteStatusActive, ObservedAt: now, UpstreamURL: peer},
		}},
	}
	decodeRoutes := func(result platformconfig.CompileResult) []platformconfig.CompiledRoute {
		t.Helper()
		raw, err := json.Marshal(result.RouteArtifact.Content["routes"])
		mustNoErr(t, err)
		var routes []platformconfig.CompiledRoute
		mustNoErr(t, json.Unmarshal(raw, &routes))
		return routes
	}
	old, err := platformconfig.Compile(r)
	mustNoErr(t, err)
	previous := retainedTrafficSource{intent: r.Intent, policy: r.Policy, snapshot: r.RuntimeSnapshot,
		parent:  model.PlatformArtifact{ID: "parent", ContentHash: "sha256:" + strings.Repeat("a", 64)},
		route:   model.PlatformArtifact{ID: "route", ContentHash: "sha256:" + strings.Repeat("b", 64)},
		release: model.PlatformArtifactRelease{ID: "published", FencingToken: 1},
		lkg:     model.PlatformLKGSnapshot{ExpiresAt: now.Add(time.Minute)}, routes: map[string][]platformconfig.CompiledRoute{},
	}
	for _, route := range decodeRoutes(old) {
		key := route.TenantID + "\x00" + route.AppID
		previous.routes[key] = append(previous.routes[key], route)
	}
	for _, tc := range []struct{ name, origin, status, wantURL string }{
		{"unchanged origin can be retained", candidate, model.EdgeRouteStatusUnavailable, candidate},
		{"rebound origin cannot reuse the candidate", canonical, model.EdgeRouteStatusUnavailable, ""},
		{"rebound and ready uses the canonical Service", canonical, model.EdgeRouteStatusActive, canonical},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := platformIntentProjectionResponse{Intent: r.Intent, Policy: r.Policy, RuntimeSnapshot: r.RuntimeSnapshot, CapturedAt: now}
			p.RuntimeSnapshot.Releases = append([]platformconfig.ReleaseObservation(nil), r.RuntimeSnapshot.Releases...)
			p.RuntimeSnapshot.Releases[0].UpstreamURL, p.RuntimeSnapshot.Releases[0].Status = tc.origin, tc.status
			new(Server).captureRetainedTrafficPartitionsWithSource(t.Context(), &p, func() (retainedTrafficSource, error) { return previous, nil })
			got, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: p.Intent, Policy: p.Policy, RuntimeSnapshot: p.RuntimeSnapshot})
			mustNoErr(t, err)
			seen := map[string]bool{}
			for _, route := range decodeRoutes(got) {
				seen[route.AppID] = true
				testkit.Requiref(t, !(route.AppID == "peer" && (len(route.Upstreams) != 1 || route.Upstreams[0].UpstreamURL != peer)), "unrelated app lost its serving route: %+v", route)
				if route.AppID != "app" {
					continue
				}
				if tc.wantURL == "" {
					testkit.Requiref(t, !(len(route.Upstreams) != 0 || route.Status != model.EdgeRouteStatusUnavailable || len(p.RuntimeSnapshot.RetainedTrafficPartitions) != 0), "rebound release republished an unproven origin: %+v", route)
				} else if len(route.Upstreams) != 1 || route.Upstreams[0].UpstreamURL != tc.wantURL {
					t.Fatalf("expected upstream %s; got %+v", tc.wantURL, route.Upstreams)
				}
			}
			testkit.Requiref(t, !(!seen["app"] || !seen["peer"]), "route membership changed: %v", seen)
		})
	}
}

func TestRetainedTrafficExpiryCannotBeRenewedOrOutliveRolloutBudget(t *testing.T) {
	s, r, _, _ := retainedTrafficAPIFixture(t)
	source, err := s.readRetainedTrafficSource(context.Background(), "global")
	mustNoErr(t, err)
	cutoff := time.Now().UTC().Add(10 * time.Second)
	source.snapshot.RetainedTrafficPartitions = []platformconfig.RetainedTrafficPartition{{TenantID: "tenant-a", AppID: "app-a", ExpiresAt: cutoff}}
	testkit.Require(t, source.expiry("tenant-a", "app-a").Equal(cutoff), "chained capture renewed prior evidence")
	r.RuntimeSnapshot.Releases[0].Status = model.EdgeRouteStatusUnavailable
	p := platformIntentProjectionResponse{Intent: r.Intent, Policy: r.Policy, RuntimeSnapshot: r.RuntimeSnapshot, CapturedAt: *r.RuntimeSnapshot.CapturedAt}
	s.captureRetainedTrafficPartitions(context.Background(), &p, 2*time.Hour)
	testkit.Require(t, len(p.RuntimeSnapshot.RetainedTrafficPartitions) == 0, "evidence expires before safe observation windows")
	result, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: p.Intent, Policy: p.Policy, RuntimeSnapshot: p.RuntimeSnapshot})
	mustNoErr(t, err)
	var routes []platformconfig.CompiledRoute
	raw, _ := json.Marshal(result.RouteArtifact.Content["routes"])
	_ = json.Unmarshal(raw, &routes)
	for _, route := range routes {
		testkit.Require(t, !(route.AppID == "app-a" && len(route.Upstreams) > 0), "unproven binding served")
		testkit.Require(t, !(route.AppID == "app-b" && len(route.Upstreams) != 1), "healthy peer lost binding")
	}
}
