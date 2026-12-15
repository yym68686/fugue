package api

import (
	"context"
	"fmt"
	"fugue/internal/edgecontrol"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
	"fugue/internal/trafficbinding"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestTrafficRouteEndpointNeverBootstrapsFromBusinessOrStandaloneLKG(t *testing.T) {
	_, server, _, admin, app, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	testkit.Require(t, !(app.Route == nil || app.Route.Hostname == ""), "fixture must contain a routable business application")
	server.platformRoutes = []model.PlatformRoute{{Hostname: "ambient.example.test", UpstreamURL: "http://ambient:8080"}}
	server.auth.EdgeRouteIntentIdentityKeyring = edgeRouteIntentTestKeyring()
	token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(edgeRouteIntentTestKeyring(), *edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "global", []string{model.PlatformArtifactKindEdgeRouteIntent}), time.Now().UTC(), 5*time.Minute))(t)
	check := func() {
		t.Helper()
		r := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id=edge-group-test", token, nil)
		testkit.Require(t, !(r.Code != http.StatusServiceUnavailable || strings.Contains(r.Body.String(), app.Route.Hostname) || strings.Contains(r.Body.String(), "ambient.example.test") || r.Header().Get("X-Fugue-Route-Intent-Generation") != ""), "serving endpoint synthesized fallback routes", r.Code, r.Body.String())
	}
	check()
	response := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", admin, platformConfigCompileRequest{Intent: platformconfig.PlatformIntent{Generation: "standalone", Routes: []platformconfig.RouteIntent{{Hostname: "standalone.example.test", Enabled: true, UpstreamURL: "http://standalone"}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy"}})
	if response.Code != 201 {
		t.Fatal(response.Body.String())
	}
	var compiled platformConfigCompileResponse
	mustDecodeJSON(t, response, &compiled)
	seedVerifiedPlatformArtifactAPI(t, server, admin, compiled.RouteArtifact.ID)
	check()
}

func TestTrafficRouteSourceRequiresPreparedReleaseAndPreservesOtherGroups(t *testing.T) {
	state, server, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	compile := func(gen, host string) platformConfigCompileResponse {
		t.Helper()
		r := performJSONRequest(t, server, http.MethodPost, "/v1/admin/platform-config/compile", admin, platformConfigCompileRequest{
			Intent: platformconfig.PlatformIntent{Generation: gen, Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: host, UpstreamURL: "http://origin:8080", Enabled: true, CachePolicyID: "assets", CacheNamespace: "assets"}}, CachePolicies: []model.CachePolicy{{ID: "assets", Kind: model.CachePolicyKindStaticAssets, HostnameScope: host, TTLSeconds: 60}}},
			Policy: platformconfig.PolicySnapshot{Generation: "policy", Scope: "global", TrafficRolloutCohorts: []platformconfig.TrafficRolloutCohort{{ID: "first", EdgeGroupIDs: []string{"edge-group-test-a"}}}},
		})
		if r.Code != 201 {
			t.Fatal(r.Code, r.Body.String())
		}
		var c platformConfigCompileResponse
		mustDecodeJSON(t, r, &c)
		return c
	}
	baseline := compile("baseline", "baseline.example.test")
	seedVerifiedPlatformArtifactAPI(t, server, admin, baseline.RouteArtifact.ID)
	compiled := compile("candidate", "candidate.example.test")
	principal := model.Principal{ActorType: "test", ActorID: "test"}
	_, gray, _, _, err := state.ReleasePlatformArtifact(compiled.ReleaseArtifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "gray", CanaryRuleRef: "cohort=first", IdempotencyKey: "first"}, principal)
	mustNoErr(t, err)
	server.auth.EdgeRouteIntentIdentityKeyring = edgeRouteIntentTestKeyring()
	token, err := platformcontrol.IssuePlatformComponentIdentity(edgeRouteIntentTestKeyring(), *edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "global", []string{model.PlatformArtifactKindEdgeRouteIntent}), time.Now().UTC(), 5*time.Minute)
	mustNoErr(t, err)
	for _, tc := range []struct {
		query  string
		status int
	}{{"", 400}, {"?edge_group_id=edge-group-test-a", 503}, {"?edge_group_id=INVALID", 400}, {"?edge_group_id=edge-group-test-a&edge_group_id=edge-group-test-b", 400}, {"?edge_group_id=edge-group-test-b", 503}} {
		r := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents"+tc.query, token, nil)
		if r.Code != tc.status {
			t.Fatal(tc.query, r.Code, r.Body.String())
		}
	}
	var revision int64
	prepare := func(release model.PlatformArtifactRelease, group string, report bool) {
		t.Helper()
		topology := platformcontrol.ExpectedConsumerTopology{EdgeNodes: []model.EdgeNode{{ID: "edge-a", EdgeGroupID: group}}, DNSNodes: []model.DNSNode{{ID: "dns-a", PhysicalNodeID: "dns-a", EdgeGroupID: group, Zone: "example.test"}}}
		for _, child := range []model.PlatformArtifact{compiled.RouteArtifact, compiled.DNSArtifact, compiled.TLSArtifact} {
			revision++
			set := testkit.Must(platformcontrol.BuildExpectedConsumerSet(platformcontrol.ExpectedConsumerSetBuildRequest{ReleaseSetID: compiled.ReleaseArtifact.ID, ArtifactReleaseID: release.ID, ArtifactKind: child.ArtifactKind, ScopeKey: "global", Generation: child.Generation, Revision: revision, Topology: topology}))(t)
			testkit.NoErr(t, testkit.Err(state.CreatePlatformExpectedConsumerSet(set)))
			if !report {
				continue
			}
			for _, member := range platformcontrol.ProjectExpectedConsumerOwners(set).Consumers {
				now := time.Now().UTC()
				keys := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "key", Keys: map[string]string{"key": "synthetic-source-identity"}}
				claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "test", Component: member.Component, NodeID: member.NodeID, ScopeKey: "global", ArtifactKinds: []string{child.ArtifactKind}}
				token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(keys, claims, now, time.Minute))(t)
				claims = testkit.Must(platformcontrol.ParsePlatformComponentIdentity(keys, token, now))(t)
				h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: member.ConsumerID, Component: member.Component, NodeID: member.NodeID, ArtifactKind: child.ArtifactKind, ScopeKey: "global", ReleaseSetID: compiled.ReleaseArtifact.ID, ExpectedConsumerSetID: set.ID, FencingToken: release.FencingToken, ProtocolVersion: "v1", SchemaVersion: "v1", Sequence: revision, IssuedAt: now, Nonce: fmt.Sprintf("%032d", revision), GenerationSequence: child.GenerationSequence, DesiredGeneration: child.Generation, ActualGeneration: child.Generation, LKGGeneration: child.Generation, ApplyStatus: "applied", ProbeStatus: "passed"}
				h.EvidenceHash = testkit.Must(platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h))(t)
				testkit.NoErr(t, testkit.Err(state.AcceptTrustedPlatformConsumerHeartbeat(claims, set.ID, h, now, platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})))
			}
		}
	}
	prepare(gray, "edge-group-test-a", true)
	assertSource := func(release model.PlatformArtifactRelease, wantReason platformconfig.DispatchReason) {
		t.Helper()
		reads := map[string]int{}
		reader := newConsumerArtifactReader(func(id string) (model.PlatformArtifact, error) {
			reads[id]++
			return state.GetPlatformArtifact(id)
		})
		observed, found, err := server.edgeRouteIntentSnapshotFromTrafficReleaseWithReader("edge-group-test-a", reader)
		testkit.Require(t, !(err != nil || !found), "route observation unavailable", err)
		for _, child := range []model.PlatformArtifact{compiled.RouteArtifact, compiled.DNSArtifact, compiled.TLSArtifact} {
			testkit.Requiref(t, reads[child.ID] == 1, "route observation reread child %s: %v", child.ArtifactKind, reads)
		}
		r := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id=edge-group-test-a", token, nil)
		if r.Code != 200 {
			t.Fatal(r.Code, r.Body.String())
		}
		var snapshot model.EdgeRouteIntentSnapshot
		mustDecodeJSON(t, r, &snapshot)
		if got := r.Header().Values("X-Fugue-Route-Dispatch"); len(got) != 1 || got[0] != "direct" {
			t.Fatal("non-deployment route must advance directly", got)
		}
		if got := r.Header().Get("X-Fugue-Route-Dispatch-Reason"); got != string(wantReason) {
			t.Fatalf("dispatch reason = %q, want %q", got, wantReason)
		}
		testkit.Require(t, equalJSONProjection(t, observed, snapshot), "request-scoped artifact reads changed route projection")
		testkit.Require(t, !(r.Header().Get("X-Fugue-Route-Intent-Source") != "traffic-release" || snapshot.TrafficRelease == nil || snapshot.TrafficRelease.ReleaseID != release.ID || snapshot.Generation != compiled.RouteArtifact.Generation), "wrong release selected")
		ledger := edgecontrol.NewMemoryGroupShadowLedger()
		compiler := edgecontrol.GroupShadowCompiler{Inventory: projectionInventory{time.Now().UTC()}, Ledger: ledger}
		batch, err := compiler.Reconcile(context.Background(), snapshot, []string{"edge-group-test-a"})
		testkit.Requiref(t, !(err != nil || batch.Succeeded != 1), "group execution rejected source: %+v %v", batch, err)
		head, _, err := ledger.Head(context.Background(), "edge-group-test-a")
		testkit.Require(t, !(err != nil || head.Bundle == nil || trafficbinding.ValidateGroup(head.Bundle.TrafficRelease, "edge-group-test-a", true) != nil), "group lost authorized provenance")
		keys := platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "dns", Keys: map[string]string{"dns": "synthetic-dns-serving-selection"}}
		server.auth.PlatformComponentIdentityKeyring = keys
		dnsToken := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(keys, platformcontrol.PlatformComponentIdentityClaims{CredentialID: "dns-reader", Component: model.PlatformConsumerComponentDNSServer, NodeID: "dns-a", ScopeKey: "global", ArtifactKinds: []string{model.PlatformArtifactKindDNSAnswerBundle}}, time.Now().UTC(), time.Minute))(t)
		response := performJSONRequest(t, server, http.MethodGet, "/v1/platform-state/consumers/assignment?serving_only=true", dnsToken, nil)
		var serving model.PlatformConsumerAssignmentResponse
		mustDecodeJSON(t, response, &serving)
		if response.Code != 200 || len(serving.Assignments) != 1 || serving.Assignments[0].ArtifactReleaseID != release.ID {
			t.Fatal("DNS and Group Authority selected different releases", response.Code, response.Body.String())
		}
	}
	assertSource(gray, platformconfig.NoDistinctPredecessor)
	shadow := compile("shadow", "shadow.example.test")
	if _, _, _, _, err = state.ReleasePlatformArtifact(shadow.ReleaseArtifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, principal); err != nil {
		t.Fatal(err)
	}
	assertSource(gray, platformconfig.NoDistinctPredecessor)
	// A latest topology removing this group cannot resurrect an older set.
	prepare(gray, "edge-group-test-b", false)
	if _, found, err := server.edgeRouteIntentSnapshotFromTrafficRelease("edge-group-test-a"); !found || err == nil {
		t.Fatal("removed group resurrected")
	}
	prepare(gray, "edge-group-test-a", true)
	_, _, _, _, err = state.VerifyPlatformArtifactReleaseLKG(gray.ID, model.PlatformArtifactVerifyLKGRequest{FencingToken: gray.FencingToken, AllowInitialLKG: true, Reason: "verified initial gray", Evidence: model.PlatformArtifactVerificationEvidence{ConsumerConvergence: true, LocalProbe: true, PlatformEvidence: true, WatchWindow: true, BaselineMonotonic: true, DatabaseRollbackCompatible: true, EvidenceRefs: []string{"synthetic-bootstrap"}}}, principal)
	mustNoErr(t, err)
	// Without an applicable full release, unselected groups retain their
	// existing executor cache; neither member nor standalone LKG is republished.
	unselected := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id=edge-group-test-b", token, nil)
	if unselected.Code != 503 || unselected.Header().Get("X-Fugue-Route-Intent-Generation") != "" {
		t.Fatal("gray verification changed unselected serving", unselected.Body.String())
	}
	var full model.PlatformArtifactRelease
	readsDuringPromotion := 0
	observed, found, err := server.edgeRouteIntentSnapshotFromTrafficReleaseWithReader("edge-group-test-a", func(id string) (model.PlatformArtifact, error) {
		readsDuringPromotion++
		if full.ID == "" {
			_, full, _, _, err = state.ReleasePlatformArtifact(compiled.ReleaseArtifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "full", IdempotencyKey: "full"}, principal)
			mustNoErr(t, err)
			prepare(full, "edge-group-test-a", false)
		}
		return state.GetPlatformArtifact(id)
	})
	testkit.Require(t, !(err != nil || !found || observed.TrafficRelease == nil || observed.TrafficRelease.ReleaseID != full.ID || readsDuringPromotion < 6), "publication change returned stale source or did not revalidate", err, observed, readsDuringPromotion)
	assertSource(full, platformconfig.OutsideStagedRollout)
	// A gray->full promotion shares snapshot.Generation; If-None-Match matching
	// that generation must not return 304 and hide the updated TrafficRelease.
	condReq := httptest.NewRequest(http.MethodGet, "/v1/edge/route-intents?edge_group_id=edge-group-test-a", nil)
	condReq.Header.Set("Authorization", "Bearer "+token)
	condReq.Header.Set("If-None-Match", edgeRouteBundleETag(compiled.RouteArtifact.Generation))
	condRec := httptest.NewRecorder()
	server.Handler().ServeHTTP(condRec, condReq)
	testkit.Requiref(t, condRec.Code == http.StatusOK, "expected 200 for traffic-release snapshot with matching generation ETag, got %d body=%s", condRec.Code, condRec.Body.String())
	var condSnapshot model.EdgeRouteIntentSnapshot
	mustDecodeJSON(t, condRec, &condSnapshot)
	testkit.Requiref(t, condSnapshot.TrafficRelease != nil && condSnapshot.TrafficRelease.ReleaseID == full.ID && condSnapshot.TrafficRelease.ReleaseChannel == "full", "expected full TrafficRelease on conditional GET, got %+v", condSnapshot.TrafficRelease)
	compiled = compile("next-candidate", "next.example.test")
	_, newGray, _, _, err := state.ReleasePlatformArtifact(compiled.ReleaseArtifact.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "gray", CanaryRuleRef: "cohort=first", IdempotencyKey: "new-canary"}, principal)
	mustNoErr(t, err)
	prepare(newGray, "edge-group-test-a", false)
	// Promotion did not verify the full predecessor. It cannot authorize a hold.
	assertSource(newGray, platformconfig.NoDistinctPredecessor)
	server.bundleRevokedKeyIDs = append(server.bundleRevokedKeyIDs, compiled.RouteArtifact.Provenance.KeyID)
	result := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id=edge-group-test-a", token, nil)
	if result.Code != 503 {
		t.Fatal("invalid selected release fell back", result.Code, result.Body.String())
	}
}
