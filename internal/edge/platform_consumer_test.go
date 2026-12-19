package edge

import (
	"bytes"
	"context"
	"encoding/json"
	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgegroupfront"
	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformsafety"
	"fugue/internal/routeartifact"
	"fugue/internal/testkit"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestEdgePlatformShadowPreservesServingAndChecksBindings(t *testing.T) {
	for _, scenario := range []string{"legacy", "retained partition metadata", "query strategy", "compiled placement", "compiled placement and cache", "compiled domain TLS", "shadow Edge selection", "unassigned member", "serving unavailable", "expired reader"} {
		t.Run(scenario, func(t *testing.T) { testEdgePlatformShadowPreservesServingAndChecksBindings(t, scenario) })
	}
}

func TestValidatePlatformCandidateIndexIsDeterministicAndRejectsEmpty(t *testing.T) {
	compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: "candidate", Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", PathPrefix: "/api", UpstreamURL: "http://origin.example.test:8080", Enabled: true}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy"}})
	mustNoErr(t, err)
	first, err := validatePlatformCandidateIndex(compiled.RouteArtifact, "edge-group-test")
	mustNoErr(t, err)
	second, err := validatePlatformCandidateIndex(compiled.RouteArtifact, "edge-group-test")
	testkit.Requiref(t, !(err != nil || first != second), "non-deterministic index: %s %s %v", first, second, err)
	compiled.RouteArtifact.Content["routes"] = []platformconfig.CompiledRoute{}
	testkit.WantErr(t, testkit.Err(validatePlatformCandidateIndex(compiled.RouteArtifact, "edge-group-test")), "empty candidate index accepted")
}

func TestShadowEdgeGrantsMatchSignedPolicyAndRouteOwner(t *testing.T) {
	constraint := platformconfig.EdgeSelectionConstraint{TenantID: "tenant-a", Hostname: "app.example.test", AllowedPoolIDs: []string{"pool-public"}, RequiredCapabilities: []string{"http", "tls"}, MinCandidates: 1, FactMaxAgeSeconds: 60}
	grant := edgetopology.RouteGrant{TenantID: constraint.TenantID, Hostname: constraint.Hostname, AllowedPoolIDs: constraint.AllowedPoolIDs, RequiredCapabilities: constraint.RequiredCapabilities, MinCandidates: 1, FactMaxAgeSeconds: 60, RequiredRouteDigestsByCell: map[string][]string{"cell-a": {"sha256:" + strings.Repeat("a", 64)}}}
	fixture := func() platformRouteCandidatePayload {
		return platformRouteCandidatePayload{Policy: platformconfig.PolicySnapshot{EdgeSelectionConstraints: []platformconfig.EdgeSelectionConstraint{constraint}}, EdgeSelectionGrants: []edgetopology.RouteGrant{grant}, Routes: []platformconfig.CompiledRoute{{RouteIntent: platformconfig.RouteIntent{Hostname: constraint.Hostname, TenantID: constraint.TenantID}}}}
	}
	testkit.Require(t, routeartifact.GrantsMatchPolicy(fixture()), "matching signed grant was rejected")
	for name, mutate := range map[string]func(*platformRouteCandidatePayload){
		"missing grant": func(p *platformRouteCandidatePayload) { p.EdgeSelectionGrants = nil },
		"wrong tenant":  func(p *platformRouteCandidatePayload) { p.Routes[0].TenantID = "tenant-b" },
		"broader pool": func(p *platformRouteCandidatePayload) {
			p.EdgeSelectionGrants[0].AllowedPoolIDs = []string{"pool-other"}
		},
		"missing proof": func(p *platformRouteCandidatePayload) { p.EdgeSelectionGrants[0].RequiredRouteDigestsByCell = nil },
		"invalid digest": func(p *platformRouteCandidatePayload) {
			p.EdgeSelectionGrants[0].RequiredRouteDigestsByCell = map[string][]string{"cell-a": {"sha256:" + strings.Repeat("z", 64)}}
		},
		"extra path": func(p *platformRouteCandidatePayload) { p.Routes = append(p.Routes, p.Routes[0]) },
	} {
		t.Run(name, func(t *testing.T) {
			payload := fixture()
			mutate(&payload)
			testkit.Require(t, !routeartifact.GrantsMatchPolicy(payload), "inconsistent shadow grant accepted")
		})
	}
	platform := fixture()
	platform.Policy.EdgeSelectionConstraints[0].OwnerKind = "platform"
	platform.Policy.EdgeSelectionConstraints[0].TenantID = ""
	platform.EdgeSelectionGrants[0].OwnerKind = "platform"
	platform.EdgeSelectionGrants[0].TenantID = ""
	platform.Routes[0].TenantID = ""
	platform.Routes[0].Kind = model.EdgeRouteKindPlatform
	testkit.Require(t, routeartifact.GrantsMatchPolicy(platform), "explicit platform service grant rejected")
	for _, kind := range []string{model.EdgeRouteKindPlatformRoute, model.EdgeRouteKindControlPlaneAPI, "control-plane-mesh"} {
		platform.Routes[0].Kind = kind
		testkit.Requiref(t, routeartifact.GrantsMatchPolicy(platform), "platform service subtype %q rejected", kind)
	}
	platform.Routes[0].AppID = "app-a"
	testkit.Require(t, !routeartifact.GrantsMatchPolicy(platform), "platform grant authorized an application route")
}

func testEdgePlatformShadowPreservesServingAndChecksBindings(t *testing.T, scenario string) {
	keyring := bundleauth.NewKeyring("synthetic-platform-key", "signer", "", "", nil)
	request := platformconfig.CompileRequest{Intent: platformconfig.PlatformIntent{Generation: "intent-1", Scope: "global", Routes: []platformconfig.RouteIntent{{Hostname: "app.example.test", UpstreamURL: "http://origin.example.test:8080", Enabled: true}}}, Policy: platformconfig.PolicySnapshot{Generation: "policy-1", Scope: "global", MinimumHealthyEdges: 1, MaxStaleSeconds: 86400}}
	if scenario == "query strategy" {
		request.Policy.DNSQueryPolicy = &platformconfig.DNSQueryPolicy{RankingMode: "active", PreferenceMode: "runtime_locality", ECSEnabled: true, ExplorationPercent: 5, SwitchCooldownSeconds: 1800, MinimumTTLSeconds: 60, MaximumTTLSeconds: 120}
	}
	if scenario != "legacy" {
		captured := time.Now().UTC()
		expires := captured.Add(time.Hour)
		request.Intent.Routes[0].RuntimeID = "runtime-a"
		request.Intent.Routes[0].OriginRef = "origin-a"
		request.RuntimeSnapshot = platformconfig.RuntimeSnapshot{CapturedAt: &captured, Origins: []platformconfig.OriginObservation{{Ref: "origin-a", ObservedAt: captured, Status: model.EdgeRouteStatusActive, RuntimeID: "runtime-a", RuntimeType: "managed", RuntimeEdgeGroupID: "group-a", RuntimeClusterNode: "node-a"}}}
		request.Policy.RouteConstraints = []platformconfig.RoutePolicyConstraint{{ID: "route-policy-a", Hostname: "app.example.test", RoutePolicy: model.EdgeRoutePolicyEnabled, Enabled: true, MinHealthyEdgeNodes: 2, ExcludedEdgeIDs: []string{"edge-excluded"}, ExcludedEdgeGroupIDs: []string{"group-excluded"}, ExclusionReason: "maintenance", ExclusionExpiresAt: &expires}}
	}
	if scenario == "compiled placement and cache" {
		request.Intent.CachePolicies = []model.CachePolicy{{ID: "assets", Kind: model.CachePolicyKindStaticAssets, HostnameScope: "app.example.test", TTLSeconds: 60, MethodAllowlist: []string{"GET", "HEAD"}}}
		request.Intent.Routes[0].CachePolicyID = "assets"
		request.Intent.Routes[0].CacheNamespace = "app_gen1"
	}
	if scenario == "compiled domain TLS" {
		route := &request.Intent.Routes[0]
		route.AppID, route.TenantID = "app", "tenant"
		request.Intent.TLS = []platformconfig.TLSIntent{{Hostname: route.Hostname, Policy: "custom-domain", AppID: route.AppID, TenantID: route.TenantID, DomainRef: "domain-ref"}}
		original := request.RuntimeSnapshot.CapturedAt.Add(-24 * time.Hour)
		request.RuntimeSnapshot.TLSDomains = []platformconfig.TLSDomainObservation{{Ref: "domain-ref", Hostname: route.Hostname, AppID: route.AppID, TenantID: route.TenantID, Status: "verified", TLSStatus: "ready", VerifiedAt: &original, TLSReadyAt: &original}}
	}
	if scenario == "shadow Edge selection" {
		route := &request.Intent.Routes[0]
		route.AppID, route.TenantID = "app", "tenant"
		request.Intent.EdgeTopology = &edgetopology.Intent{SchemaVersion: edgetopology.SchemaVersion, Cells: []edgetopology.AuthorityCell{{ID: "cell-a", LegacyGroupID: "edge-group-test"}}, Pools: []edgetopology.ServingPool{{ID: "pool-public"}}, Edges: []edgetopology.Edge{{ID: "edge-a", AuthorityCellID: "cell-a", ServingPoolIDs: []string{"pool-public"}, Capabilities: []string{"http", "tls"}, FailureDomains: map[string]string{"host": "host-a"}}, {ID: "edge-b", AuthorityCellID: "cell-a", ServingPoolIDs: []string{"pool-public"}, Capabilities: []string{"http", "tls"}, FailureDomains: map[string]string{"host": "host-b"}}}}
		request.Intent.DNS = []platformconfig.DNSIntent{{Hostname: route.Hostname, AppID: "app", TenantID: "tenant", Type: "FUGUE_APP", Values: []string{"app"}, TTL: 60, Application: &platformconfig.DNSApplicationIntent{IPv4Policy: "ipv4_only", IPv6Policy: "ipv4_only", TTLPolicy: "record", FallbackPolicy: "fail_closed"}}}
		request.Policy.DNSReadiness = &platformconfig.DNSReadinessPolicy{ProbeIntervalSeconds: 30, ProbeTimeoutSeconds: 1, FactFreshnessSeconds: 120, MaxConcurrency: 2, MaxProbes: 16}
		request.Policy.EdgeSelectionConstraints = []platformconfig.EdgeSelectionConstraint{{TenantID: "tenant", Hostname: route.Hostname, AllowedPoolIDs: []string{"pool-public"}, RequiredCapabilities: []string{"http", "tls"}, MinCandidates: 2, FactMaxAgeSeconds: 60}}
		compiledRoutes := testkit.Must(platformconfig.ResolveRouteOrigins(request.Intent.Routes, request.RuntimeSnapshot, request.Policy))(t)
		compiledRoutes = testkit.Must(platformconfig.ApplyRoutePolicyConstraints(compiledRoutes, request.Policy, request.RuntimeSnapshot.CapturedAt))(t)
		digest := testkit.Must(platformconfig.DNSPlacementInputDigest(request.Intent.DNS[0], compiledRoutes, request.Policy))(t)
		captured := *request.RuntimeSnapshot.CapturedAt
		request.RuntimeSnapshot.DNSPlacements = []platformconfig.DNSPlacementObservation{{InputDigest: digest, CheckedAt: captured, Status: "resolved", TargetTTL: 60, Candidates: []platformconfig.DNSPlacementCandidate{{EdgeID: "edge-a", EdgeGroupID: "edge-group-test", ServingGeneration: "serving", ObservedAt: captured, ValidUntil: captured.Add(time.Minute), Healthy: true, RouteReady: true, TLSReady: true, A: []string{"8.8.8.8"}}, {EdgeID: "edge-b", EdgeGroupID: "edge-group-test", ServingGeneration: "serving", ObservedAt: captured, ValidUntil: captured.Add(time.Minute), Healthy: true, RouteReady: true, TLSReady: true, A: []string{"8.8.4.4"}}}}}
	}
	if scenario == "retained partition metadata" {
		route := &request.Intent.Routes[0]
		route.AppID, route.TenantID = "app-a", "tenant-a"
		request.RuntimeSnapshot.IsolateTrafficAvailability = true
		request.Policy.TrafficConstraints = []platformconfig.TrafficPolicyConstraint{{ID: "traffic-a", AppID: "app-a", TenantID: "tenant-a", Mode: "single", StableReleaseID: "release-a", StableWeight: 100}}
		request.RuntimeSnapshot.Releases = []platformconfig.ReleaseObservation{{ID: "release-a", AppID: "app-a", TenantID: "tenant-a", ObservedAt: *request.RuntimeSnapshot.CapturedAt, Status: model.EdgeRouteStatusActive, UpstreamURL: route.UpstreamURL}}
		old := testkit.Must(platformconfig.Compile(request))(t)
		var previous []platformconfig.CompiledRoute
		raw, _ := json.Marshal(old.RouteArtifact.Content["routes"])
		mustNoErr(t, json.Unmarshal(raw, &previous))
		digest := testkit.Must(platformconfig.TrafficPartitionInputDigest(request.Intent, request.Policy, route.TenantID, route.AppID))(t)
		request.RuntimeSnapshot.RetainedTrafficPartitions = []platformconfig.RetainedTrafficPartition{{AppID: route.AppID, TenantID: route.TenantID, InputDigest: digest, Source: model.PlatformPublicationPrecondition{ArtifactID: "parent-old", ContentHash: "sha256:" + strings.Repeat("a", 64), ReleaseID: "full-old", FencingToken: 1}, RouteArtifactID: "routes-old", RouteArtifactDigest: "sha256:" + strings.Repeat("b", 64), ObservedAt: *request.RuntimeSnapshot.CapturedAt, ExpiresAt: request.RuntimeSnapshot.CapturedAt.Add(time.Hour), Routes: previous}}
		request.RuntimeSnapshot.Releases[0].Status = model.EdgeRouteStatusUnavailable
	}
	compiled, err := platformconfig.Compile(request)
	mustNoErr(t, err)
	a := compiled.RouteArtifact
	a.ID, a.ScopeKey, a.Status, a.GenerationSequence = "route-candidate", "global", model.PlatformArtifactStatusValidated, 1
	a.ContentHash, err = platformconfig.Digest(a.Content)
	mustNoErr(t, err)
	a, err = platformsafety.SignPlatformArtifact(a, keyring)
	mustNoErr(t, err)
	assignment := model.PlatformConsumerAssignment{ExpectedConsumerSetID: "route-set", ArtifactReleaseID: "release-1", ReleaseSetID: "release-set-1", ArtifactID: a.ID, ArtifactKind: a.ArtifactKind, ScopeKey: "global", Revision: 1, ExpectedGeneration: a.Generation, ContentHash: a.ContentHash, GenerationSequence: 1, FencingToken: 1, ReleaseChannel: "shadow"}
	original := edgePlatformCandidate{Artifact: a, Assignment: assignment, Release: model.PlatformArtifactRelease{ID: "release-1", ArtifactID: "release-set-1", ArtifactKind: model.PlatformArtifactKindReleaseSet, Generation: a.Metadata["release_set_generation"], ScopeKey: "global", ReleaseChannel: "shadow", Status: model.PlatformArtifactReleaseStatusActive, FencingToken: 1}}
	parent := platformconfig.BuildReleaseSetArtifact(compiled.ReleaseSet, []string{a.ID, "dns-candidate", "tls-candidate"}, time.Now().UTC())
	parent.ID, parent.ScopeKey, parent.Status, parent.GenerationSequence = "release-set-1", "global", model.PlatformArtifactStatusValidated, 1
	parent.ContentHash, _ = platformconfig.Digest(parent.Content)
	parent, err = platformsafety.SignPlatformArtifact(parent, keyring)
	mustNoErr(t, err)
	var candidate edgePlatformCandidate
	reset := func() {
		raw, _ := json.Marshal(original)
		candidate = edgePlatformCandidate{}
		mustNoErr(t, json.Unmarshal(raw, &candidate))
	}
	reset()
	reports := 0
	lastSequence := int64(0)
	loseReceipt := false
	var onDownload func()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/platform-state/consumers/identity":
			testkit.Check(t, r.Header.Get("Authorization") == "Bearer pod-token", "identity credential mismatch")
			json.NewEncoder(w).Encode(map[string]any{"token": "component-token", "expires_at": time.Now().Add(time.Minute), "component": "edge-worker", "node_id": "edge-node", "scope_key": "global", "artifact_kinds": []string{a.ArtifactKind}})
		case "/v1/platform-state/consumers/assignment":
			testkit.Check(t, r.Header.Get("Authorization") == "Bearer component-token", "assignment credential mismatch")
			if r.URL.Query().Get("serving_only") == "true" {
				if scenario == "serving unavailable" || scenario == "expired reader" {
					w.WriteHeader(http.StatusServiceUnavailable)
				} else {
					w.WriteHeader(http.StatusNotFound)
				}
				return
			}
			json.NewEncoder(w).Encode(model.PlatformConsumerAssignmentResponse{Assignments: []model.PlatformConsumerAssignment{assignment}})
		case "/v1/platform-state/consumers/artifacts/release-set-1":
			json.NewEncoder(w).Encode(map[string]any{"artifact": parent, "assignment": candidate.Assignment, "release": candidate.Release})
		case "/v1/platform-state/consumers/artifacts/route-candidate":
			if onDownload != nil {
				onDownload()
			}
			testkit.Check(t, r.URL.Query().Get("expected_consumer_set_id") == "route-set", "expected set missing")
			json.NewEncoder(w).Encode(candidate)
		case "/v1/platform-state/consumers/shadow-heartbeat":
			testkit.Check(t, r.Header.Get("Authorization") == "Bearer component-token", "heartbeat credential mismatch")
			var h platformcontrol.PlatformConsumerHeartbeatEnvelope
			if err := json.NewDecoder(r.Body).Decode(&h); err != nil {
				t.Error(err)
				w.WriteHeader(400)
				return
			}
			hash, _ := platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h)
			testkit.Checkf(t, !(!slices.Contains(h.CompatibilityCapabilities, platformcontrol.TrafficReleaseCapabilityV1) || h.Sequence <= lastSequence || hash != h.EvidenceHash || h.ApplyStatus != "staged" || h.ProbeStatus != "shadow_validated" || h.ActualGeneration != "" || h.LKGGeneration != "" || h.ServingLKG || h.LKGExpired), "false shadow evidence: %+v", h)
			lastSequence = h.Sequence
			reports++
			if loseReceipt {
				w.WriteHeader(503)
				return
			}
			json.NewEncoder(w).Encode(model.PlatformConsumerHeartbeatResponse{Consumer: model.PlatformConsumerInstance{IdentityVerified: true, ConsumerID: h.ConsumerID, Sequence: h.Sequence, ExpectedConsumerSetID: h.ExpectedConsumerSetID, EvidenceHash: h.EvidenceHash}})
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
			w.WriteHeader(404)
		}
	}))
	defer server.Close()
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	cache := filepath.Join(dir, "routes.json")
	mustNoErr(t, os.WriteFile(tokenFile, []byte("pod-token"), 0600))
	servingBytes := []byte("existing-serving-cache")
	mustNoErr(t, os.WriteFile(cache, servingBytes, 0600))
	create := func() *Service {
		s := NewService(config.EdgeConfig{APIURL: server.URL, EdgeID: "edge-node", EdgeGroupID: "edge-group-test", CachePath: cache, BundleSigningKey: "synthetic-platform-key", BundleSigningKeyID: "signer"}, log.New(io.Discard, "", 0))
		s.PlatformTokenFile = tokenFile
		s.recordSyncSuccess(testBundle("legacy-serving"), "etag", time.Now(), false)
		return s
	}
	s := create()
	if scenario == "unassigned member" || scenario == "serving unavailable" || scenario == "expired reader" {
		projection := testkit.Must(routeartifact.ProjectRelease(parent, a, assignment, original.Release, keyring))(t)
		bundle, _ := s.Bundle()
		bundle.TrafficRelease = projection.TrafficRelease
		bundle.TrafficRelease.ReleaseChannel = model.PlatformArtifactReleaseChannelFull
		if scenario == "expired reader" {
			s.Config.MaxStale = time.Hour
			bundle.ValidUntil = time.Now().Add(-2 * time.Hour)
		}
		s.recordSyncSuccess(bundle, "etag", time.Now(), false)
		index := s.currentRouteIndex()
		s.syncPlatformConsumersOnce(context.Background())
		want := 1
		if scenario == "serving unavailable" {
			want = 0
		}
		testkit.Requiref(t, reports == want, "consumer enrollment reports=%d want=%d", reports, want)
		testkit.Require(t, !(scenario == "unassigned member" && s.Status().PlatformCandidate.State != "shadow_verified"), "new member stopped capability enrollment after loading another member's group bundle")
		if scenario == "expired reader" {
			status := s.Status()
			testkit.Require(t, status.PlatformCandidate.State == "shadow_verified", "expired cache prevented independent staging")
			testkit.Require(t, !status.Healthy && status.MaxStaleExceeded, "staging made the expired serving cache healthy")
		}
		testkit.Require(t, s.currentRouteIndex() == index, "capability observation changed serving route index")
		if got, err := os.ReadFile(cache); err != nil || !bytes.Equal(got, servingBytes) {
			t.Fatal("capability observation changed positive cache")
		}
		return
	}
	servingIndex := s.currentRouteIndex()
	ctx := context.Background()
	mustNoErr(t, s.SyncPlatformShadowOnce(ctx))
	testkit.Require(t, s.Status().PlatformCandidate.State == "shadow_verified", s.Status().PlatformCandidate)
	testkit.Require(t, s.Status().PlatformCandidate.RouteIndexDigest != "", "candidate route index digest was not recorded")
	staged, _ := os.ReadFile(cache + ".platform-shadow.json")
	var persisted edgePlatformCandidate
	mustNoErr(t, json.Unmarshal(staged, &persisted))
	gotContent, _ := json.Marshal(persisted.Artifact.Content)
	wantContent, _ := json.Marshal(candidate.Artifact.Content)
	testkit.Require(t, bytes.Equal(gotContent, wantContent), "candidate persistence lost compiled fields or cache policy")
	testkit.Requiref(t, persisted.RouteIndexDigest == s.Status().PlatformCandidate.RouteIndexDigest, "candidate route index digest was not persisted: file=%q status=%q", persisted.RouteIndexDigest, s.Status().PlatformCandidate.RouteIndexDigest)
	resignCandidate := func() {
		t.Helper()
		var err error
		candidate.Artifact.ContentHash, err = platformconfig.Digest(candidate.Artifact.Content)
		mustNoErr(t, err)
		candidate.Artifact, err = platformsafety.SignPlatformArtifact(candidate.Artifact, keyring)
		mustNoErr(t, err)
		assignment.ContentHash = candidate.Artifact.ContentHash
		candidate.Assignment = assignment
	}
	checkServing := func() {
		t.Helper()
		raw, _ := os.ReadFile(cache)
		b, _ := s.Bundle()
		testkit.Require(t, !(!bytes.Equal(raw, servingBytes) || b.Version != "legacy-serving" || s.currentRouteIndex() != servingIndex), "shadow changed serving cache or routes")
	}
	for _, tc := range []struct {
		name   string
		mutate func()
	}{
		{"signature", func() { candidate.Artifact.Provenance.Signature = "tampered" }},
		{"kind", func() { candidate.Artifact.ArtifactKind = model.PlatformArtifactKindDNSAnswerBundle }},
		{"scope", func() { candidate.Artifact.ScopeKey = "other" }},
		{"sequence", func() { candidate.Artifact.GenerationSequence++ }},
		{"release", func() { candidate.Release.ArtifactID = "other" }},
		{"assignment", func() { candidate.Assignment.ExpectedConsumerSetID = "other" }},
		{"unknown compiled route field", func() {
			candidate.Artifact.Content["routes"].([]any)[0].(map[string]any)["runtime_unknown"] = true
			resignCandidate()
		}},
		{"missing explicit enabled", func() {
			delete(candidate.Artifact.Content["routes"].([]any)[0].(map[string]any), "enabled")
			resignCandidate()
		}},
		{"invalid compiled placement type", func() {
			candidate.Artifact.Content["routes"].([]any)[0].(map[string]any)["runtime_cluster_node"] = true
			resignCandidate()
		}},
		{"unknown cache reference", func() {
			candidate.Artifact.Content["routes"].([]any)[0].(map[string]any)["cache_policy_id"] = "missing-policy"
			resignCandidate()
		}},
		{"cache scope mismatch", func() {
			route := candidate.Artifact.Content["routes"].([]any)[0].(map[string]any)
			route["cache_policy_id"], route["cache_namespace"] = "assets", "app_gen1"
			candidate.Artifact.Content["cache_policies"] = []model.CachePolicy{{ID: "assets", Kind: model.CachePolicyKindStaticAssets, HostnameScope: "other.example.test"}}
			resignCandidate()
		}},
		{"unknown payload", func() {
			candidate.Artifact.Content["unknown"] = true
			candidate.Artifact.ContentHash, _ = platformconfig.Digest(candidate.Artifact.Content)
			candidate.Artifact, _ = platformsafety.SignPlatformArtifact(candidate.Artifact, keyring)
			assignment.ContentHash = candidate.Artifact.ContentHash
			candidate.Assignment = assignment
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset()
			tc.mutate()
			testkit.Require(t, s.SyncPlatformShadowOnce(ctx) != nil, "invalid candidate accepted")
			after, _ := os.ReadFile(cache + ".platform-shadow.json")
			testkit.Require(t, !(reports != 1 || !bytes.Equal(staged, after)), "invalid candidate overwrote staged state or reported")
			checkServing()
			assignment = original.Assignment
		})
	}
	reset()
	loseReceipt = true
	testkit.Require(t, s.SyncPlatformShadowOnce(ctx) != nil, "lost receipt ignored")
	loseReceipt = false
	first := lastSequence
	s = create()
	servingIndex = s.currentRouteIndex()
	mustNoErr(t, s.SyncPlatformShadowOnce(ctx))
	testkit.Require(t, !(lastSequence <= first || reports != 3), "restart replayed cursor")
	checkServing()
	// Unknown activation must stop before any request; inactive slots must not
	// report node-wide facts. Recheck the CAS generation after downloading too.
	s.Config.EdgeGroupID = "edge-group-test"
	s.Config.EdgeSlot = "a"
	activation := filepath.Join(dir, "activation.json")
	s.RouteBundleSource = RouteBundleSourceConfig{URL: "http://authority.example.test/v1/edge/routes", CandidateURL: "http://authority.example.test/v1/edge/candidate-routes", TokenFile: tokenFile, VerifierKeyringFile: filepath.Join(dir, "verifier.json"), ActivationStateFile: activation}
	testkit.Require(t, s.SyncPlatformShadowOnce(ctx) != nil, "unknown activation authorized reporting")
	testkit.NoErr(t, testkit.Err(edgegroupfront.ApplyActivationCAS(activation, edgegroupfront.ActivationCASRequest{Operation: edgegroupfront.ActivationOperationInit, GroupID: "edge-group-test", ExpectedSlot: "b", TargetSlot: "b", Reason: "platform shadow activation test", BundleGeneration: "legacy-serving", WorkerSourceCommit: strings.Repeat("1", 40), WorkerImageDigest: "sha256:" + strings.Repeat("a", 64)}, time.Now())))
	mustNoErr(t, s.SyncPlatformShadowOnce(ctx))
	testkit.Require(t, reports == 3, "inactive worker reported")
	s.Config.EdgeSlot = "b"
	onDownload = func() { testkit.CheckNoErr(t, os.WriteFile(activation, []byte("corrupt"), 0600)) }
	testkit.Require(t, s.SyncPlatformShadowOnce(ctx) != nil, "activation changed during download accepted")
	testkit.Require(t, reports == 3, "displaced worker reported")
	onDownload = nil
	s.RouteBundleSource = RouteBundleSourceConfig{}
	mustNoErr(t, os.WriteFile(cache+".platform-shadow.json", []byte("corrupt"), 0600))
	testkit.Require(t, s.SyncPlatformShadowOnce(ctx) != nil, "corrupt cursor reset")
	checkServing()
}
