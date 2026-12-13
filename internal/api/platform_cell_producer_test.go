package api

import (
	"context"
	"encoding/json"
	"fmt"
	"fugue/internal/edgetopology"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/platformcontrol"
	"fugue/internal/platformproducer"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func cellProducerFixture(t *testing.T, s *Server, cell string) platformproducer.Policy {
	return cellProducerRoleFixture(t, s, cell, "")
}

func cellProducerRoleFixture(t *testing.T, s *Server, cell, role string) platformproducer.Policy {
	t.Helper()
	scope := platformconfig.AuthorityCellScope(cell)
	intent := platformconfig.PlatformIntent{SchemaVersion: platformconfig.SchemaVersion, Scope: scope, AuthorityCellID: cell, Generation: "base-" + cell,
		EdgeTopology:       &edgetopology.Intent{SchemaVersion: edgetopology.SchemaVersion, Cells: []edgetopology.AuthorityCell{{ID: cell}}, Pools: []edgetopology.ServingPool{{ID: "pool-public"}}, Edges: []edgetopology.Edge{{ID: "edge-a", AuthorityCellID: cell, ServingPoolIDs: []string{"pool-public"}, Capabilities: []string{"http", "tls"}, FailureDomains: map[string]string{"host": "edge-a"}}}},
		DNSConsumers:       []platformconfig.DNSConsumerIntent{{NodeID: "dns-a", EdgeGroupID: cell, Zones: []string{"example.test"}, ProbeLabel: "probe", ProbeTTL: 60}},
		ApplicationDomains: &platformconfig.ApplicationDomainsIntent{AppBaseDomain: "example.test", CustomDomainBaseDomain: "dns.example.test", ReservedHostnames: []string{"api.example.test"}, DefaultDNSTTL: 60},
		Routes:             []platformconfig.RouteIntent{{Hostname: "api.example.test", Kind: model.EdgeRouteKindControlPlaneAPI, UpstreamKind: "url", UpstreamURL: "http://api:8080", Enabled: true}}}
	intent.PublicationRole = role
	if role == platformconfig.PublicationRoleCellRoutes {
		intent.DNSConsumers = nil
	}
	topology, err := platformconfig.TrafficConsumerTopologyFromIntent(intent)
	mustNoErr(t, err)
	digest, _ := platformconfig.Digest(topology)
	save := func(kind, scope, generation string, value any) model.PlatformArtifact {
		raw, _ := json.Marshal(value)
		content := map[string]any{}
		json.Unmarshal(raw, &content)
		a := testkit.Must(s.store.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: kind, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: scope}, Generation: generation, Content: content}))(t)
		a = testkit.Must(s.store.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "fixture-input", Pass: true}}))(t)
		return a
	}
	base := save(model.PlatformArtifactKindPlatformIntent, scope, intent.Generation, intent)
	dns, _, _ := pinnedDNSFixture()
	dns.Scope = scope
	dns.PublicationRole = role
	dns.AuthorityCellID = cell
	dns.ConsumerTopologyDigest = digest
	dns.Generation = "dns-" + cell
	dns.Cohorts = []platformconfig.TrafficRolloutCohort{{ID: "complete", EdgeGroupIDs: []string{cell}}}
	dns.DNSPlacementMode = platformconfig.DNSPlacementConsumerReadiness
	dns.DNSQueryPolicy = &platformconfig.DNSQueryPolicy{RankingMode: "active", PreferenceMode: "runtime_locality", MinimumTTLSeconds: 60, MaximumTTLSeconds: 120, OrderedProjection: &platformconfig.DNSOrderedProjection{DefaultOrder: model.DNSPhysicalOrder{Version: "physical-order-v1", OrderedEdgeIDs: []string{"edge-a", "edge-b"}}, Overrides: []platformconfig.DNSOrderOverride{}}}
	minimum, stale := 1, 300
	rules := []platformconfig.RoutePolicyConstraint{}
	states := []platformconfig.DNSRouteStateConstraint{}
	dns.MinimumHealthyEdges, dns.MaxStaleSeconds, dns.RouteConstraints, dns.DNSRouteStateConstraints = &minimum, &stale, &rules, &states
	if role == platformconfig.PublicationRoleCellRoutes {
		dns.Authorities, dns.Clients, dns.DNSReadiness, dns.DNSQueryPolicy = nil, nil, nil, nil
		dns.DNSPlacementMode = ""
		rules = []platformconfig.RoutePolicyConstraint{{ID: "cross-cell-availability", Hostname: "api.example.test", EdgeGroupID: "cell-other", MinHealthyEdgeNodes: 2, RoutePolicy: model.EdgeRoutePolicyEnabled, Enabled: true}}
	}
	pa := save(model.PlatformArtifactKindPolicySnapshot, scope, dns.Generation, dns)
	p := platformproducer.Policy{SchemaVersion: platformproducer.Schema, Generation: "producer-" + cell, AuthorityCellID: cell, Mode: "shadow", InputSource: "business-static-intent", TargetScope: scope, IntervalSeconds: 30, RefreshSeconds: 120, StaticIntentArtifactID: base.ID, StaticIntentDigest: base.ContentHash, DNSPolicyArtifactID: pa.ID, DNSPolicyDigest: pa.ContentHash, RequireApplicationDomains: true, RequireRouteDefaults: true, RequireDNSQueryPolicy: true}
	p.PublicationRole = role
	if role == platformconfig.PublicationRoleCellRoutes {
		p.RequireDNSQueryPolicy = false
	}
	ownerScope := testkit.Must(platformproducer.PolicyScopeForTarget(scope))(t)
	owner := save(model.PlatformArtifactKindPolicySnapshot, ownerScope, p.Generation, p)
	testkit.NoErr(t, testkit.Err(platformproducer.Decode(owner)))
	testkit.NoErr(t, testkit.Err4(s.store.ReleasePlatformArtifact(owner.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, platformProducerPrincipal())))
	return p
}

func TestCellRouteProducerPublishesAndPreparesOnlyItsRouteTLSAuthority(t *testing.T) {
	testCellRouteProducer(t, "manual")
}

func TestCellRouteProducerSingleVerifiedPublication(t *testing.T) {
	testCellRouteProducer(t, "single")
}

func TestCellRouteProducerReplacesTimedOutGrayAfterShadowProof(t *testing.T) {
	testCellRouteProducer(t, "recovery")
}

func testCellRouteProducer(t *testing.T, scenario string) {
	recovery := scenario == "recovery"
	single := scenario == "single"
	fixture := t.TempDir()
	st, s, _, _, app, _ := setupAppDomainTestServerWithDatabase(t, "example.test", newStoreTestDatabase(t, fixture))
	verified := time.Now().UTC().Add(-time.Minute)
	_, err := st.PutAppDomain(model.AppDomain{Hostname: "private.example.net", AppID: app.ID, TenantID: app.TenantID, Status: model.AppDomainStatusVerified, TLSStatus: model.AppDomainTLSStatusReady, VerifiedAt: &verified, TLSReadyAt: &verified})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(st.PutEdgeTLSCertificate(model.EdgeTLSCertificate{Hostname: "private.example.net", AppID: app.ID, TenantID: app.TenantID, CertificatePEM: "synthetic-certificate", PrivateKeyPEM: "synthetic-private-key"})))
	p := cellProducerRoleFixture(t, s, "cell-a", platformconfig.PublicationRoleCellRoutes)
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || strings.HasPrefix(r.URL.Path, "/api/v1/nodes/") {
			t.Error("route-only publication read DNS endpoint candidates or mutated inventory")
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
	}))
	defer kube.Close()
	s.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{client: kube.Client(), baseURL: kube.URL, bearerToken: "reader"}, nil
	}
	scope, _ := platformproducer.PolicyScopeForTarget(p.TargetScope)
	ctx := context.Background()
	if recovery {
		// A VIP reader is required even for exact recovery. Inject a real
		// compiler observation, not a modified publication or credential.
		capture := func(ctx context.Context, principal model.Principal) (platformIntentProjectionResponse, error) {
			x, err := s.capturePlatformIntentForProducer(ctx, principal, p)
			if err != nil {
				return x, err
			}
			const upstream = "http://revision.team.svc.cluster.local:8080"
			now := *x.RuntimeSnapshot.CapturedAt
			x.Intent.Routes = append(x.Intent.Routes, platformconfig.RouteIntent{Hostname: "service.example.test", AppID: "app-a", TenantID: "tenant-a", RuntimeID: "runtime-a", UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService, UpstreamURL: upstream, ServicePort: 8080, Enabled: true})
			x.Policy.TrafficConstraints = append(x.Policy.TrafficConstraints, platformconfig.TrafficPolicyConstraint{ID: "traffic-a", AppID: "app-a", TenantID: "tenant-a", Mode: model.AppTrafficModeSingle, StableReleaseID: "release-a", StableWeight: 100})
			binding := &model.EdgeOriginServiceBinding{ClusterID: "cluster-a", TenantID: "tenant-a", AppID: "app-a", ReleaseID: "release-a", RuntimeID: "runtime-a", ServiceUID: "service-a", ClusterIP: "10.43.0.10", Port: 8080, IssuedAt: now, ValidUntil: now.Add(15 * time.Minute)}
			x.RuntimeSnapshot.Releases = append(x.RuntimeSnapshot.Releases, platformconfig.ReleaseObservation{ID: "release-a", AppID: "app-a", TenantID: "tenant-a", RuntimeID: "runtime-a", UpstreamURL: upstream, Status: model.EdgeRouteStatusActive, ObservedAt: now, OriginBinding: binding})
			x.Intent.Generation = testkit.Must(platformconfig.PlatformIntentGeneration(x.Intent))(t)
			x.Policy.Generation = testkit.Must(platformconfig.PolicySnapshotGeneration(x.Policy))(t)
			x.RuntimeSnapshot.IntentGeneration = x.Intent.Generation
			x.RuntimeSnapshot.PolicyGeneration = x.Policy.Generation
			return x, nil
		}
		testkit.NoErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(ctx, scope, capture)))
	} else {
		testkit.NoErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(ctx, scope, nil)))
	}
	parent, shadow, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "shadow")
	testkit.Require(t, !(err != nil || !found), "cell output absent", err)
	sets, err := st.ListPlatformExpectedConsumerSets(model.PlatformExpectedConsumerSetFilter{ReleaseSetID: parent.ID, ArtifactReleaseID: shadow.ID})
	testkit.Require(t, !(err != nil || len(sets) != 2), "route/TLS expectations incomplete", sets, err)
	assertCellCertificateAccess(t, s, app, parent, shadow, false)
	route, err := s.consumerAssignmentChild(parent, model.PlatformArtifactKindEdgeRouteBundle)
	mustNoErr(t, err)
	projected, err := platformconfig.ProjectRouteArtifact(route)
	mustNoErr(t, err)
	foundApp, foundConstraint := false, false
	for _, r := range projected.Routes {
		foundApp = foundApp || r.AppID == app.ID
		foundConstraint = foundConstraint || r.Hostname == "api.example.test" && r.MinHealthyEdgeNodes == 2
	}
	testkit.Require(t, !(!foundApp || !foundConstraint), "live business or cross-cell DNS constraint lost")
	var payload struct {
		Routes []platformconfig.CompiledRoute `json:"routes"`
	}
	raw, _ := json.Marshal(route.Content)
	testkit.Require(t, json.Unmarshal(raw, &payload) == nil, "route artifact unreadable")
	foundConstraint = false
	for _, r := range payload.Routes {
		foundConstraint = foundConstraint || r.Hostname == "api.example.test" && r.DNSPlacementEdgeGroupID == "cell-other"
	}
	testkit.Require(t, foundConstraint, "DNS constraint lost from signed artifact")
	dns, err := st.ListPlatformArtifacts(model.PlatformArtifactFilter{ArtifactKind: model.PlatformArtifactKindDNSAnswerBundle, ScopeKey: p.TargetScope})
	testkit.Require(t, !(err != nil || len(dns) != 0), "route producer created DNS authority", err)
	request := model.PlatformArtifactReleaseRequest{ReleaseChannel: "gray", CanaryRuleRef: "cohort=complete", Reason: "isolated route publication test"}
	testkit.WantErr(t, testkit.Err4(st.ReleasePlatformArtifact(parent.ID, request, platformProducerPrincipal())), "old executor capability admitted new role")
	sequence := int64(0)
	report := func(release model.PlatformArtifactRelease, capabilities []string, serving bool) {
		t.Helper()
		prepared, err := s.preparePlatformReleaseSetConsumers(context.Background(), platformProducerPrincipal(), parent, release)
		testkit.Require(t, !(err != nil || len(prepared) != 2), "role preparation", err)
		sequence++
		for _, set := range prepared {
			testkit.Require(t, !(set.ArtifactKind == model.PlatformArtifactKindDNSAnswerBundle || len(set.Consumers) != 1), "unexpected consumer", set)
			member := set.Consumers[0]
			child := testkit.Must(s.consumerAssignmentChild(parent, set.ArtifactKind))(t)
			now := time.Now().UTC()
			claims := platformcontrol.PlatformComponentIdentityClaims{CredentialID: "kubernetes:test-system:worker:pod-a", Component: member.Component, NodeID: member.NodeID, AuthorityID: member.AuthorityID, ScopeKey: p.TargetScope, ArtifactKinds: []string{set.ArtifactKind}}
			token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(edgeRouteIntentTestKeyring(), claims, now, time.Minute))(t)
			claims = testkit.Must(platformcontrol.ParsePlatformComponentIdentity(edgeRouteIntentTestKeyring(), token, now))(t)
			h := platformcontrol.PlatformConsumerHeartbeatEnvelope{ConsumerID: member.ConsumerID, Component: member.Component, NodeID: member.NodeID, ArtifactKind: set.ArtifactKind, ScopeKey: p.TargetScope, ReleaseSetID: parent.ID, ExpectedConsumerSetID: set.ID, FencingToken: release.FencingToken, ProtocolVersion: "v1", SchemaVersion: "v1", CompatibilityCapabilities: capabilities, Sequence: sequence, IssuedAt: now, Nonce: fmt.Sprintf("%032x", now.UnixNano()), GenerationSequence: child.GenerationSequence, DesiredGeneration: child.Generation, CandidateGeneration: child.Generation, ApplyStatus: "staged", ProbeStatus: "shadow_validated"}
			if serving {
				h.ActualGeneration, h.LKGGeneration, h.ApplyStatus, h.ProbeStatus = child.Generation, child.Generation, "applied", "passed"
			}
			h.EvidenceHash = testkit.Must(platformcontrol.ComputePlatformConsumerHeartbeatEvidenceHash(h))(t)
			if recovery && !serving && release.ReleaseChannel == "shadow" {
				testkit.NoErr(t, testkit.Err(st.AcceptPlatformShadowConsumerHeartbeat(claims, h, now, s.bundleKeyring())))
				continue
			}
			testkit.NoErr(t, testkit.Err(st.AcceptTrustedPlatformConsumerHeartbeat(claims, set.ID, h, now, platformcontrol.PlatformConsumerHeartbeatValidationPolicy{})))
		}
	}
	report(shadow, []string{platformcontrol.TrafficReleaseCapabilityV1}, false)
	testkit.WantErr(t, testkit.Err4(st.ReleasePlatformArtifact(parent.ID, request, platformProducerPrincipal())), "legacy traffic capability admitted route-only role")
	caps := []string{platformcontrol.TrafficReleaseCapabilityV1, platformcontrol.CellRoutesCapabilityV1}
	if recovery {
		caps = append(caps, platformcontrol.OriginServiceBindingCapabilityV1)
	}
	report(shadow, caps, false)
	_, gray, _, _, err := st.ReleasePlatformArtifact(parent.ID, request, platformProducerPrincipal())
	mustNoErr(t, err)
	testkit.WantErr(t, testkit.Err2(s.edgeRouteIntentSnapshotFromTrafficRelease("cell-a")), "unprepared gray authority became readable")
	report(gray, caps, true)
	assertCellCertificateAccess(t, s, app, parent, gray, true)
	projection, found, err := s.edgeRouteIntentSnapshotFromTrafficRelease("cell-a")
	testkit.Require(t, !(err != nil || !found || projection.TrafficRelease == nil || projection.TrafficRelease.ReleaseID != gray.ID), "prepared role route source unavailable", err)
	verify := model.PlatformArtifactVerifyLKGRequest{FencingToken: gray.FencingToken, Reason: "verified route and TLS fixture", AllowInitialLKG: true, Evidence: model.PlatformArtifactVerificationEvidence{ConsumerConvergence: true, LocalProbe: true, PlatformEvidence: true, WatchWindow: true, BaselineMonotonic: true, DatabaseRollbackCompatible: true, EvidenceRefs: []string{"fixture:route-tls"}}}
	if _, _, _, _, err := st.VerifyPlatformArtifactReleaseLKG(gray.ID, verify, platformProducerPrincipal()); err != nil {
		t.Fatal("route/TLS verification", err)
	}
	if lkg, err := st.GetPlatformLKG(model.PlatformArtifactKindDNSAnswerBundle, p.TargetScope); err != nil || lkg != nil {
		t.Fatal("route LKG created DNS recovery authority", err)
	}
	_, full, _, _, err := st.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "full"}, platformProducerPrincipal())
	mustNoErr(t, err)
	verify.FencingToken, verify.AllowInitialLKG = full.FencingToken, false
	testkit.WantErr(t, testkit.Err4(st.VerifyPlatformArtifactReleaseLKG(full.ID, verify, platformProducerPrincipal())), "full reused gray facts")
	report(full, caps, true)
	assertCellCertificateAccess(t, s, app, parent, full, true)
	if _, _, _, _, err := st.VerifyPlatformArtifactReleaseLKG(full.ID, verify, platformProducerPrincipal()); err != nil {
		t.Fatal("fresh full verification", err)
	}
	baseline, err := st.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, p.TargetScope)
	testkit.Require(t, !(err != nil || baseline == nil), "full LKG absent", err)
	if single || recovery {
		// Read through the real signed selection, not a diagnostic rendering.
		// Before accepting a host it must be present with that exact route
		// plan; the rest of the Cell cannot become eligible with it.
		h := "private.example.net"
		testkit.WantErr(t, testkit.Err(s.readHostedDispatchSource(context.Background(), p.TargetScope, h, app.TenantID, app.ID, map[string]string{"/": "foreign-app"})), "foreign host target accepted")
		rows := map[string]string{}
		for _, r := range projected.Routes {
			if r.Hostname == h {
				rows[r.PathPrefix] = r.AppID
			}
		}
		testkit.Require(t, len(rows) != 0, "route fixture must include its custom host")
		source, err := s.readHostedDispatchSource(context.Background(), p.TargetScope, h, app.TenantID, app.ID, rows)
		testkit.Requiref(t, !(err != nil || source.Release != full.ID || source.Fence != full.FencingToken || source.LKG != baseline.ID || !source.ExpiresAt.Equal(baseline.ExpiresAt) || len(source.Host.Routes) != len(rows)), "scoped projection of current signed full: %v", err)
		pin := source.selection()
		for _, mutate := range []func(*store.HostedDispatchSelection){
			func(p *store.HostedDispatchSelection) { p.Full.FencingToken++ },
			func(p *store.HostedDispatchSelection) { p.LKGID = "recreated" },
			func(p *store.HostedDispatchSelection) { p.EvidenceHash = "borrowed" },
			func(p *store.HostedDispatchSelection) { p.ExpiresAt = p.ExpiresAt.Add(time.Second) },
			func(p *store.HostedDispatchSelection) { p.Scope = platformconfig.GlobalScopeKey },
		} {
			bad := pin
			mutate(&bad)
			testkit.Require(t, st.ValidateHostedDispatchSelections(context.Background(), []store.HostedDispatchSelection{bad}) != nil, "changed host source, fence or lifetime accepted")
		}
		other := pin
		other.Scope = platformconfig.GlobalScopeKey
		testkit.Require(t, st.ValidateHostedDispatchSelections(context.Background(), []store.HostedDispatchSelection{pin, other}) != nil, "one valid scope covered a second invalid source")
		p.Generation, p.Mode = "producer-serving-once", "serving"
		p.Serving = &platformproducer.ServingPolicy{SinglePublication: single, CanaryRuleRef: "cohort=complete", GrayMinSeconds: 1, FullMinSeconds: 1, RolloutTimeoutSeconds: 60}
		raw, _ := json.Marshal(p)
		var content map[string]any
		json.Unmarshal(raw, &content)
		a, err := st.CreatePlatformArtifact(model.PlatformArtifact{ArtifactKind: model.PlatformArtifactKindPolicySnapshot, Scope: model.PlatformArtifactScope{ScopeType: "global", Key: scope}, Generation: p.Generation, Content: content})
		mustNoErr(t, err)
		a, err = st.ValidatePlatformArtifact(a.ID, []model.PlatformArtifactValidationResult{{Name: "fixture", Pass: true}})
		mustNoErr(t, err)
		_, authority, _, _, err := st.ReleasePlatformArtifact(a.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "shadow"}, platformProducerPrincipal())
		mustNoErr(t, err)
		reconcile := func() {
			t.Helper()
			testkit.NoErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(context.Background(), scope, nil)))
		}
		reconcile()
		parent, gray, found, err = st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "gray")
		testkit.Require(t, !(err != nil || !found || parent.ID == baseline.ArtifactID), "new gray absent", err)
		if recovery {
			// Simulate a restart after an outage. The previous serving facts
			// are stale. Even a fresh shadow cannot vouch for another parent.
			db := openStoreTestSQL(t, fixture)
			testkit.NoErr(t, testkit.Err(db.Exec("UPDATE fugue_platform_artifact_releases SET released_at=released_at-interval '10 minutes' WHERE scope_key=$1", p.TargetScope)))
			testkit.NoErr(t, testkit.Err(db.Exec("UPDATE fugue_platform_consumer_instances SET last_heartbeat_at=last_heartbeat_at-interval '10 minutes' WHERE scope_key=$1", p.TargetScope)))
			_, err = st.CreateAppWithRoute(app.TenantID, app.ProjectID, "changed", "", model.AppSpec{Image: "registry.example.test/app:next", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppRoute{Hostname: "changed.example.test", ServicePort: 8080})
			mustNoErr(t, err)
			_, err = s.reconcilePlatformConfigurationScope(ctx, scope, nil)
			testkit.Require(t, store.PlatformReleaseFailureStage(err) == store.PlatformReleaseStageTrafficCapabilityPending, "stale consumer must wait for new capability", err)
			old := gray
			parent, shadow, found, err = st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "shadow")
			testkit.Require(t, err == nil && found && parent.ID != old.ArtifactID, "unchanged expired candidate blocked recapture", err)
			reconcile()
			before, err := s.producedTrafficState(p.TargetScope)
			mustNoErr(t, err)
			testkit.Require(t, before.gray.ID == old.ID && before.full.ID == full.ID && before.lkg.ID == baseline.ID, "unobserved candidate changed serving or LKG")
			_, held, _, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "shadow")
			testkit.Require(t, err == nil && held.ID == shadow.ID, "waiting moved shadow fence", err)
			report(shadow, caps, false)
			reconcile()
			after, err := s.producedTrafficState(p.TargetScope)
			mustNoErr(t, err)
			gray = after.gray
			testkit.Require(t, gray.ArtifactID == parent.ID && gray.FencingToken > old.FencingToken && after.full.ID == full.ID && after.lkg.ID == baseline.ID, "fresh shadow failed to advance only gray")
			projection, found, err := s.edgeRouteIntentSnapshotFromTrafficRelease("cell-a")
			testkit.Require(t, err == nil && found && projection.TrafficRelease.ReleaseID == gray.ID, "new gray cannot be projected", err)
		}
		// Exercise actual minimum windows, without changing production clocks.
		time.Sleep(1100 * time.Millisecond)
		reconcile()
		_, still, _, _ := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "full")
		testkit.Require(t, still.ID == full.ID, "stale baseline facts promoted candidate")
		report(gray, caps, true)
		reconcile()
		_, full, found, err = st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "full")
		testkit.Require(t, !(err != nil || !found || full.ArtifactID != parent.ID), "fresh gray did not promote", err)
		time.Sleep(1100 * time.Millisecond)
		reconcile()
		lkg, err := st.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, p.TargetScope)
		testkit.Require(t, !(err != nil || lkg.ArtifactID != baseline.ArtifactID), "gray facts advanced full LKG", err)
		report(full, caps, true)
		reconcile()
		lkg, err = st.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, p.TargetScope)
		testkit.Require(t, !(err != nil || lkg.ArtifactID != parent.ID), "full was not verified", err)
		if recovery {
			return
		}
		if done, err := st.HasVerifiedProducerPublication(p.TargetScope, authority.ID); err != nil || !done {
			t.Fatal("verified publication was not recorded", err)
		}
		// The hold is reconstructed from the durable ledger by a fresh server.
		restarted := NewServer(st, s.auth, nil, ServerConfig{BundleSigningKey: "platform-artifact-api-test-signing-key", BundleSigningKeyID: "platform-artifact-api-test"})
		capture := func(context.Context, model.Principal) (platformIntentProjectionResponse, error) {
			t.Fatal("single publication recaptured business after restart")
			return platformIntentProjectionResponse{}, nil
		}
		testkit.NoErr(t, testkit.Err(restarted.reconcilePlatformConfigurationScope(context.Background(), scope, capture)))
		_, held, _, _ := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "full")
		testkit.Require(t, held.ID == full.ID, "hold changed full")
		testkit.WantErr(t, testkit.Err4(st.ReleaseProducedTrafficArtifact(parent.ID, authority.ID, "gray", gray.ID, full.ID, parent.ID, p.Serving.CanaryRuleRef, platformProducerPrincipal())), "transaction admitted second gray under completed authority")
		return
	}
	_, err = st.CreateAppWithRoute(app.TenantID, app.ProjectID, "next", "", model.AppSpec{Image: "registry.example.test/app:next", Ports: []int{8080}, Replicas: 1, RuntimeID: app.Spec.RuntimeID}, model.AppRoute{Hostname: "next.example.test", BaseDomain: "example.test", PublicURL: "https://next.example.test", ServicePort: 8080})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(context.Background(), scope, nil)))
	previousParent := parent
	parent, shadow, found, err = st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "shadow")
	testkit.Require(t, !(err != nil || !found || parent.ID == previousParent.ID), "live route update did not create candidate", err)
	report(shadow, caps, false)
	_, candidateGray, _, _, err := st.ReleasePlatformArtifact(parent.ID, request, platformProducerPrincipal())
	mustNoErr(t, err)
	report(candidateGray, caps, false)
	testkit.WantErr(t, testkit.Err4(st.ReleasePlatformArtifact(parent.ID, model.PlatformArtifactReleaseRequest{ReleaseChannel: "full"}, platformProducerPrincipal())), "unprobed next candidate became full")
	retained, err := st.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, p.TargetScope)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(retained, baseline)), "failed next rollout changed positive LKG", err)
}

func TestCellProducerUsesDeclaredMembershipAndCurrentBusinessWithoutLegacyReceipts(t *testing.T) {
	st, s, _, _, app, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	p := cellProducerFixture(t, s, "cell-a")
	missing := false
	kube := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, r.Method == "GET", "endpoint capture attempted mutation")
		name := strings.TrimPrefix(r.URL.Path, "/api/v1/nodes/")
		if name == "edge-a" || name == "dns-a" {
			if missing && name == "edge-a" {
				w.WriteHeader(404)
				return
			}
			ip := "8.8.8.8"
			if name == "edge-a" {
				ip = "1.1.1.1"
			}
			json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"name": name}, "status": map[string]any{"addresses": []map[string]string{{"type": "ExternalIP", "address": ip}}}})
			return
		}
		json.NewEncoder(w).Encode(map[string]any{"items": []any{}})
	}))
	defer kube.Close()
	s.newClusterNodeClient = func() (*clusterNodeClient, error) {
		return &clusterNodeClient{client: kube.Client(), baseURL: kube.URL, bearerToken: "reader"}, nil
	}
	// Inventory keeps its old authority and deliberately conflicting address.
	testkit.NoErr(t, testkit.Err2(st.CreateEdgeNodeToken(model.EdgeNode{ID: "edge-a", EdgeGroupID: "edge-group-old", PublicIPv4: "9.9.9.9"})))
	testkit.NoErr(t, testkit.Err(st.UpdateDNSHeartbeat(model.DNSNode{ID: "dns-a", EdgeGroupID: "edge-group-old", Zone: "example.test", PublicIPv4: "9.9.9.10", Healthy: true, ServingGeneration: "legacy"})))
	oldEdges, _, _ := st.ListEdgeNodes("")
	oldDNS, _ := st.ListDNSNodes("")
	projection, err := s.capturePlatformIntentForProducer(context.Background(), platformProducerPrincipal(), p)
	mustNoErr(t, err)
	testkit.Require(t, !(projection.Intent.Scope != p.TargetScope || projection.Intent.AuthorityCellID != p.AuthorityCellID || projection.Policy.Scope != p.TargetScope || projection.BusinessSnapshotRevision == ""), "cell projection lost authority/business revision")
	foundApp := false
	for _, r := range projection.Intent.Routes {
		foundApp = foundApp || r.AppID == app.ID
	}
	testkit.Require(t, foundApp, "current business routes missing")
	testkit.Require(t, !(len(projection.RuntimeSnapshot.DNSEdgeEndpoints) != 1 || projection.RuntimeSnapshot.DNSEdgeEndpoints[0].A[0] != "1.1.1.1" || projection.RuntimeSnapshot.DNSConsumers[0].A[0] != "8.8.8.8"), "old inventory supplied cell endpoint")
	scope, _ := platformproducer.PolicyScopeForTarget(p.TargetScope)
	testkit.NoErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(context.Background(), scope, nil)), "cell publish")
	parent, release, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "shadow")
	testkit.Require(t, !(err != nil || !found || parent.Metadata[platformproducer.PolicyReleaseMetadata] == ""), "cell shadow absent", err)
	if _, _, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "shadow"); err != nil || found {
		t.Fatal("cell displaced global")
	}
	if lkg, err := st.GetPlatformLKG(model.PlatformArtifactKindReleaseSet, p.TargetScope); err != nil || lkg != nil {
		t.Fatal("shadow minted LKG")
	}
	scopes, err := st.ListPlatformProducerScopes()
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(scopes, []string{scope})), scopes, err)
	// Signed output cannot claim the right static reference while compiling a
	// different consumer membership. The store checks the output against the
	// pinned source policy again at publication.
	var forged platformIntentProjectionResponse
	raw, _ := json.Marshal(projection)
	json.Unmarshal(raw, &forged)
	forged.Intent.EdgeTopology.Edges[0].ID = "edge-other"
	topology, err := platformconfig.TrafficConsumerTopologyFromIntent(forged.Intent)
	mustNoErr(t, err)
	forged.Policy.ConsumerTopologyDigest, _ = platformconfig.Digest(topology)
	forged.Intent.Generation, _ = platformconfig.PlatformIntentGeneration(forged.Intent)
	forged.Policy.Generation, _ = platformconfig.PolicySnapshotGeneration(forged.Policy)
	forged.RuntimeSnapshot.IntentGeneration, forged.RuntimeSnapshot.PolicyGeneration = forged.Intent.Generation, forged.Policy.Generation
	forged.RuntimeSnapshot.DNSEdgeEndpoints[0].EdgeID = "edge-other"
	for index := range forged.Policy.DNSAnswerRules {
		forged.Policy.DNSAnswerRules[index].PhysicalOrder.OrderedEdgeIDs = []string{"edge-other"}
	}
	forged.Policy.Generation, _ = platformconfig.PolicySnapshotGeneration(forged.Policy)
	forged.RuntimeSnapshot.PolicyGeneration = forged.Policy.Generation
	for i := range forged.RuntimeSnapshot.DNSSelections {
		for j := range forged.RuntimeSnapshot.DNSSelections[i].Candidates {
			forged.RuntimeSnapshot.DNSSelections[i].Candidates[j].EdgeID = "edge-other"
		}
	}
	sourceDigest := "sha256:" + strings.Repeat("a", 64)
	policyRelease := parent.Metadata[platformproducer.PolicyReleaseMetadata]
	forged.RuntimeSnapshot.Facts = map[string]any{"configuration_producer": map[string]any{"policy_release_id": policyRelease, "source_digest": sourceDigest, "static_intent_artifact_id": p.StaticIntentArtifactID, "static_intent_digest": p.StaticIntentDigest, "dns_policy_artifact_id": p.DNSPolicyArtifactID, "dns_policy_digest": p.DNSPolicyDigest}}
	compiled, err := platformconfig.Compile(platformconfig.CompileRequest{Intent: forged.Intent, Policy: forged.Policy, RuntimeSnapshot: forged.RuntimeSnapshot})
	mustNoErr(t, err)
	bad, err := s.materializePlatformCompilation(context.Background(), compiled, platformProducerPrincipal(), nil)
	mustNoErr(t, err)
	testkit.WantErr(t, testkit.Err4(st.ReleaseProducedPlatformArtifact(bad.ReleaseArtifact.ID, policyRelease, release.ID, platformProducerPrincipal())), "changed output membership bypassed pinned sources")
	// A second independent scope cannot authorize the first cell's output,
	// even though the physical fixture nodes and source business are shared.
	other := cellProducerFixture(t, s, "cell-b")
	otherScope, _ := platformproducer.PolicyScopeForTarget(other.TargetScope)
	_, otherAuthority, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindPolicySnapshot, otherScope, "shadow")
	testkit.Require(t, !(err != nil || !found), err)
	testkit.WantErr(t, testkit.Err4(st.ReleaseProducedPlatformArtifact(parent.ID, otherAuthority.ID, release.ID, platformProducerPrincipal())), "foreign producer authorized this cell")
	testkit.NoErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(context.Background(), otherScope, nil)), "independent cell publish")
	otherParent, otherRelease, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, other.TargetScope, "shadow")
	testkit.Require(t, !(err != nil || !found || otherParent.ID == parent.ID), "independent output absent", err)
	// Refresh captures live business input instead of copying the first cell
	// publication or the current global release.
	added, err := st.CreateAppWithRoute(app.TenantID, app.ProjectID, "second", "", model.AppSpec{Image: "registry.example.test/app:next", Ports: []int{8080}, Replicas: 1, RuntimeID: app.Spec.RuntimeID}, model.AppRoute{Hostname: "second.example.test", BaseDomain: "example.test", PublicURL: "https://second.example.test", ServicePort: 8080})
	mustNoErr(t, err)
	testkit.NoErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(context.Background(), scope, nil)), "live source refresh")
	refreshed, nextRelease, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "shadow")
	testkit.Require(t, !(err != nil || !found || refreshed.ID == parent.ID || nextRelease.FencingToken <= release.FencingToken), "business update did not publish a new cell revision", err)
	route, err := s.consumerAssignmentChild(refreshed, model.PlatformArtifactKindEdgeRouteBundle)
	mustNoErr(t, err)
	projected, err := platformconfig.ProjectRouteArtifact(route)
	mustNoErr(t, err)
	gotAdded := false
	for _, r := range projected.Routes {
		gotAdded = gotAdded || r.AppID == added.ID
	}
	testkit.Require(t, gotAdded, "refreshed artifact omitted new business route")
	_, retainedOther, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, other.TargetScope, "shadow")
	testkit.Require(t, !(err != nil || !found || retainedOther.ID != otherRelease.ID), "one cell refresh displaced another")
	parent, release = refreshed, nextRelease
	missing = true
	testkit.WantErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(context.Background(), scope, nil)), "missing required node was erased")
	retained, rr, found, err := st.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, p.TargetScope, "shadow")
	testkit.Require(t, !(err != nil || !found || retained.ID != parent.ID || rr.ID != release.ID), "failed capture changed publication")
	newEdges, _, _ := st.ListEdgeNodes("")
	newDNS, _ := st.ListDNSNodes("")
	testkit.Require(t, !(!reflect.DeepEqual(oldEdges, newEdges) || !reflect.DeepEqual(oldDNS, newDNS)), "cell capture relabeled legacy inventory")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	testkit.WantErr(t, testkit.Err(s.reconcilePlatformConfigurationScope(ctx, scope, nil)), "canceled producer ran")
}
