package api

import (
	"context"
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

func TestEdgeRouteIntentsRequireExactEdgeControlIdentity(t *testing.T) {
	t.Parallel()
	_, server, tenantKey, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	keyring := edgeRouteIntentTestKeyring()
	server.auth.EdgeRouteIntentIdentityKeyring = keyring
	for _, test := range []struct {
		name       string
		token      string
		claims     *platformcontrol.PlatformComponentIdentityClaims
		wantStatus int
	}{
		{name: "anonymous", wantStatus: http.StatusUnauthorized},
		{name: "tenant api key", token: tenantKey, wantStatus: http.StatusUnauthorized},
		{name: "platform admin api key", token: platformAdminKey, wantStatus: http.StatusUnauthorized},
		{name: "wrong component", claims: edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeWorker, "global", []string{model.PlatformArtifactKindEdgeRouteIntent}), wantStatus: http.StatusForbidden},
		{name: "wrong scope", claims: edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "edge-group-country-us", []string{model.PlatformArtifactKindEdgeRouteIntent}), wantStatus: http.StatusForbidden},
		{name: "wrong capability", claims: edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "global", []string{model.PlatformArtifactKindEdgeRouteBundle}), wantStatus: http.StatusForbidden},
		{name: "multiple capabilities", claims: edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "global", []string{model.PlatformArtifactKindEdgeRouteIntent, model.PlatformArtifactKindEdgeRouteBundle}), wantStatus: http.StatusForbidden},
		{name: "exact identity without published release", claims: edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "global", []string{model.PlatformArtifactKindEdgeRouteIntent}), wantStatus: http.StatusServiceUnavailable},
	} {
		test := test
		t.Run(test.name, func(t *testing.T) {
			token := test.token
			if test.claims != nil {
				token = testkit.Must(platformcontrol.IssuePlatformComponentIdentity(keyring, *test.claims, time.Now().UTC(), 5*time.Minute))(t)
			}
			recorder := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id=edge-group-test", token, nil)
			testkit.Requiref(t, recorder.Code == test.wantStatus, "expected status %d, got %d body=%s", test.wantStatus, recorder.Code, recorder.Body.String())
		})
	}
}

func TestNeutralRouteIntentsRequireExactSignedAuthority(t *testing.T) {
	_, server, _, _, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	keyring := edgeRouteIntentTestKeyring()
	server.auth.EdgeRouteIntentIdentityKeyring = keyring
	for _, tc := range []struct {
		authority, group string
		want             int
	}{{"", "edge-group-old", 503}, {"", "cell-a", 403}, {"cell-a", "cell-a", 503}, {"cell-a", "cell-b", 403}, {"cell-a", "edge-group-old", 403}} {
		claims := edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "global", []string{model.PlatformArtifactKindEdgeRouteIntent})
		claims.AuthorityID, claims.NodeID = tc.authority, "node-a"
		token := testkit.Must(platformcontrol.IssuePlatformComponentIdentity(keyring, *claims, time.Now().UTC(), time.Minute))(t)
		r := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id="+tc.group, token, nil)
		testkit.Requiref(t, r.Code == tc.want, "authority=%q group=%q got=%d want=%d", tc.authority, tc.group, r.Code, tc.want)
	}
}

func TestEdgeRouteIntentUsesVerifiedRouteArtifactLKG(t *testing.T) {
	t.Parallel()
	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle, Scope: model.PlatformArtifactScope{ScopeType: "global"}, Generation: "route-artifact-lkg-1", Content: map[string]any{"routes": []any{map[string]any{"hostname": "artifact.fugue.pro", "upstream_url": "http://artifact:8080", "enabled": true}}}})
	mustStatus(t, create, http.StatusCreated)
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)
	mustJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false}, http.StatusOK)
	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	releaseAndVerifyFullPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	snapshot, found, err := server.edgeRouteIntentSnapshotFromVerifiedArtifact()
	testkit.Requiref(t, !(err != nil || !found), "expected verified route artifact projection, found=%v err=%v", found, err)
	testkit.Requiref(t, !(snapshot.Generation != created.Artifact.Generation || len(snapshot.Routes) != 1 || snapshot.Routes[0].Hostname != "artifact.fugue.pro" || snapshot.Routes[0].UpstreamURL != "http://artifact:8080" || snapshot.Routes[0].RoutePolicy != model.EdgeRoutePolicyEnabled || snapshot.Routes[0].UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService || snapshot.Routes[0].UpstreamScope != model.EdgeRouteUpstreamScopeCluster || snapshot.Routes[0].OriginStatus != model.EdgeRouteStatusActive), "unexpected route artifact projection: %+v", snapshot)
}

func TestEdgeRouteIntentArtifactProjectionPreservesDisabledAndPinnedSemantics(t *testing.T) {
	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"}, Generation: "route-semantics-1",
		Content: map[string]any{"routes": []any{map[string]any{"hostname": "disabled.example", "upstream_url": "http://disabled:8080", "enabled": false}, map[string]any{"hostname": "pinned.example", "upstream_url": "http://pinned:8080", "enabled": true, "edge_group_id": "edge-group-country-us"}}},
	})
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)
	performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false})
	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	snapshot, found, err := server.edgeRouteIntentSnapshotFromVerifiedArtifact()
	testkit.Requiref(t, !(err != nil || !found || len(snapshot.Routes) != 2), "unexpected projection: found=%v err=%v snapshot=%+v", found, err, snapshot)
	for _, route := range snapshot.Routes {
		testkit.Requiref(t, !(route.Hostname == "disabled.example" && (route.OriginStatus != model.EdgeRouteStatusDisabled || route.UpstreamURL != "")), "disabled semantics lost: %+v", route)
		testkit.Requiref(t, !(route.Hostname == "pinned.example" && (route.TargetGroupMode != model.EdgeRouteIntentGroupModePinnedGroup || route.PinnedEdgeGroupID != "edge-group-country-us")), "pinned semantics lost: %+v", route)
	}
}

func TestEdgeRouteIntentSourceCannotReadEdgeInventory(t *testing.T) {
	t.Parallel()
	sourceType := reflect.TypeOf((*edgeRouteIntentSource)(nil)).Elem()
	for _, forbidden := range []string{"ListActiveEdgeNodes", "ListEdgeNodes", "GetEdgeActivationState", "ListEdgeNodeInstances", "ListEdgeGroups"} {
		if _, exists := sourceType.MethodByName(forbidden); exists {
			t.Fatalf("RouteIntent source exposes Edge Control-owned inventory method %s", forbidden)
		}
	}
}

func TestEdgeRouteIntentSnapshotIsIndependentOfMixedEdgeInventory(t *testing.T) {
	t.Parallel()
	storeState, server, _, _, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	app = deployAppForEdgeRouteTest(t, storeState, app)
	req := httptest.NewRequest(http.MethodGet, "/v1/edge/route-intents", nil)
	before := testkit.Must(server.deriveEdgeRouteIntentSnapshot(req, storeState))(t)
	testkit.Requiref(t, !(before.SchemaVersion != model.EdgeRouteIntentSchemaVersionV1 || before.Generation == "" || len(before.Routes) != 1), "unexpected initial route intent snapshot: %+v", before)
	intent := before.Routes[0]
	testkit.Requiref(t, !(intent.Hostname != app.Route.Hostname || intent.TargetGroupMode != model.EdgeRouteIntentGroupModeAllGroups || intent.PinnedEdgeGroupID != ""), "unexpected inventory-independent intent: %+v", intent)
	active := []model.EdgeNodeInstance{edgeRouteIntentActiveInstance("edge-us-1", "edge-group-country-us", "15.204.94.71"), edgeRouteIntentActiveInstance("edge-de-1", "edge-group-country-de", "51.38.126.103")}
	for _, instance := range active {
		mustNoErr(t, recordActiveEdgeHeartbeatForAPITest(t, storeState, instance.Node))
	}
	activateExactEpochForAPITest(t, storeState, active...)
	for _, legacy := range []model.EdgeNode{{ID: "edge-hk-legacy", EdgeGroupID: "edge-group-country-hk", Status: model.EdgeHealthHealthy, Healthy: true}, {ID: "edge-jp-legacy", EdgeGroupID: "edge-group-country-jp", Status: model.EdgeHealthHealthy, Healthy: true}} {
		testkit.NoErr(t, testkit.Err2(storeState.UpdateEdgeHeartbeat(legacy)), "record legacy edge heartbeat")
	}
	after := testkit.Must(server.deriveEdgeRouteIntentSnapshot(req, storeState))(t)
	testkit.Requiref(t, !(before.Generation != after.Generation || !reflect.DeepEqual(before.Routes, after.Routes) || !reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) || !reflect.DeepEqual(before.CachePolicies, after.CachePolicies)), "edge inventory changed route intent: before=%+v after=%+v", before, after)
	payload := testkit.Must(json.Marshal(after))(t)
	testkit.NotContainsAny(t, string(payload), `"edge_group_id"`, `"selected_edge_group"`, `"fallback_edge_group_id"`, `"healthy_edge_node_count"`, `"edge_redundancy_status"`, `"edge_redundancy_reason"`, `"signature"`, `"key_id"`, `"valid_until"`)
}

func TestEdgeRouteIntentDiagnosticBindingsDoNotInventMaterializedGroupFacts(t *testing.T) {
	bindings := edgeRouteIntentDiagnosticBindings([]model.EdgeRouteIntent{{Generation: "routeintent_all", Hostname: "API.Example.com.", PathPrefix: "/v1", RouteKind: model.EdgeRouteKindPlatform, RuntimeEdgeGroupID: "runtime-group", TargetGroupMode: model.EdgeRouteIntentGroupModeAllGroups, MinHealthyEdgeNodes: 2, RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamURL: "http://app.internal", OriginStatus: model.EdgeRouteStatusActive}, {Generation: "routeintent_pinned", Hostname: "pinned.example.com", RouteKind: model.EdgeRouteKindPlatform, TargetGroupMode: model.EdgeRouteIntentGroupModePinnedGroup, PinnedEdgeGroupID: "edge-group-country-de", RoutePolicy: model.EdgeRoutePolicyRouteAOnly, UpstreamURL: "http://pinned.internal", OriginStatus: model.EdgeRouteStatusActive}})
	testkit.Requiref(t, len(bindings) == 2, "expected two diagnostic bindings, got %+v", bindings)
	all := bindings[0]
	testkit.Requiref(t, !(all.Hostname != "api.example.com" || all.RuntimeEdgeGroup != "runtime-group" || all.RouteGeneration != "routeintent_all"), "expected canonical intent fields in diagnostic binding, got %+v", all)
	testkit.Requiref(t, !(all.SelectedEdgeGroup != "" || all.EdgeGroupID != "" || all.HealthyEdgeNodeCount != 0 || all.DecisionID != ""), "diagnostic projection must not invent Edge Control facts: %+v", all)
	pinned := bindings[1]
	testkit.Requiref(t, !(pinned.PolicyEdgeGroupID != "edge-group-country-de" || pinned.SelectedEdgeGroup != "" || pinned.EdgeGroupID != ""), "pinned intent must remain policy without claiming materialization: %+v", pinned)
	testkit.Requiref(t, pinned.UpstreamURL == "", "route-a-only intent must not expose an active edge upstream: %+v", pinned)
}

func TestValidateEdgeRouteIntentSnapshotForDiagnosticsRejectsDrift(t *testing.T) {
	intent := model.EdgeRouteIntent{Hostname: "api.example.com", RouteKind: model.EdgeRouteKindPlatform, TargetGroupMode: model.EdgeRouteIntentGroupModeAllGroups, RoutePolicy: model.EdgeRoutePolicyEnabled, UpstreamURL: "http://app.internal", OriginStatus: model.EdgeRouteStatusActive}
	intent.Generation = edgeRouteIntentGeneration(intent)
	snapshot := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{intent}}
	snapshot.Generation = edgeRouteIntentSnapshotGeneration(snapshot)
	mustNoErr(t, validateEdgeRouteIntentSnapshotForDiagnostics(snapshot))
	drifted := snapshot
	drifted.Routes = append([]model.EdgeRouteIntent(nil), snapshot.Routes...)
	drifted.Routes[0].UpstreamURL = "http://different.internal"
	drifted.Generation = edgeRouteIntentSnapshotGeneration(drifted)
	testkit.ErrContains(t, validateEdgeRouteIntentSnapshotForDiagnostics(drifted), "identity is invalid", "expected route generation drift rejection")
	missingGroup := snapshot
	missingGroup.Routes = append([]model.EdgeRouteIntent(nil), snapshot.Routes...)
	missingGroup.Routes[0].TargetGroupMode = model.EdgeRouteIntentGroupModePinnedGroup
	missingGroup.Routes[0].Generation = edgeRouteIntentGeneration(missingGroup.Routes[0])
	missingGroup.Generation = edgeRouteIntentSnapshotGeneration(missingGroup)
	testkit.ErrContains(t, validateEdgeRouteIntentSnapshotForDiagnostics(missingGroup), "missing edge group", "expected missing pinned group rejection")
}

func TestEdgeRouteIntentTreatsTrafficPlacementAsDNSDrain(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 8, 16, 22, 0, 0, 0, time.UTC)
	binding := model.EdgeRouteBinding{Hostname: "api.example.test", PathPrefix: "/", AppID: "app-api", TenantID: "tenant-platform", RouteKind: model.EdgeRouteKindPlatform, Status: model.EdgeRouteStatusActive}
	policy := model.EdgeRoutePolicy{AppID: binding.AppID, TenantID: binding.TenantID, EdgeGroupID: "edge-group-country-us", ExcludedEdgeIDs: []string{"vps-de"}, ExcludedEdgeGroupIDs: []string{"edge-group-country-de"}, ExclusionReason: "traffic-safety-stage0", RoutePolicy: model.EdgeRoutePolicyEnabled, Enabled: true}
	intent := edgeRouteIntentFromBinding(binding, policy, now)
	testkit.Requiref(t, !(intent.TargetGroupMode != model.EdgeRouteIntentGroupModeAllGroups || intent.PinnedEdgeGroupID != ""), "traffic placement revoked Edge routes: %+v", intent)
	testkit.Requiref(t, !(!reflect.DeepEqual(intent.ExcludedEdgeIDs, policy.ExcludedEdgeIDs) || !reflect.DeepEqual(intent.ExcludedEdgeGroupIDs, policy.ExcludedEdgeGroupIDs)), "traffic drain evidence was not preserved: %+v", intent)
}

func TestEdgeRouteIntentEndpointReadIsDeterministic(t *testing.T) {
	t.Parallel()
	storeState, server, _, _, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	deployAppForEdgeRouteTest(t, storeState, app)
	active := []model.EdgeNodeInstance{edgeRouteIntentActiveInstance("edge-us-1", "edge-group-country-us", "15.204.94.71"), edgeRouteIntentActiveInstance("edge-de-1", "edge-group-country-de", "51.38.126.103")}
	for _, instance := range active {
		mustNoErr(t, recordActiveEdgeHeartbeatForAPITest(t, storeState, instance.Node))
	}
	activateExactEpochForAPITest(t, storeState, active...)
	req := httptest.NewRequest(http.MethodGet, "/v1/edge/route-intents", nil)
	before := testkit.Must(server.deriveEdgeRouteIntentSnapshot(req, storeState))(t)
	after := testkit.Must(server.deriveEdgeRouteIntentSnapshot(req, storeState))(t)
	testkit.Requiref(t, !(before.Generation != after.Generation || !reflect.DeepEqual(before.Routes, after.Routes) || !reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) || !reflect.DeepEqual(before.CachePolicies, after.CachePolicies)), "read-only RouteIntent is not deterministic: before=%+v after=%+v", before, after)
}

func TestEdgeRouteIntentGenerationIgnoresTransportTimestamp(t *testing.T) {
	t.Parallel()
	snapshot := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, GeneratedAt: time.Date(2026, 8, 3, 1, 2, 3, 0, time.UTC), Routes: []model.EdgeRouteIntent{{Hostname: "app.example.com", PathPrefix: "/", TargetGroupMode: model.EdgeRouteIntentGroupModeAllGroups}}}
	first := edgeRouteIntentSnapshotGeneration(snapshot)
	snapshot.GeneratedAt = snapshot.GeneratedAt.Add(time.Hour)
	testkit.Equal(t, edgeRouteIntentSnapshotGeneration(snapshot), first)
}

func TestEdgeRouteIntentProjectionIgnoresSourceTimestamps(t *testing.T) {
	t.Parallel()
	binding := model.EdgeRouteBinding{
		Hostname:      "app.example.com",
		PathPrefix:    "/",
		RouteKind:     model.EdgeRouteKindCustomDomain,
		RoutePolicy:   model.EdgeRoutePolicyEnabled,
		UpstreamKind:  model.EdgeRouteUpstreamKindKubernetesService,
		UpstreamScope: model.EdgeRouteUpstreamScopeLocalService,
		UpstreamURL:   "http://app.example.svc.cluster.local:8080",
		ServicePort:   8080,
		TLSPolicy:     model.EdgeRouteTLSPolicyCustomDomain,
		Status:        model.EdgeRouteStatusActive,
		CreatedAt:     time.Date(2026, 8, 1, 1, 2, 3, 0, time.UTC),
		UpdatedAt:     time.Date(2026, 8, 2, 1, 2, 3, 0, time.UTC),
	}
	first := edgeRouteIntentFromBinding(binding, model.EdgeRoutePolicy{}, time.Time{})
	binding.CreatedAt = binding.CreatedAt.Add(24 * time.Hour)
	binding.UpdatedAt = binding.UpdatedAt.Add(time.Minute)
	second := edgeRouteIntentFromBinding(binding, model.EdgeRoutePolicy{}, time.Time{})
	testkit.Requiref(t, !(!first.CreatedAt.IsZero() || !first.UpdatedAt.IsZero() || !second.CreatedAt.IsZero() || !second.UpdatedAt.IsZero()), "RouteIntent projected non-serving source timestamps: first=%+v second=%+v", first, second)
	testkit.Requiref(t, !(!reflect.DeepEqual(first, second) || first.Generation != second.Generation), "source timestamp refresh changed RouteIntent: first=%+v second=%+v", first, second)
	before := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{first}}
	after := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{second}}
	testkit.Require(t, edgeRouteIntentSnapshotGeneration(before) == edgeRouteIntentSnapshotGeneration(after), "source timestamp refresh changed RouteIntent snapshot generation")
}

func edgeRouteIntentTestKeyring() platformcontrol.PlatformComponentIdentityKeyring {
	return platformcontrol.PlatformComponentIdentityKeyring{ActiveKeyID: "edge-route-intent-test-key", Keys: map[string]string{"edge-route-intent-test-key": "edge-route-intent-test-secret"}}
}

func edgeRouteIntentTestClaims(component, scope string, artifactKinds []string) *platformcontrol.PlatformComponentIdentityClaims {
	return &platformcontrol.PlatformComponentIdentityClaims{CredentialID: "edge-control-route-intent-reader", Component: component, NodeID: "edge-control-shadow-1", ScopeKey: scope, ArtifactKinds: artifactKinds}
}

func edgeRouteIntentActiveInstance(edgeID, edgeGroupID, publicIPv4 string) model.EdgeNodeInstance {
	node := model.EdgeNode{ID: edgeID, EdgeGroupID: edgeGroupID, PublicIPv4: publicIPv4, Status: model.EdgeHealthHealthy, Healthy: true, TLSStatus: model.EdgeTLSStatusReady}
	return model.EdgeNodeInstance{EdgeID: edgeID, EdgeGroupID: edgeGroupID, Slot: model.EdgeSlotDirect, InstanceUID: "test-" + edgeID, ReleaseEpoch: "test-" + edgeGroupID, Node: node}
}

func TestEdgeRouteBundleETagMatchesAndFormat(t *testing.T) {
	t.Parallel()
	gen := "route-intents-gen-42"
	etag := edgeRouteBundleETag(gen)
	testkit.Requiref(t, !(!strings.HasPrefix(etag, "\"") || !strings.HasSuffix(etag, "\"")), "expected quoted ETag, got %q", etag)
	testkit.Requiref(t, edgeRouteBundleETagMatches(etag, gen), "expected exact ETag %q to match generation %q", etag, gen)
	testkit.Requiref(t, edgeRouteBundleETagMatches("W/"+etag, gen), "expected weak ETag to match generation %q", gen)
	testkit.Requiref(t, edgeRouteBundleETagMatches("\"other\", "+etag, gen), "expected comma-separated ETag list to match generation %q", gen)
	testkit.Require(t, !edgeRouteBundleETagMatches("*", gen), "expected wildcard ETag not to match exact generation")
	testkit.Require(t, !edgeRouteBundleETagMatches("\"different\"", gen), "expected mismatched ETag not to match")
	testkit.Require(t, !edgeRouteBundleETagMatches("", gen), "expected empty If-None-Match not to match")
}

type staticEdgeRouteIntentSource struct {
	apps     []model.App
	domains  []model.AppDomain
	runtimes []model.Runtime
}

func (s staticEdgeRouteIntentSource) EdgeRoutePolicyTime() (time.Time, error) {
	return time.Time{}, nil
}
func (s staticEdgeRouteIntentSource) ListAppsMetadata(string, bool) ([]model.App, error) {
	return append([]model.App(nil), s.apps...), nil
}
func (s staticEdgeRouteIntentSource) ListVerifiedAppDomains() ([]model.AppDomain, error) {
	return append([]model.AppDomain(nil), s.domains...), nil
}
func (s staticEdgeRouteIntentSource) ListProjectRouteTables(string, bool) ([]model.ProjectRouteTable, error) {
	return nil, nil
}
func (s staticEdgeRouteIntentSource) ListRuntimes(string, bool) ([]model.Runtime, error) {
	return append([]model.Runtime(nil), s.runtimes...), nil
}
func (s staticEdgeRouteIntentSource) ListEdgeRoutePolicies() ([]model.EdgeRoutePolicy, error) {
	return nil, nil
}
func (s staticEdgeRouteIntentSource) ListAppReleases(model.AppReleaseFilter) ([]model.AppRelease, error) {
	return nil, nil
}
func (s staticEdgeRouteIntentSource) ListAppTrafficPolicies(string, bool) ([]model.AppTrafficPolicy, error) {
	return nil, nil
}

type delayDNSResolver struct {
	delay time.Duration
}

func (r delayDNSResolver) LookupIPAddr(ctx context.Context, _ string) ([]net.IPAddr, error) {
	if r.delay > 0 {
		select {
		case <-time.After(r.delay):
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return []net.IPAddr{{IP: net.ParseIP("127.0.0.1")}}, nil
}

func (r delayDNSResolver) LookupCNAME(context.Context, string) (string, error) { return "", nil }
func (r delayDNSResolver) LookupTXT(context.Context, string) ([]string, error) { return nil, nil }

func TestDeriveEdgeRouteIntentSnapshotPinsEvaluationTimeAcrossRoutes(t *testing.T) {
	t.Parallel()
	synctest.Test(t, verifyRouteIntentSnapshotEvaluationTime)
}

func verifyRouteIntentSnapshotEvaluationTime(t *testing.T) {
	app := model.App{ID: "app_pinned_eval", TenantID: "tenant_eval", Name: "frontend", Route: &model.AppRoute{Hostname: "frontend.example.test", ServicePort: 3000}, Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Image: "registry.example/frontend:v1", Ports: []int{3000}}, Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1}}
	managed := testkit.Must(runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{})))(t)
	managed.Metadata.Generation = 1
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, DesiredReplicas: 1, ReadyReplicas: 1, ObservedGeneration: 1, Message: "deployment ready (1/1 replicas)"}
	present := true
	physical := 1
	// Set RefreshedAt so that it is fresh when snapshot derivation starts,
	// and crosses the 60s freshness window during DNS lookups between platform and domain routes.
	refreshedAt := time.Now().UTC().Add(-59850 * time.Millisecond)
	server := &Server{log: log.New(io.Discard, "", 0), managedAppStatusCache: newManagedAppStatusCache(time.Minute, time.Minute), dnsResolver: delayDNSResolver{delay: 250 * time.Millisecond}}
	server.managedAppStatusCache.SetList(managedAppStatusListData{
		Items:       map[string]runtime.ManagedAppObject{app.ID: managed},
		Evidence:    map[string]managedAppRuntimeEvidence{app.ID: {NamespacePresent: &present, ServicePresent: &present, EndpointPresent: &present, EndpointReady: &present, PhysicalReplicas: &physical, ServingReplicas: &physical, PhysicalDesiredReplicas: &physical, ImagePresent: &present, ImageRef: app.Spec.Image}},
		OK:          true,
		ClusterID:   "cluster-eval-uid",
		RefreshedAt: refreshedAt,
		ExpiresAt:   time.Now().UTC().Add(time.Minute),
	})
	source := staticEdgeRouteIntentSource{
		apps:     []model.App{app},
		domains:  []model.AppDomain{{AppID: app.ID, TenantID: app.TenantID, Hostname: "example.test", Status: model.AppDomainStatusVerified, TLSStatus: model.AppDomainTLSStatusReady}, {AppID: app.ID, TenantID: app.TenantID, Hostname: "www.example.test", Status: model.AppDomainStatusVerified, TLSStatus: model.AppDomainTLSStatusReady}},
		runtimes: []model.Runtime{{ID: model.DefaultManagedRuntimeID, Type: model.RuntimeTypeManagedShared, Status: model.RuntimeStatusActive}},
	}
	domainsConfig := applicationDomainConfig{AppBaseDomain: "example.test"}
	snapshot, err := server.deriveEdgeRouteIntentSnapshotWithCapture(context.Background(), source, nil, nil, domainsConfig, true)
	testkit.NoErr(t, err, "derive snapshot")
	testkit.Require(t, time.Since(refreshedAt) > time.Minute, "snapshot did not straddle the observation expiry")
	testkit.Requiref(t, snapshot.GeneratedAt.Sub(refreshedAt) <= time.Minute, "expected snapshot GeneratedAt (%s) to stay pinned within observation window of %s", snapshot.GeneratedAt, refreshedAt)
	testkit.Requiref(t, len(snapshot.Routes) == 3, "expected 3 routes, got %d", len(snapshot.Routes))
	for _, route := range snapshot.Routes {
		testkit.Requiref(t, route.OriginStatus == model.EdgeRouteStatusActive, "route %s split status=%q reason=%q", route.Hostname, route.OriginStatus, route.OriginStatusReason)
	}
}

func TestEdgeRouteStatusStaleObservationReportsStaleReason(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 12, 8, 12, 40, 27, 0, time.UTC)
	ready := 1
	present := true
	app := model.App{
		ID:     "app_stale_reason",
		Spec:   model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Image: "registry.example/app:v1", Ports: []int{3000}},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
		ObservedStatus: &model.AppObservedStatus{
			Phase:                "deployed",
			Fresh:                true,
			ObservedAt:           now.Add(-65 * time.Second),
			ClusterID:            "cluster-uid",
			Generation:           1,
			ObservedGeneration:   1,
			EvidenceSource:       runtime.AppObservationSourceKubernetesAPI,
			ReadyReplicas:        &ready,
			RuntimeObjectPresent: &present,
			NamespacePresent:     &present,
			ServicePresent:       &present,
			EndpointPresent:      &present,
			EndpointReady:        &present,
			PhysicalReplicas:     &ready,
			ImagePresent:         &present,
			Message:              "deployment ready (1/1 replicas)",
		},
	}
	status, reason := edgeRouteStatusAt(app, model.DefaultManagedRuntimeID, true, now)
	testkit.Requiref(t, status == model.EdgeRouteStatusUnavailable, "expected unavailable for stale observation, got %q", status)
	testkit.Requiref(t, reason == "runtime observation is stale", "expected explicit stale reason instead of healthy message, got %q", reason)
}

func TestDeriveEdgeRouteIntentSnapshotPinsUnknownObservationTimestamp(t *testing.T) {
	t.Parallel()
	app := model.App{ID: "app_unknown_obs", TenantID: "tenant_eval", Name: "pending", Route: &model.AppRoute{Hostname: "pending.example.test", ServicePort: 3000}, Spec: model.AppSpec{RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1, Image: "registry.example/pending:v1", Ports: []int{3000}}, Status: model.AppStatus{Phase: "created", CurrentReplicas: 0}}
	server := &Server{log: log.New(io.Discard, "", 0), managedAppStatusCache: newManagedAppStatusCache(time.Minute, time.Minute)}
	source := staticEdgeRouteIntentSource{
		apps:     []model.App{app},
		runtimes: []model.Runtime{{ID: model.DefaultManagedRuntimeID, Type: model.RuntimeTypeManagedShared, Status: model.RuntimeStatusActive}},
	}
	var captured []model.App
	snapshot, err := server.deriveEdgeRouteIntentSnapshotWithCapture(context.Background(), source, func(apps []model.App) { captured = append([]model.App(nil), apps...) }, nil, applicationDomainConfig{AppBaseDomain: "example.test"}, true)
	testkit.NoErr(t, err, "derive snapshot")
	testkit.Requiref(t, len(captured) == 1 && captured[0].ObservedStatus != nil, "expected observed status on pending app: %+v", captured)
	testkit.Requiref(t, !captured[0].ObservedStatus.ObservedAt.After(snapshot.GeneratedAt), "expected observed_at (%s) <= snapshot generated_at (%s)", captured[0].ObservedStatus.ObservedAt, snapshot.GeneratedAt)
}

func TestRouteGenerationUsesBusinessSnapshotAcrossObservers(t *testing.T) {
	s, source, _ := projectionFixture(t, 1, 0)
	app := &source.apps[0]
	app.Spec.Image = ""
	app.Status = model.AppStatus{Phase: "importing", UpdatedAt: time.Date(2025, 1, 3, 10, 0, 0, 0, time.UTC)}
	snapshot, ok, _ := s.managedAppStatusCache.GetObservedList()
	if !ok {
		t.Fatal("missing observer fixture")
	}
	observedAt := time.Now().UTC()
	expected := edgeRouteDeploymentGeneration(*app)
	capture := func(at time.Time) platformIntentProjectionResponse {
		cache := managedAppStatusListData{Items: snapshot.ManagedApps(), OK: true, RefreshedAt: at, ExpiresAt: observedAt.Add(time.Minute)}
		s.managedAppStatusCache.SetList(cache)
		frozen := &platformProjectionSource{edgeRouteIntentSource: source}
		observed := map[string]model.App{}
		routes, err := s.deriveEdgeRouteIntentSnapshotWithCapture(t.Context(), frozen, func(rows []model.App) {
			for _, row := range rows {
				observed[row.ID] = row
			}
		}, nil, applicationDomainConfig{AppBaseDomain: "example.test"}, true)
		mustNoErr(t, err)
		if observed[app.ID].Status.UpdatedAt != at {
			t.Fatal("observation time was not applied")
		}
		draft, err := projectBusinessRouteDraft(routes, frozen.apps, observed, nil, nil, nil, nil, nil, nil, nil)
		mustNoErr(t, err)
		return draft
	}
	before, after := capture(observedAt.Add(-12*time.Second)), capture(observedAt)
	if len(before.Intent.Routes) != 2 || len(after.Intent.Routes) != 2 {
		t.Fatal("missing default or domain route")
	}
	if !reflect.DeepEqual(before.Intent, after.Intent) {
		t.Fatalf("same business snapshot changed with observation time: %q vs %q", before.Intent.Routes[0].DeploymentGeneration, after.Intent.Routes[0].DeploymentGeneration)
	}
	for _, route := range before.Intent.Routes {
		if route.DeploymentGeneration != expected || route.CacheNamespace == "" {
			t.Fatal("missing durable route or cache identity")
		}
	}
	app.Status.LastOperationID = "operation-next"
	changed := capture(observedAt)
	if changed.Intent.Generation == after.Intent.Generation || changed.Intent.Routes[0].CacheNamespace == after.Intent.Routes[0].CacheNamespace {
		t.Fatal("new business operation did not rotate the route and cache")
	}
}

func TestRouteGenerationRetainsDurableReleaseWhenOverlayChanges(t *testing.T) {
	now := time.Now().UTC()
	app := model.App{ID: "app-example", UpdatedAt: now}
	for _, status := range []model.AppStatus{{}, {CurrentReleaseReadyAt: &now}, {UpdatedAt: now}, {LastOperationID: "operation-a"}} {
		app.Status = status
		observed := runtime.ApplyAppObservedStatus(app, model.AppObservedStatus{ObservedAt: now.Add(time.Hour)})
		observed.Status.CurrentReleaseReadyAt = nil
		if edgeRouteDeploymentGeneration(observed) != edgeRouteDeploymentGeneration(app) {
			t.Fatal("effective runtime status took ownership of the deployment generation")
		}
	}
}
