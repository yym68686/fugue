package api

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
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
				var err error
				token, err = platformcontrol.IssuePlatformComponentIdentity(keyring, *test.claims, time.Now().UTC(), 5*time.Minute)
				if err != nil {
					t.Fatalf("issue platform component identity: %v", err)
				}
			}
			recorder := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id=edge-group-test", token, nil)
			if recorder.Code != test.wantStatus {
				t.Fatalf("expected status %d, got %d body=%s", test.wantStatus, recorder.Code, recorder.Body.String())
			}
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
	}{
		{"", "edge-group-old", 503}, {"", "cell-a", 403},
		{"cell-a", "cell-a", 503}, {"cell-a", "cell-b", 403}, {"cell-a", "edge-group-old", 403},
	} {
		claims := edgeRouteIntentTestClaims(model.PlatformConsumerComponentEdgeControl, "global", []string{model.PlatformArtifactKindEdgeRouteIntent})
		claims.AuthorityID, claims.NodeID = tc.authority, "node-a"
		token, err := platformcontrol.IssuePlatformComponentIdentity(keyring, *claims, time.Now().UTC(), time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		r := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id="+tc.group, token, nil)
		if r.Code != tc.want {
			t.Fatalf("authority=%q group=%q got=%d want=%d", tc.authority, tc.group, r.Code, tc.want)
		}
	}
}

func TestEdgeRouteIntentUsesVerifiedRouteArtifactLKG(t *testing.T) {
	t.Parallel()
	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"},
		Generation:   "route-artifact-lkg-1",
		Content: map[string]any{"routes": []any{map[string]any{
			"hostname": "artifact.fugue.pro", "upstream_url": "http://artifact:8080", "enabled": true,
		}}},
	})
	if create.Code != http.StatusCreated {
		t.Fatalf("create route artifact: %d %s", create.Code, create.Body.String())
	}
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)
	validate := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false})
	if validate.Code != http.StatusOK {
		t.Fatalf("validate route artifact: %d %s", validate.Code, validate.Body.String())
	}
	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	releaseAndVerifyFullPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	snapshot, found, err := server.edgeRouteIntentSnapshotFromVerifiedArtifact()
	if err != nil || !found {
		t.Fatalf("expected verified route artifact projection, found=%v err=%v", found, err)
	}
	if snapshot.Generation != created.Artifact.Generation || len(snapshot.Routes) != 1 || snapshot.Routes[0].Hostname != "artifact.fugue.pro" || snapshot.Routes[0].UpstreamURL != "http://artifact:8080" || snapshot.Routes[0].RoutePolicy != model.EdgeRoutePolicyEnabled || snapshot.Routes[0].UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService || snapshot.Routes[0].UpstreamScope != model.EdgeRouteUpstreamScopeCluster || snapshot.Routes[0].OriginStatus != model.EdgeRouteStatusActive {
		t.Fatalf("unexpected route artifact projection: %+v", snapshot)
	}
}

func TestEdgeRouteIntentArtifactProjectionPreservesDisabledAndPinnedSemantics(t *testing.T) {
	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	create := performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts", platformAdminKey, model.PlatformArtifactCreateRequest{
		ArtifactKind: model.PlatformArtifactKindEdgeRouteBundle,
		Scope:        model.PlatformArtifactScope{ScopeType: "global"}, Generation: "route-semantics-1",
		Content: map[string]any{"routes": []any{
			map[string]any{"hostname": "disabled.example", "upstream_url": "http://disabled:8080", "enabled": false},
			map[string]any{"hostname": "pinned.example", "upstream_url": "http://pinned:8080", "enabled": true, "edge_group_id": "edge-group-country-us"},
		}},
	})
	var created model.PlatformArtifactResponse
	mustDecodeJSON(t, create, &created)
	performJSONRequest(t, server, http.MethodPost, "/v1/admin/artifacts/"+created.Artifact.ID+"/validate", platformAdminKey, map[string]any{"dry_run": false})
	seedVerifiedPlatformArtifactAPI(t, server, platformAdminKey, created.Artifact.ID)
	snapshot, found, err := server.edgeRouteIntentSnapshotFromVerifiedArtifact()
	if err != nil || !found || len(snapshot.Routes) != 2 {
		t.Fatalf("unexpected projection: found=%v err=%v snapshot=%+v", found, err, snapshot)
	}
	for _, route := range snapshot.Routes {
		if route.Hostname == "disabled.example" && (route.OriginStatus != model.EdgeRouteStatusDisabled || route.UpstreamURL != "") {
			t.Fatalf("disabled semantics lost: %+v", route)
		}
		if route.Hostname == "pinned.example" && (route.TargetGroupMode != model.EdgeRouteIntentGroupModePinnedGroup || route.PinnedEdgeGroupID != "edge-group-country-us") {
			t.Fatalf("pinned semantics lost: %+v", route)
		}
	}
}

func TestEdgeRouteIntentSourceCannotReadEdgeInventory(t *testing.T) {
	t.Parallel()

	sourceType := reflect.TypeOf((*edgeRouteIntentSource)(nil)).Elem()
	for _, forbidden := range []string{
		"ListActiveEdgeNodes", "ListEdgeNodes", "GetEdgeActivationState",
		"ListEdgeNodeInstances", "ListEdgeGroups",
	} {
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

	before, err := server.deriveEdgeRouteIntentSnapshot(req, storeState)
	if err != nil {
		t.Fatalf("derive route intents before edge inventory: %v", err)
	}
	if before.SchemaVersion != model.EdgeRouteIntentSchemaVersionV1 || before.Generation == "" || len(before.Routes) != 1 {
		t.Fatalf("unexpected initial route intent snapshot: %+v", before)
	}
	intent := before.Routes[0]
	if intent.Hostname != app.Route.Hostname || intent.TargetGroupMode != model.EdgeRouteIntentGroupModeAllGroups || intent.PinnedEdgeGroupID != "" {
		t.Fatalf("unexpected inventory-independent intent: %+v", intent)
	}

	active := []model.EdgeNodeInstance{
		edgeRouteIntentActiveInstance("edge-us-1", "edge-group-country-us", "15.204.94.71"),
		edgeRouteIntentActiveInstance("edge-de-1", "edge-group-country-de", "51.38.126.103"),
	}
	for _, instance := range active {
		if err := recordActiveEdgeHeartbeatForAPITest(t, storeState, instance.Node); err != nil {
			t.Fatalf("record active edge heartbeat: %v", err)
		}
	}
	activateExactEpochForAPITest(t, storeState, active...)
	for _, legacy := range []model.EdgeNode{
		{ID: "edge-hk-legacy", EdgeGroupID: "edge-group-country-hk", Status: model.EdgeHealthHealthy, Healthy: true},
		{ID: "edge-jp-legacy", EdgeGroupID: "edge-group-country-jp", Status: model.EdgeHealthHealthy, Healthy: true},
	} {
		if _, _, err := storeState.UpdateEdgeHeartbeat(legacy); err != nil {
			t.Fatalf("record legacy edge heartbeat: %v", err)
		}
	}

	after, err := server.deriveEdgeRouteIntentSnapshot(req, storeState)
	if err != nil {
		t.Fatalf("derive route intents after mixed edge inventory: %v", err)
	}
	if before.Generation != after.Generation || !reflect.DeepEqual(before.Routes, after.Routes) || !reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) || !reflect.DeepEqual(before.CachePolicies, after.CachePolicies) {
		t.Fatalf("edge inventory changed route intent: before=%+v after=%+v", before, after)
	}

	payload, err := json.Marshal(after)
	if err != nil {
		t.Fatalf("marshal route intent snapshot: %v", err)
	}
	for _, forbidden := range []string{
		`"edge_group_id"`, `"selected_edge_group"`, `"fallback_edge_group_id"`,
		`"healthy_edge_node_count"`, `"edge_redundancy_status"`, `"edge_redundancy_reason"`,
		`"signature"`, `"key_id"`, `"valid_until"`,
	} {
		if strings.Contains(string(payload), forbidden) {
			t.Fatalf("route intent leaked Edge Control-owned field %s: %s", forbidden, payload)
		}
	}
}

func TestEdgeRouteIntentDiagnosticBindingsDoNotInventMaterializedGroupFacts(t *testing.T) {
	bindings := edgeRouteIntentDiagnosticBindings([]model.EdgeRouteIntent{{
		Generation:          "routeintent_all",
		Hostname:            "API.Example.com.",
		PathPrefix:          "/v1",
		RouteKind:           model.EdgeRouteKindPlatform,
		RuntimeEdgeGroupID:  "runtime-group",
		TargetGroupMode:     model.EdgeRouteIntentGroupModeAllGroups,
		MinHealthyEdgeNodes: 2,
		RoutePolicy:         model.EdgeRoutePolicyEnabled,
		UpstreamURL:         "http://app.internal",
		OriginStatus:        model.EdgeRouteStatusActive,
	}, {
		Generation:        "routeintent_pinned",
		Hostname:          "pinned.example.com",
		RouteKind:         model.EdgeRouteKindPlatform,
		TargetGroupMode:   model.EdgeRouteIntentGroupModePinnedGroup,
		PinnedEdgeGroupID: "edge-group-country-de",
		RoutePolicy:       model.EdgeRoutePolicyRouteAOnly,
		UpstreamURL:       "http://pinned.internal",
		OriginStatus:      model.EdgeRouteStatusActive,
	}})
	if len(bindings) != 2 {
		t.Fatalf("expected two diagnostic bindings, got %+v", bindings)
	}
	all := bindings[0]
	if all.Hostname != "api.example.com" || all.RuntimeEdgeGroup != "runtime-group" || all.RouteGeneration != "routeintent_all" {
		t.Fatalf("expected canonical intent fields in diagnostic binding, got %+v", all)
	}
	if all.SelectedEdgeGroup != "" || all.EdgeGroupID != "" || all.HealthyEdgeNodeCount != 0 || all.DecisionID != "" {
		t.Fatalf("diagnostic projection must not invent Edge Control facts: %+v", all)
	}
	pinned := bindings[1]
	if pinned.PolicyEdgeGroupID != "edge-group-country-de" || pinned.SelectedEdgeGroup != "" || pinned.EdgeGroupID != "" {
		t.Fatalf("pinned intent must remain policy without claiming materialization: %+v", pinned)
	}
	if pinned.UpstreamURL != "" {
		t.Fatalf("route-a-only intent must not expose an active edge upstream: %+v", pinned)
	}
}

func TestValidateEdgeRouteIntentSnapshotForDiagnosticsRejectsDrift(t *testing.T) {
	intent := model.EdgeRouteIntent{
		Hostname:        "api.example.com",
		RouteKind:       model.EdgeRouteKindPlatform,
		TargetGroupMode: model.EdgeRouteIntentGroupModeAllGroups,
		RoutePolicy:     model.EdgeRoutePolicyEnabled,
		UpstreamURL:     "http://app.internal",
		OriginStatus:    model.EdgeRouteStatusActive,
	}
	intent.Generation = edgeRouteIntentGeneration(intent)
	snapshot := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{intent}}
	snapshot.Generation = edgeRouteIntentSnapshotGeneration(snapshot)
	if err := validateEdgeRouteIntentSnapshotForDiagnostics(snapshot); err != nil {
		t.Fatalf("expected canonical snapshot to validate: %v", err)
	}

	drifted := snapshot
	drifted.Routes = append([]model.EdgeRouteIntent(nil), snapshot.Routes...)
	drifted.Routes[0].UpstreamURL = "http://different.internal"
	drifted.Generation = edgeRouteIntentSnapshotGeneration(drifted)
	if err := validateEdgeRouteIntentSnapshotForDiagnostics(drifted); err == nil || !strings.Contains(err.Error(), "identity is invalid") {
		t.Fatalf("expected route generation drift rejection, got %v", err)
	}

	missingGroup := snapshot
	missingGroup.Routes = append([]model.EdgeRouteIntent(nil), snapshot.Routes...)
	missingGroup.Routes[0].TargetGroupMode = model.EdgeRouteIntentGroupModePinnedGroup
	missingGroup.Routes[0].Generation = edgeRouteIntentGeneration(missingGroup.Routes[0])
	missingGroup.Generation = edgeRouteIntentSnapshotGeneration(missingGroup)
	if err := validateEdgeRouteIntentSnapshotForDiagnostics(missingGroup); err == nil || !strings.Contains(err.Error(), "missing edge group") {
		t.Fatalf("expected missing pinned group rejection, got %v", err)
	}
}

func TestEdgeRouteIntentTreatsTrafficPlacementAsDNSDrain(t *testing.T) {
	t.Parallel()

	now := time.Date(2026, 8, 16, 22, 0, 0, 0, time.UTC)
	binding := model.EdgeRouteBinding{
		Hostname:   "api.example.test",
		PathPrefix: "/",
		AppID:      "app-api",
		TenantID:   "tenant-platform",
		RouteKind:  model.EdgeRouteKindPlatform,
		Status:     model.EdgeRouteStatusActive,
	}
	policy := model.EdgeRoutePolicy{
		AppID:                binding.AppID,
		TenantID:             binding.TenantID,
		EdgeGroupID:          "edge-group-country-us",
		ExcludedEdgeIDs:      []string{"vps-de"},
		ExcludedEdgeGroupIDs: []string{"edge-group-country-de"},
		ExclusionReason:      "traffic-safety-stage0",
		RoutePolicy:          model.EdgeRoutePolicyEnabled,
		Enabled:              true,
	}

	intent := edgeRouteIntentFromBinding(binding, policy, now)
	if intent.TargetGroupMode != model.EdgeRouteIntentGroupModeAllGroups || intent.PinnedEdgeGroupID != "" {
		t.Fatalf("traffic placement revoked Edge routes: %+v", intent)
	}
	if !reflect.DeepEqual(intent.ExcludedEdgeIDs, policy.ExcludedEdgeIDs) || !reflect.DeepEqual(intent.ExcludedEdgeGroupIDs, policy.ExcludedEdgeGroupIDs) {
		t.Fatalf("traffic drain evidence was not preserved: %+v", intent)
	}
}

func TestEdgeRouteIntentEndpointReadIsDeterministic(t *testing.T) {
	t.Parallel()

	storeState, server, _, _, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	deployAppForEdgeRouteTest(t, storeState, app)
	active := []model.EdgeNodeInstance{
		edgeRouteIntentActiveInstance("edge-us-1", "edge-group-country-us", "15.204.94.71"),
		edgeRouteIntentActiveInstance("edge-de-1", "edge-group-country-de", "51.38.126.103"),
	}
	for _, instance := range active {
		if err := recordActiveEdgeHeartbeatForAPITest(t, storeState, instance.Node); err != nil {
			t.Fatalf("record active edge heartbeat: %v", err)
		}
	}
	activateExactEpochForAPITest(t, storeState, active...)

	req := httptest.NewRequest(http.MethodGet, "/v1/edge/route-intents", nil)
	before, err := server.deriveEdgeRouteIntentSnapshot(req, storeState)
	if err != nil {
		t.Fatalf("derive first route intent snapshot: %v", err)
	}
	after, err := server.deriveEdgeRouteIntentSnapshot(req, storeState)
	if err != nil {
		t.Fatalf("derive second route intent snapshot: %v", err)
	}
	if before.Generation != after.Generation ||
		!reflect.DeepEqual(before.Routes, after.Routes) ||
		!reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) ||
		!reflect.DeepEqual(before.CachePolicies, after.CachePolicies) {
		t.Fatalf("read-only RouteIntent is not deterministic: before=%+v after=%+v", before, after)
	}
}

func TestEdgeRouteIntentGenerationIgnoresTransportTimestamp(t *testing.T) {
	t.Parallel()

	snapshot := model.EdgeRouteIntentSnapshot{
		SchemaVersion: model.EdgeRouteIntentSchemaVersionV1,
		GeneratedAt:   time.Date(2026, 8, 3, 1, 2, 3, 0, time.UTC),
		Routes: []model.EdgeRouteIntent{{
			Hostname: "app.example.com", PathPrefix: "/", TargetGroupMode: model.EdgeRouteIntentGroupModeAllGroups,
		}},
	}
	first := edgeRouteIntentSnapshotGeneration(snapshot)
	snapshot.GeneratedAt = snapshot.GeneratedAt.Add(time.Hour)
	if second := edgeRouteIntentSnapshotGeneration(snapshot); first != second {
		t.Fatalf("transport timestamp changed generation: first=%s second=%s", first, second)
	}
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

	if !first.CreatedAt.IsZero() || !first.UpdatedAt.IsZero() || !second.CreatedAt.IsZero() || !second.UpdatedAt.IsZero() {
		t.Fatalf("RouteIntent projected non-serving source timestamps: first=%+v second=%+v", first, second)
	}
	if !reflect.DeepEqual(first, second) || first.Generation != second.Generation {
		t.Fatalf("source timestamp refresh changed RouteIntent: first=%+v second=%+v", first, second)
	}
	before := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{first}}
	after := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{second}}
	if edgeRouteIntentSnapshotGeneration(before) != edgeRouteIntentSnapshotGeneration(after) {
		t.Fatal("source timestamp refresh changed RouteIntent snapshot generation")
	}
}

func edgeRouteIntentTestKeyring() platformcontrol.PlatformComponentIdentityKeyring {
	return platformcontrol.PlatformComponentIdentityKeyring{
		ActiveKeyID: "edge-route-intent-test-key",
		Keys: map[string]string{
			"edge-route-intent-test-key": "edge-route-intent-test-secret",
		},
	}
}

func edgeRouteIntentTestClaims(component, scope string, artifactKinds []string) *platformcontrol.PlatformComponentIdentityClaims {
	return &platformcontrol.PlatformComponentIdentityClaims{
		CredentialID: "edge-control-route-intent-reader", Component: component, NodeID: "edge-control-shadow-1",
		ScopeKey: scope, ArtifactKinds: artifactKinds,
	}
}

func edgeRouteIntentActiveInstance(edgeID, edgeGroupID, publicIPv4 string) model.EdgeNodeInstance {
	node := model.EdgeNode{
		ID: edgeID, EdgeGroupID: edgeGroupID, PublicIPv4: publicIPv4,
		Status: model.EdgeHealthHealthy, Healthy: true, TLSStatus: model.EdgeTLSStatusReady,
	}
	return model.EdgeNodeInstance{
		EdgeID: edgeID, EdgeGroupID: edgeGroupID, Slot: model.EdgeSlotDirect,
		InstanceUID: "test-" + edgeID, ReleaseEpoch: "test-" + edgeGroupID, Node: node,
	}
}

func TestEdgeRouteBundleETagMatchesAndFormat(t *testing.T) {
	t.Parallel()
	gen := "route-intents-gen-42"
	etag := edgeRouteBundleETag(gen)
	if !strings.HasPrefix(etag, "\"") || !strings.HasSuffix(etag, "\"") {
		t.Fatalf("expected quoted ETag, got %q", etag)
	}
	if !edgeRouteBundleETagMatches(etag, gen) {
		t.Fatalf("expected exact ETag %q to match generation %q", etag, gen)
	}
	if !edgeRouteBundleETagMatches("W/"+etag, gen) {
		t.Fatalf("expected weak ETag to match generation %q", gen)
	}
	if !edgeRouteBundleETagMatches("\"other\", "+etag, gen) {
		t.Fatalf("expected comma-separated ETag list to match generation %q", gen)
	}
	if edgeRouteBundleETagMatches("*", gen) {
		t.Fatal("expected wildcard ETag not to match exact generation")
	}
	if edgeRouteBundleETagMatches("\"different\"", gen) {
		t.Fatal("expected mismatched ETag not to match")
	}
	if edgeRouteBundleETagMatches("", gen) {
		t.Fatal("expected empty If-None-Match not to match")
	}
}
