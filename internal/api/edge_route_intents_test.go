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
	"fugue/internal/testkit"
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
				mustNoErr(t, err)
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
		mustNoErr(t, err)
		r := performJSONRequest(t, server, http.MethodGet, "/v1/edge/route-intents?edge_group_id="+tc.group, token, nil)
		testkit.Requiref(t, r.Code == tc.want, "authority=%q group=%q got=%d want=%d", tc.authority, tc.group, r.Code, tc.want)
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
	testkit.Requiref(t, !(err != nil || !found || len(snapshot.Routes) != 2), "unexpected projection: found=%v err=%v snapshot=%+v", found, err, snapshot)
	for _, route := range snapshot.Routes {
		testkit.Requiref(t, !(route.Hostname == "disabled.example" && (route.OriginStatus != model.EdgeRouteStatusDisabled || route.UpstreamURL != "")), "disabled semantics lost: %+v", route)
		testkit.Requiref(t, !(route.Hostname == "pinned.example" && (route.TargetGroupMode != model.EdgeRouteIntentGroupModePinnedGroup || route.PinnedEdgeGroupID != "edge-group-country-us")), "pinned semantics lost: %+v", route)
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
	mustNoErr(t, err)
	testkit.Requiref(t, !(before.SchemaVersion != model.EdgeRouteIntentSchemaVersionV1 || before.Generation == "" || len(before.Routes) != 1), "unexpected initial route intent snapshot: %+v", before)
	intent := before.Routes[0]
	testkit.Requiref(t, !(intent.Hostname != app.Route.Hostname || intent.TargetGroupMode != model.EdgeRouteIntentGroupModeAllGroups || intent.PinnedEdgeGroupID != ""), "unexpected inventory-independent intent: %+v", intent)

	active := []model.EdgeNodeInstance{
		edgeRouteIntentActiveInstance("edge-us-1", "edge-group-country-us", "15.204.94.71"),
		edgeRouteIntentActiveInstance("edge-de-1", "edge-group-country-de", "51.38.126.103"),
	}
	for _, instance := range active {
		mustNoErr(t, recordActiveEdgeHeartbeatForAPITest(t, storeState, instance.Node))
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
	mustNoErr(t, err)
	testkit.Requiref(t, !(before.Generation != after.Generation || !reflect.DeepEqual(before.Routes, after.Routes) || !reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) || !reflect.DeepEqual(before.CachePolicies, after.CachePolicies)), "edge inventory changed route intent: before=%+v after=%+v", before, after)

	payload, err := json.Marshal(after)
	mustNoErr(t, err)
	for _, forbidden := range []string{
		`"edge_group_id"`, `"selected_edge_group"`, `"fallback_edge_group_id"`,
		`"healthy_edge_node_count"`, `"edge_redundancy_status"`, `"edge_redundancy_reason"`,
		`"signature"`, `"key_id"`, `"valid_until"`,
	} {
		testkit.Requiref(t, !strings.Contains(string(payload), forbidden), "route intent leaked Edge Control-owned field %s: %s", forbidden, payload)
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
	testkit.Requiref(t, len(bindings) == 2, "expected two diagnostic bindings, got %+v", bindings)
	all := bindings[0]
	testkit.Requiref(t, !(all.Hostname != "api.example.com" || all.RuntimeEdgeGroup != "runtime-group" || all.RouteGeneration != "routeintent_all"), "expected canonical intent fields in diagnostic binding, got %+v", all)
	testkit.Requiref(t, !(all.SelectedEdgeGroup != "" || all.EdgeGroupID != "" || all.HealthyEdgeNodeCount != 0 || all.DecisionID != ""), "diagnostic projection must not invent Edge Control facts: %+v", all)
	pinned := bindings[1]
	testkit.Requiref(t, !(pinned.PolicyEdgeGroupID != "edge-group-country-de" || pinned.SelectedEdgeGroup != "" || pinned.EdgeGroupID != ""), "pinned intent must remain policy without claiming materialization: %+v", pinned)
	testkit.Requiref(t, pinned.UpstreamURL == "", "route-a-only intent must not expose an active edge upstream: %+v", pinned)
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
	mustNoErr(t, validateEdgeRouteIntentSnapshotForDiagnostics(snapshot))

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
	testkit.Requiref(t, !(intent.TargetGroupMode != model.EdgeRouteIntentGroupModeAllGroups || intent.PinnedEdgeGroupID != ""), "traffic placement revoked Edge routes: %+v", intent)
	testkit.Requiref(t, !(!reflect.DeepEqual(intent.ExcludedEdgeIDs, policy.ExcludedEdgeIDs) || !reflect.DeepEqual(intent.ExcludedEdgeGroupIDs, policy.ExcludedEdgeGroupIDs)), "traffic drain evidence was not preserved: %+v", intent)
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
		mustNoErr(t, recordActiveEdgeHeartbeatForAPITest(t, storeState, instance.Node))
	}
	activateExactEpochForAPITest(t, storeState, active...)

	req := httptest.NewRequest(http.MethodGet, "/v1/edge/route-intents", nil)
	before, err := server.deriveEdgeRouteIntentSnapshot(req, storeState)
	mustNoErr(t, err)
	after, err := server.deriveEdgeRouteIntentSnapshot(req, storeState)
	mustNoErr(t, err)
	testkit.Requiref(t, !(before.Generation != after.Generation ||
		!reflect.DeepEqual(before.Routes, after.Routes) ||
		!reflect.DeepEqual(before.TLSAllowlist, after.TLSAllowlist) ||
		!reflect.DeepEqual(before.CachePolicies, after.CachePolicies)), "read-only RouteIntent is not deterministic: before=%+v after=%+v", before, after)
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

	testkit.Requiref(t, !(!first.CreatedAt.IsZero() || !first.UpdatedAt.IsZero() || !second.CreatedAt.IsZero() || !second.UpdatedAt.IsZero()), "RouteIntent projected non-serving source timestamps: first=%+v second=%+v", first, second)
	testkit.Requiref(t, !(!reflect.DeepEqual(first, second) || first.Generation != second.Generation), "source timestamp refresh changed RouteIntent: first=%+v second=%+v", first, second)
	before := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{first}}
	after := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Routes: []model.EdgeRouteIntent{second}}
	testkit.Require(t, edgeRouteIntentSnapshotGeneration(before) == edgeRouteIntentSnapshotGeneration(after), "source timestamp refresh changed RouteIntent snapshot generation")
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
	testkit.Requiref(t, !(!strings.HasPrefix(etag, "\"") || !strings.HasSuffix(etag, "\"")), "expected quoted ETag, got %q", etag)
	testkit.Requiref(t, edgeRouteBundleETagMatches(etag, gen), "expected exact ETag %q to match generation %q", etag, gen)
	testkit.Requiref(t, edgeRouteBundleETagMatches("W/"+etag, gen), "expected weak ETag to match generation %q", gen)
	testkit.Requiref(t, edgeRouteBundleETagMatches("\"other\", "+etag, gen), "expected comma-separated ETag list to match generation %q", gen)
	testkit.Require(t, !edgeRouteBundleETagMatches("*", gen), "expected wildcard ETag not to match exact generation")
	testkit.Require(t, !edgeRouteBundleETagMatches("\"different\"", gen), "expected mismatched ETag not to match")
	testkit.Require(t, !edgeRouteBundleETagMatches("", gen), "expected empty If-None-Match not to match")
}
