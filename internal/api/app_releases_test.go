package api

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
	releasevalues "fugue/internal/releaseflow/contract"
)

func TestPromotedTargetNeedsVersionBoundEdgeEvidence(t *testing.T) {
	st, s, key, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	initial := performJSONRequest(t, s, http.MethodGet, "/v1/apps/"+app.ID+"/traffic", key, nil)
	if initial.Code != http.StatusOK {
		t.Fatal(initial.Body.String())
	}
	ctx := context.Background()
	op, err := st.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec})
	if err != nil {
		t.Fatal(err)
	}
	op, ok, err := st.TryClaimPendingOperation(op.ID)
	if err != nil || !ok {
		t.Fatalf("claim release operation: %v", err)
	}
	r, err := st.CreateAppRelease(model.AppRelease{TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRoleCandidate,
		Status: model.AppReleaseStatusCreating, RuntimeID: model.DefaultManagedRuntimeID, DeploymentName: "candidate", ServiceName: "candidate", ResolvedImageRef: app.Spec.Image})
	if err != nil {
		t.Fatal(err)
	}
	r, err = st.BindAppReleaseWorkload(ctx, r, model.AppReleaseWorkload{OperationID: op.ID, Namespace: "test",
		DeploymentName: r.DeploymentName, DeploymentUID: "deployment-uid", DeploymentGeneration: 1, ServiceName: r.ServiceName,
		ServiceUID: "service-uid", ReleaseKey: "test-release-key", RuntimeID: r.RuntimeID, ImageRef: r.ResolvedImageRef})
	if err != nil {
		t.Fatal(err)
	}
	r.Status = model.AppReleaseStatusReady
	if _, err := st.UpdateAppRelease(r); err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Add(-time.Second)
	if _, err := st.PromoteAppRelease(ctx, releasevalues.Promotion{AppID: app.ID, TenantID: app.TenantID, ReleaseID: r.ID, Weight: 100, At: at}); err != nil {
		t.Fatal(err)
	}
	policy, err := st.GetAppTrafficPolicy(app.TenantID, false, app.ID)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := st.GetAppRelease(app.TenantID, false, r.ID)
	if err != nil || raw.Status != model.AppReleaseStatusServing {
		t.Fatalf("legacy Controller lifecycle changed: %v %v", raw.Status, err)
	}
	check := func(wantVerified bool) {
		t.Helper()
		for _, path := range []string{"releases", "traffic"} {
			res := performJSONRequest(t, s, http.MethodGet, "/v1/apps/"+app.ID+"/"+path, key, nil)
			if res.Code != http.StatusOK {
				t.Fatal(res.Body.String())
			}
			var out appReleaseListResponse
			mustDecodeJSON(t, res, &out)
			found := false
			for _, release := range out.Releases {
				if release.ID != r.ID {
					continue
				}
				if (release.TrafficDeliveryVerifiedAt != nil) != wantVerified || (release.Status == model.AppReleaseStatusServing) != wantVerified ||
					out.Traffic == nil || out.Traffic.StableWeight != 100 {
					t.Fatalf("%s diverged: status %s, confirmed %v, desired %+v", path, release.Status, release.TrafficDeliveryVerifiedAt, out.Traffic)
				}
				found = true
				break
			}
			if !found {
				t.Fatalf("missing release in %s response", path)
			}
		}
	}
	check(false)
	attempt, err := st.CreateReleaseAttempt(model.ReleaseAttempt{TenantID: app.TenantID, AppID: app.ID, TriggerType: "manual", SourceOperationID: op.ID})
	if err != nil {
		t.Fatal(err)
	}
	record := func(releaseID string, revision time.Time) {
		t.Helper()
		_, err := st.RecordReleaseStep(model.ReleaseStep{TenantID: app.TenantID, ReleaseAttemptID: attempt.ID,
			OperationID: op.ID, Type: model.ReleaseStepTypeHealthCheck, Status: model.ReleaseStepStatusCompleted,
			Payload: map[string]any{"phase": "edge_bundle_wait", "app_release_id": releaseID,
				"verified_traffic_policy_updated_at": revision.UTC().Format(time.RFC3339Nano)}})
		if err != nil {
			t.Fatal(err)
		}
	}
	record("unrelated-release", policy.UpdatedAt)
	record(r.ID, policy.UpdatedAt.Add(-time.Second))
	check(false)
	record(r.ID, policy.UpdatedAt)
	check(true)
}

func TestRetiredAppReleaseCannotChangeServingTraffic(t *testing.T) {
	_, s, key, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	get := performJSONRequest(t, s, http.MethodGet, "/v1/apps/"+app.ID+"/traffic", key, nil)
	if get.Code != http.StatusOK {
		t.Fatal(get.Body.String())
	}
	var before appTrafficResponse
	mustDecodeJSON(t, get, &before)
	policy, err := s.store.GetAppTrafficPolicy(app.TenantID, false, app.ID)
	if err != nil || policy.StableReleaseID != before.Traffic.StableReleaseID {
		t.Fatal("initial stable policy was not persisted", err)
	}
	stable, err := s.store.GetAppRelease(app.TenantID, false, before.Traffic.StableReleaseID)
	if err != nil {
		t.Fatal(err)
	}
	imported := performJSONRequest(t, s, http.MethodPost, "/v1/apps/"+app.ID+"/releases", key, appReleaseCreateRequest{
		Role: model.AppReleaseRoleRetired, Status: model.AppReleaseStatusRetired, UpstreamURL: "http://retired.example.test",
	})
	if imported.Code != http.StatusCreated {
		t.Fatalf("historical release creation changed: %d %s", imported.Code, imported.Body.String())
	}
	var importedResponse appReleaseResponse
	mustDecodeJSON(t, imported, &importedResponse)
	id := importedResponse.Release.ID
	for _, weight := range []int{50, 100} {
		resp := performJSONRequest(t, s, http.MethodPost, "/v1/apps/"+app.ID+"/releases/"+id+"/promote", key, appReleasePromoteRequest{CandidateWeight: &weight})
		if resp.Code != http.StatusConflict {
			t.Fatalf("retired promote status %d: %s", resp.Code, resp.Body.String())
		}
	}
	resp := performJSONRequest(t, s, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", key, appTrafficPatchRequest{StableReleaseID: id})
	if resp.Code != http.StatusConflict {
		t.Fatalf("retired traffic status %d: %s", resp.Code, resp.Body.String())
	}
	after, err := s.store.GetAppTrafficPolicy(app.TenantID, false, app.ID)
	if err != nil || !reflect.DeepEqual(policy, after) {
		t.Fatal("rejected retirement changed policy", err)
	}
	afterStable, err := s.store.GetAppRelease(app.TenantID, false, stable.ID)
	if err != nil || !reflect.DeepEqual(stable, afterStable) {
		t.Fatal("rejected promotion changed current stable", err)
	}
}

func TestAppReleaseTrafficAPI(t *testing.T) {
	t.Parallel()

	_, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)

	getTraffic := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/traffic", apiKey, nil)
	if getTraffic.Code != http.StatusOK {
		t.Fatalf("expected get traffic status 200, got %d body=%s", getTraffic.Code, getTraffic.Body.String())
	}
	var trafficResponse appTrafficResponse
	mustDecodeJSON(t, getTraffic, &trafficResponse)
	if trafficResponse.Traffic.StableWeight != 100 || trafficResponse.Traffic.CandidateWeight != 0 {
		t.Fatalf("expected stable-only default traffic, got %+v", trafficResponse.Traffic)
	}
	if trafficResponse.Traffic.StableReleaseID == "" {
		t.Fatalf("expected stable release id: %+v", trafficResponse.Traffic)
	}

	createCandidate := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases", apiKey, appReleaseCreateRequest{
		Role:        model.AppReleaseRoleCandidate,
		UpstreamURL: "http://candidate.internal",
		Status:      model.AppReleaseStatusReady,
	})
	if createCandidate.Code != http.StatusCreated {
		t.Fatalf("expected create release status 201, got %d body=%s", createCandidate.Code, createCandidate.Body.String())
	}
	var releaseResponse appReleaseResponse
	mustDecodeJSON(t, createCandidate, &releaseResponse)

	stableWeight := 90
	candidateWeight := 10
	patchTraffic := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", apiKey, appTrafficPatchRequest{
		Mode:               model.AppTrafficModeCanary,
		CandidateReleaseID: releaseResponse.Release.ID,
		StableWeight:       &stableWeight,
		CandidateWeight:    &candidateWeight,
	})
	if patchTraffic.Code != http.StatusOK {
		t.Fatalf("expected patch traffic status 200, got %d body=%s", patchTraffic.Code, patchTraffic.Body.String())
	}
	mustDecodeJSON(t, patchTraffic, &trafficResponse)
	if trafficResponse.Traffic.StableWeight != 90 || trafficResponse.Traffic.CandidateWeight != 10 {
		t.Fatalf("unexpected patched traffic: %+v", trafficResponse.Traffic)
	}
	if trafficResponse.Traffic.CandidateReleaseID != releaseResponse.Release.ID {
		t.Fatalf("expected candidate release %q, got %+v", releaseResponse.Release.ID, trafficResponse.Traffic)
	}
}

func TestAppTrafficPatchPreservesVersionForIdenticalIntent(t *testing.T) {
	t.Parallel()
	_, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	response := performJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/traffic", apiKey, nil)
	if response.Code != http.StatusOK {
		t.Fatal(response.Body.String())
	}
	var before appTrafficResponse
	mustDecodeJSON(t, response, &before)
	response = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", apiKey, appTrafficPatchRequest{})
	if response.Code != http.StatusOK {
		t.Fatal(response.Body.String())
	}
	var after appTrafficResponse
	mustDecodeJSON(t, response, &after)
	if !reflect.DeepEqual(after.Traffic, before.Traffic) {
		t.Fatal("identical traffic PATCH restarted retirement grace")
	}
	response = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", apiKey, appTrafficPatchRequest{StickyHeader: "X-Release"})
	if response.Code != http.StatusOK {
		t.Fatal(response.Body.String())
	}
	mustDecodeJSON(t, response, &after)
	if after.Traffic.StickyHeader != "X-Release" || !after.Traffic.UpdatedAt.After(before.Traffic.UpdatedAt) {
		t.Fatal("real traffic PATCH did not advance routing version")
	}
}

func TestAppReleaseGateMetricsUseReleaseID(t *testing.T) {
	t.Parallel()

	_, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	candidateUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/health" {
			t.Fatalf("expected candidate health probe, got %q", r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(candidateUpstream.Close)

	var clickHouseQuery string
	clickHouse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clickHouseQuery = r.URL.Query().Get("query")
		_, _ = w.Write([]byte(`{"request_count":12,"error_5xx_count":0,"edge_upstream_error_count":0,"p95_ttfb_ms":91,"p99_duration_ms":142}` + "\n"))
	}))
	t.Cleanup(clickHouse.Close)
	server.observabilityConfig = observability.Config{
		Enabled:       true,
		ClickHouseDSN: clickHouse.URL + "?database=fugue_observability",
	}.Normalize()

	createCandidate := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases", apiKey, appReleaseCreateRequest{
		Role:        model.AppReleaseRoleCandidate,
		UpstreamURL: candidateUpstream.URL,
		Status:      model.AppReleaseStatusReady,
	})
	if createCandidate.Code != http.StatusCreated {
		t.Fatalf("expected create release status 201, got %d body=%s", createCandidate.Code, createCandidate.Body.String())
	}
	var releaseResponse appReleaseResponse
	mustDecodeJSON(t, createCandidate, &releaseResponse)

	gateRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases/"+releaseResponse.Release.ID+"/gate/evaluate", apiKey, appReleaseGateRequest{
		Policy: &model.AppReleaseGatePolicy{
			WindowSeconds:        60,
			MinCandidateRequests: 5,
		},
	})
	if gateRecorder.Code != http.StatusOK {
		t.Fatalf("expected gate status 200, got %d body=%s", gateRecorder.Code, gateRecorder.Body.String())
	}
	var gateResponse appReleaseGateResponse
	mustDecodeJSON(t, gateRecorder, &gateResponse)
	if gateResponse.Gate.Status != model.AppReleaseGateStatusPass {
		t.Fatalf("expected gate pass, got %+v", gateResponse.Gate)
	}
	for _, want := range []string{
		"FROM request_facts",
		"app_id = '" + app.ID + "'",
		"JSONExtractString(summary_json, 'release_id') = '" + releaseResponse.Release.ID + "'",
		"quantileTDigestIf(0.99)(toFloat64(duration_ms), NOT (JSONExtractBool(summary_json, 'sse') OR JSONExtractBool(summary_json, 'stream') OR JSONExtractBool(summary_json, 'streaming'))) AS p99_duration_ms",
		"FORMAT JSONEachRow",
	} {
		if !strings.Contains(clickHouseQuery, want) {
			t.Fatalf("expected ClickHouse query to contain %q, got %q", want, clickHouseQuery)
		}
	}
	if strings.Contains(clickHouseQuery, "JSONExtractString(summary_json, 'release_role')") {
		t.Fatalf("expected release gate query to avoid role-only filtering, got %q", clickHouseQuery)
	}
}

func TestAppReleaseGateFailsDefaultWhenCandidateHasNoObservedRequests(t *testing.T) {
	t.Parallel()

	_, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	candidateUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(candidateUpstream.Close)

	clickHouse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"request_count":0,"error_5xx_count":0,"edge_upstream_error_count":0,"p95_ttfb_ms":0,"p99_duration_ms":0}` + "\n"))
	}))
	t.Cleanup(clickHouse.Close)
	server.observabilityConfig = observability.Config{
		Enabled:       true,
		ClickHouseDSN: clickHouse.URL + "?database=fugue_observability",
	}.Normalize()

	createCandidate := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases", apiKey, appReleaseCreateRequest{
		Role:        model.AppReleaseRoleCandidate,
		UpstreamURL: candidateUpstream.URL,
		Status:      model.AppReleaseStatusReady,
	})
	if createCandidate.Code != http.StatusCreated {
		t.Fatalf("expected create release status 201, got %d body=%s", createCandidate.Code, createCandidate.Body.String())
	}
	var releaseResponse appReleaseResponse
	mustDecodeJSON(t, createCandidate, &releaseResponse)

	gateRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases/"+releaseResponse.Release.ID+"/gate/evaluate", apiKey, appReleaseGateRequest{
		Policy: &model.AppReleaseGatePolicy{WindowSeconds: 60},
	})
	if gateRecorder.Code != http.StatusOK {
		t.Fatalf("expected gate status 200, got %d body=%s", gateRecorder.Code, gateRecorder.Body.String())
	}
	var gateResponse appReleaseGateResponse
	mustDecodeJSON(t, gateRecorder, &gateResponse)
	if gateResponse.Policy.MinCandidateRequests != 1 {
		t.Fatalf("expected the default minimum of one candidate request, got %+v", gateResponse.Policy)
	}
	if gateResponse.Gate.Status != model.AppReleaseGateStatusFail {
		t.Fatalf("expected gate fail with zero observed requests, got %+v", gateResponse.Gate)
	}
	if len(gateResponse.Gate.Failures) == 0 || !strings.Contains(gateResponse.Gate.Failures[0], "below minimum") {
		t.Fatalf("expected below-minimum failure, got %+v", gateResponse.Gate.Failures)
	}
}
