package api

import (
	"context"
	"errors"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/operationqueue/queuetest"
	releasevalues "fugue/internal/releaseflow/contract"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestPromotedTargetNeedsVersionBoundEdgeEvidence(t *testing.T) {
	st, s, key, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	mustJSONRequest(t, s, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", key, appTrafficPatchRequest{}, http.StatusOK)
	ctx := context.Background()
	op, err := st.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec})
	mustNoErr(t, err)
	op, ok, err := queuetest.Start(st.OperationQueue(), op)
	testkit.Requiref(t, !(err != nil || !ok), "claim release operation: %v", err)
	r, err := st.CreateAppRelease(model.AppRelease{TenantID: app.TenantID, AppID: app.ID, Role: model.AppReleaseRoleCandidate, Status: model.AppReleaseStatusCreating, RuntimeID: model.DefaultManagedRuntimeID, DeploymentName: "candidate", ServiceName: "candidate", ResolvedImageRef: app.Spec.Image})
	mustNoErr(t, err)
	r, err = st.BindAppReleaseWorkload(ctx, r, model.AppReleaseWorkload{OperationID: op.ID, Namespace: "test", DeploymentName: r.DeploymentName, DeploymentUID: "deployment-uid", DeploymentGeneration: 1, ServiceName: r.ServiceName, ServiceUID: "service-uid", ReleaseKey: "test-release-key", RuntimeID: r.RuntimeID, ImageRef: r.ResolvedImageRef})
	mustNoErr(t, err)
	r.Status = model.AppReleaseStatusReady
	testkit.NoErr(t, testkit.Err(st.UpdateAppRelease(r)))
	at := time.Now().UTC().Add(-time.Second)
	testkit.NoErr(t, testkit.Err(st.PromoteAppRelease(ctx, releasevalues.Promotion{AppID: app.ID, TenantID: app.TenantID, ReleaseID: r.ID, Weight: 100, At: at})))
	policy, err := st.GetAppTrafficPolicy(app.TenantID, false, app.ID)
	mustNoErr(t, err)
	raw, err := st.GetAppRelease(app.TenantID, false, r.ID)
	testkit.Requiref(t, !(err != nil || raw.Status != model.AppReleaseStatusServing), "legacy Controller lifecycle changed: %v %v", raw.Status, err)
	check := func(wantVerified bool) {
		t.Helper()
		var detail struct {
			App model.App `json:"app"`
		}
		mustDecodeJSON(t, mustJSONRequest(t, s, http.MethodGet, "/v1/apps/"+app.ID, key, nil, http.StatusOK), &detail)
		x := detail.App.ReleaseExplanation
		if x == nil || x.StableReleaseID != r.ID || x.RevisionOperationID != op.ID || (x.EdgeVerifiedAt != nil) != wantVerified || x.RequestEvidence != "unknown" {
			t.Fatalf("app detail disagrees with release and policy evidence: %+v", x)
		}
		for _, path := range []string{"releases", "traffic"} {
			res := mustJSONRequest(t, s, http.MethodGet, "/v1/apps/"+app.ID+"/"+path, key, nil, http.StatusOK)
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
			testkit.Requiref(t, found, "missing release in %s response", path)
		}
	}
	check(false)
	attempt := testkit.Must(st.CreateReleaseAttempt(model.ReleaseAttempt{TenantID: app.TenantID, AppID: app.ID, TriggerType: "manual", SourceOperationID: op.ID}))(t)
	record := func(releaseID string, revision time.Time) {
		t.Helper()
		testkit.NoErr(t, testkit.Err(st.RecordReleaseStep(model.ReleaseStep{TenantID: app.TenantID, ReleaseAttemptID: attempt.ID, OperationID: op.ID, Type: model.ReleaseStepTypeHealthCheck, Status: model.ReleaseStepStatusCompleted, Payload: map[string]any{"phase": "edge_bundle_wait", "app_release_id": releaseID, "verified_traffic_policy_updated_at": revision.UTC().Format(time.RFC3339Nano)}})))
	}
	record("unrelated-release", policy.UpdatedAt)
	record(r.ID, policy.UpdatedAt.Add(-time.Second))
	check(false)
	record(r.ID, policy.UpdatedAt)
	check(true)
}

func TestRetiredAppReleaseCannotChangeServingTraffic(t *testing.T) {
	_, s, key, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	get := mustJSONRequest(t, s, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", key, appTrafficPatchRequest{}, http.StatusOK)
	var before appTrafficResponse
	mustDecodeJSON(t, get, &before)
	policy, err := s.store.GetAppTrafficPolicy(app.TenantID, false, app.ID)
	testkit.Require(t, !(err != nil || policy.StableReleaseID != before.Traffic.StableReleaseID), "initial stable policy was not persisted", err)
	stable, err := s.store.GetAppRelease(app.TenantID, false, before.Traffic.StableReleaseID)
	mustNoErr(t, err)
	imported := performJSONRequest(t, s, http.MethodPost, "/v1/apps/"+app.ID+"/releases", key, appReleaseCreateRequest{Role: model.AppReleaseRoleRetired, Status: model.AppReleaseStatusRetired, UpstreamURL: "http://retired.example.test"})
	mustStatus(t, imported, http.StatusCreated)
	var importedResponse appReleaseResponse
	mustDecodeJSON(t, imported, &importedResponse)
	id := importedResponse.Release.ID
	for _, weight := range []int{50, 100} {
		mustJSONRequest(t, s, http.MethodPost, "/v1/apps/"+app.ID+"/releases/"+id+"/promote", key, appReleasePromoteRequest{CandidateWeight: &weight}, http.StatusConflict)
	}
	mustJSONRequest(t, s, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", key, appTrafficPatchRequest{StableReleaseID: id}, http.StatusConflict)
	after, err := s.store.GetAppTrafficPolicy(app.TenantID, false, app.ID)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(policy, after)), "rejected retirement changed policy", err)
	afterStable, err := s.store.GetAppRelease(app.TenantID, false, stable.ID)
	testkit.Require(t, !(err != nil || !reflect.DeepEqual(stable, afterStable)), "rejected promotion changed current stable", err)
}

func TestPromotionAuditUsesCommittedSelection(t *testing.T) {
	db, server, key, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	path := "/v1/apps/" + app.ID + "/releases"
	created := mustJSONRequest(t, server, http.MethodPost, path, key, appReleaseCreateRequest{Role: model.AppReleaseRoleCandidate, UpstreamURL: "http://candidate.internal", Status: model.AppReleaseStatusReady}, http.StatusCreated)
	var candidate appReleaseResponse
	mustDecodeJSON(t, created, &candidate)
	promote := path + "/" + candidate.Release.ID + "/promote"
	invalid := 101
	mustJSONRequest(t, server, http.MethodPost, promote, key, appReleasePromoteRequest{CandidateWeight: &invalid}, http.StatusBadRequest)
	for _, weight := range []int{15, 100, 25} {
		mustJSONRequest(t, server, http.MethodPost, promote, key, appReleasePromoteRequest{CandidateWeight: &weight}, http.StatusOK)
	}
	seen := map[string]string{}
	for _, event := range testkit.Must(db.ListAuditEvents(app.TenantID, false, 100))(t) {
		if event.Action == "app.release.promote" && event.TargetID == candidate.Release.ID {
			seen[event.Metadata["requested_weight"]] = event.Metadata["weight"]
		}
	}
	want := map[string]string{"15": "15", "100": "100", "25": "100"}
	if !reflect.DeepEqual(seen, want) {
		t.Fatalf("audited requested and selected weights %v, want %v", seen, want)
	}
}

func TestAppReleaseTrafficAPI(t *testing.T) {
	t.Parallel()
	db, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	path := "/v1/apps/" + app.ID + "/"
	assertEmpty := func() {
		t.Helper()
		releases := testkit.Must(db.ListAppReleases(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID, IncludeRetired: true}))(t)
		if len(releases) != 0 {
			t.Fatal("unexpected release initialization")
		}
		if _, err := db.GetAppTrafficPolicy(app.TenantID, false, app.ID); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("unexpected policy, err=%v", err)
		}
	}
	assertEmpty()
	for range 2 {
		mustJSONRequest(t, server, http.MethodGet, path+"releases", apiKey, nil, http.StatusOK)
		var view appTrafficView
		mustDecodeJSON(t, mustJSONRequest(t, server, http.MethodGet, path+"traffic", apiKey, nil, http.StatusOK), &view)
		if view.State != "uninitialized" || view.Traffic != nil || len(view.Releases) != 0 || view.AppID != app.ID {
			t.Fatalf("invented traffic: %+v", view)
		}
		assertEmpty()
	}
	mustJSONRequest(t, server, http.MethodPatch, path+"traffic", apiKey, appTrafficPatchRequest{CandidateReleaseID: "missing"}, http.StatusBadRequest)
	assertEmpty()
	var trafficResponse appTrafficResponse
	createCandidate := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases", apiKey, appReleaseCreateRequest{Role: model.AppReleaseRoleCandidate, UpstreamURL: "http://candidate.internal", Status: model.AppReleaseStatusReady})
	mustStatus(t, createCandidate, http.StatusCreated)
	var releaseResponse appReleaseResponse
	mustDecodeJSON(t, createCandidate, &releaseResponse)
	stableWeight := 90
	candidateWeight := 10
	patchTraffic := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", apiKey, appTrafficPatchRequest{Mode: model.AppTrafficModeCanary, CandidateReleaseID: releaseResponse.Release.ID, StableWeight: &stableWeight, CandidateWeight: &candidateWeight})
	mustStatus(t, patchTraffic, http.StatusOK)
	mustDecodeJSON(t, patchTraffic, &trafficResponse)
	testkit.Requiref(t, !(trafficResponse.Traffic.StableWeight != 90 || trafficResponse.Traffic.CandidateWeight != 10), "unexpected patched traffic: %+v", trafficResponse.Traffic)
	policyBefore := testkit.Must(db.GetAppTrafficPolicy(app.TenantID, false, app.ID))(t)
	before := testkit.Must(db.ListAppReleases(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID, IncludeRetired: true}))(t)
	var view appTrafficView
	mustDecodeJSON(t, mustJSONRequest(t, server, http.MethodGet, path+"traffic", apiKey, nil, http.StatusOK), &view)
	after := testkit.Must(db.ListAppReleases(model.AppReleaseFilter{TenantID: app.TenantID, AppID: app.ID, IncludeRetired: true}))(t)
	current := testkit.Must(db.GetAppTrafficPolicy(app.TenantID, false, app.ID))(t)
	if len(before) != 2 || policyBefore.StableReleaseID == "" {
		t.Fatalf("first PATCH did not initialize a stable release alongside the candidate: %+v", before)
	}
	if !reflect.DeepEqual(before, after) || current != policyBefore {
		t.Fatal("GET changed persisted releases or traffic policy")
	}
	if view.State != "configured" || view.Traffic == nil {
		t.Fatalf("GET did not report configured traffic: %+v", view)
	}
	// PostgreSQL can return time.Local while JSON decodes a Z timestamp as
	// time.UTC. Compare every policy field, including the exact instants.
	utc := func(policy model.AppTrafficPolicy) model.AppTrafficPolicy {
		policy.CreatedAt = policy.CreatedAt.UTC()
		policy.UpdatedAt = policy.UpdatedAt.UTC()
		return policy
	}
	if utc(*view.Traffic) != utc(current) || utc(trafficResponse.Traffic) != utc(current) {
		t.Fatalf("traffic selection differs: stored=%+v PATCH=%+v GET=%+v", current, trafficResponse.Traffic, *view.Traffic)
	}

	testkit.Requiref(t, trafficResponse.Traffic.CandidateReleaseID == releaseResponse.Release.ID, "expected candidate release %q, got %+v", releaseResponse.Release.ID, trafficResponse.Traffic)
}

func TestAppTrafficPatchPreservesVersionForIdenticalIntent(t *testing.T) {
	t.Parallel()
	_, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	response := mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", apiKey, appTrafficPatchRequest{}, http.StatusOK)
	var before appTrafficResponse
	mustDecodeJSON(t, response, &before)
	response = mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", apiKey, appTrafficPatchRequest{}, http.StatusOK)
	var after appTrafficResponse
	mustDecodeJSON(t, response, &after)
	testkit.Require(t, reflect.DeepEqual(after.Traffic, before.Traffic), "identical traffic PATCH restarted retirement grace")
	response = mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/traffic", apiKey, appTrafficPatchRequest{StickyHeader: "X-Release"}, http.StatusOK)
	mustDecodeJSON(t, response, &after)
	testkit.Require(t, !(after.Traffic.StickyHeader != "X-Release" || !after.Traffic.UpdatedAt.After(before.Traffic.UpdatedAt)), "real traffic PATCH did not advance routing version")
}

func TestAppReleaseGateMetricsUseReleaseID(t *testing.T) {
	t.Parallel()
	_, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	candidateUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Requiref(t, r.URL.Path == "/v1/health", "expected candidate health probe, got %q", r.URL.Path)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	t.Cleanup(candidateUpstream.Close)
	var clickHouseQuery string
	clickHouse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		clickHouseQuery = r.URL.Query().Get("query")
		_, _ = w.Write([]byte(`{"request_count":12,"error_5xx_count":0,"edge_upstream_error_count":0,"p95_ttfb_ms":91,"p99_duration_ms":142}` + "\n"))
	}))
	t.Cleanup(clickHouse.Close)
	server.observabilityConfig = observability.Config{Enabled: true, ClickHouseDSN: clickHouse.URL + "?database=fugue_observability"}.Normalize()
	createCandidate := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases", apiKey, appReleaseCreateRequest{Role: model.AppReleaseRoleCandidate, UpstreamURL: candidateUpstream.URL, Status: model.AppReleaseStatusReady})
	mustStatus(t, createCandidate, http.StatusCreated)
	var releaseResponse appReleaseResponse
	mustDecodeJSON(t, createCandidate, &releaseResponse)
	gateRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases/"+releaseResponse.Release.ID+"/gate/evaluate", apiKey, appReleaseGateRequest{Policy: &model.AppReleaseGatePolicy{WindowSeconds: 60, MinCandidateRequests: 5}})
	mustStatus(t, gateRecorder, http.StatusOK)
	var gateResponse appReleaseGateResponse
	mustDecodeJSON(t, gateRecorder, &gateResponse)
	testkit.Requiref(t, gateResponse.Gate.Status == model.AppReleaseGateStatusPass, "expected gate pass, got %+v", gateResponse.Gate)
	testkit.ContainsAll(t, clickHouseQuery, "FROM request_facts", "app_id = '"+app.ID+"'", "JSONExtractString(summary_json, 'release_id') = '"+releaseResponse.Release.ID+"'", "quantileTDigestIf(0.99)(toFloat64(duration_ms), NOT (JSONExtractBool(summary_json, 'sse') OR JSONExtractBool(summary_json, 'stream') OR JSONExtractBool(summary_json, 'streaming'))) AS p99_duration_ms", "FORMAT JSONEachRow")
	testkit.Requiref(t, !strings.Contains(clickHouseQuery, "JSONExtractString(summary_json, 'release_role')"), "expected release gate query to avoid role-only filtering, got %q", clickHouseQuery)
}

func TestAppReleaseGateFailsDefaultWhenCandidateHasNoObservedRequests(t *testing.T) {
	t.Parallel()
	_, server, apiKey, _, _, app, _, _, _, _ := setupAppImagesTestServer(t)
	candidateUpstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(`{"ok":true}`)) }))
	t.Cleanup(candidateUpstream.Close)
	clickHouse := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"request_count":0,"error_5xx_count":0,"edge_upstream_error_count":0,"p95_ttfb_ms":0,"p99_duration_ms":0}` + "\n"))
	}))
	t.Cleanup(clickHouse.Close)
	server.observabilityConfig = observability.Config{Enabled: true, ClickHouseDSN: clickHouse.URL + "?database=fugue_observability"}.Normalize()
	createCandidate := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases", apiKey, appReleaseCreateRequest{Role: model.AppReleaseRoleCandidate, UpstreamURL: candidateUpstream.URL, Status: model.AppReleaseStatusReady})
	mustStatus(t, createCandidate, http.StatusCreated)
	var releaseResponse appReleaseResponse
	mustDecodeJSON(t, createCandidate, &releaseResponse)
	gateRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/releases/"+releaseResponse.Release.ID+"/gate/evaluate", apiKey, appReleaseGateRequest{Policy: &model.AppReleaseGatePolicy{WindowSeconds: 60}})
	mustStatus(t, gateRecorder, http.StatusOK)
	var gateResponse appReleaseGateResponse
	mustDecodeJSON(t, gateRecorder, &gateResponse)
	testkit.Requiref(t, gateResponse.Policy.MinCandidateRequests == 1, "expected the default minimum of one candidate request, got %+v", gateResponse.Policy)
	testkit.Requiref(t, gateResponse.Gate.Status == model.AppReleaseGateStatusFail, "expected gate fail with zero observed requests, got %+v", gateResponse.Gate)
	testkit.Requiref(t, !(len(gateResponse.Gate.Failures) == 0 || !strings.Contains(gateResponse.Gate.Failures[0], "below minimum")), "expected below-minimum failure, got %+v", gateResponse.Gate.Failures)
}
