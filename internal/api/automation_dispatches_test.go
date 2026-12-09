package api

import (
	"context"
	"net/http"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/testkit"
)

func TestAutomationActionDispatchPreservesUserPolicyModeCeiling(t *testing.T) {
	t.Setenv("FUGUE_AUTONOMY_KILL_SWITCH", "false")
	t.Setenv("FUGUE_AUTOMATION_APP_RESTART_ENABLED", "true")
	t.Setenv("FUGUE_AUTOMATION_APP_RESTART_KILL_SWITCH", "false")
	t.Setenv("FUGUE_GATE_AUTOMATION_APP_RESTART_MODE", "")

	fixture := setupAutomationAPITestServer(t)
	createRequest := automationCreateRequest(fixture.app)
	createRequest.Mode = model.GatePolicyModeShadow
	create := mustJSONRequest(t, fixture.server, http.MethodPost, "/v1/automations", fixture.writeKey, createRequest, http.StatusCreated)
	var policyResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &policyResponse)

	promote := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/admin/gates/automation.app-restart/promote",
		fixture.platformAdminKey,
		model.GatePolicyPromoteRequest{
			Mode:   model.GatePolicyModeEnforced,
			Reason: "verify user policy mode ceiling",
		},
	)
	mustStatus(t, promote, http.StatusOK)
	var promotion model.GatePolicyPromotionResponse
	mustDecodeJSON(t, promote, &promotion)
	verifyPlatformArtifactReleaseAPI(t, fixture.server, fixture.platformAdminKey, promotion.Release, true)
	gatePolicy, ok := gatePolicyByID(fixture.server.gatePolicyRegistry(), "automation.app-restart")
	testkit.Requiref(t, !(!ok || gatePolicy.Mode != model.GatePolicyModeEnforced), "app restart gate was not promoted: %+v found=%t", gatePolicy, ok)

	fixture.server.automationShadowLoopConfig = AutomationShadowLoopConfig{
		Enabled:  true,
		Interval: 30 * time.Second,
	}
	fixture.server.observabilityConfig = observability.Config{
		Enabled:       true,
		ClickHouseDSN: "http://clickhouse.example.test",
	}.Normalize()
	fixture.server.automationRequestOutcomeQuery = func(
		_ context.Context,
		_ string,
		_ []int,
		startedAt time.Time,
		endedAt time.Time,
	) ([]model.AutomationRequestOutcomeAggregate, string, error) {
		return []model.AutomationRequestOutcomeAggregate{
			{StatusCode: 503, Count: 2, FailureDomain: "edge:edge-us"},
			{StatusCode: 504, Count: 1, FailureDomain: "edge:edge-us"},
		}, "edge", nil
	}
	now := time.Now().UTC().Truncate(time.Second)
	if _, _, err := fixture.server.runAutomationShadowLoopOnce(
		context.Background(),
		now,
		automationShadowLoopCursor{},
	); err != nil {
		t.Fatalf("run shadow loop: %v", err)
	}
	intents, err := fixture.server.store.ListAutomationActionIntents(
		automationIntentFilterForTest(policyResponse.Policy, fixture.app),
	)
	testkit.Requiref(t, !(err != nil || len(intents) != 1), "list generated intents: count=%d err=%v", len(intents), err)
	intent := intents[0]
	testkit.Requiref(t, intent.Mode == model.GatePolicyModeShadow, "intent mode=%q, want immutable shadow policy mode", intent.Mode)
	dispatch, err := fixture.server.store.GetAutomationActionDispatchByIntent(intent.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(dispatch.SafetyDecision.EffectiveMode != model.GatePolicyModeShadow ||
		dispatch.SafetyDecision.ProductionMutationAllowed ||
		dispatch.Status != model.AutomationActionDispatchStatusHeld), "platform promotion elevated user policy intent: %+v", dispatch)
}

func TestAutomationActionDispatchReadEndpointsRespectBoundary(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
	createRequest := automationCreateRequest(fixture.app)
	createRequest.Mode = model.GatePolicyModeShadow
	create := mustJSONRequest(t, fixture.server, http.MethodPost, "/v1/automations", fixture.writeKey, createRequest, http.StatusCreated)
	var policyResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &policyResponse)

	fixture.server.automationShadowLoopConfig = AutomationShadowLoopConfig{
		Enabled:  true,
		Interval: 30 * time.Second,
	}
	fixture.server.observabilityConfig = observability.Config{
		Enabled:       true,
		ClickHouseDSN: "http://clickhouse.example.test",
	}.Normalize()
	fixture.server.automationRequestOutcomeQuery = func(
		_ context.Context,
		_ string,
		_ []int,
		startedAt time.Time,
		endedAt time.Time,
	) ([]model.AutomationRequestOutcomeAggregate, string, error) {
		return []model.AutomationRequestOutcomeAggregate{
			{StatusCode: 503, Count: 2, FailureDomain: "edge:edge-us"},
			{StatusCode: 504, Count: 1, FailureDomain: "edge:edge-us"},
		}, "edge", nil
	}
	now := time.Now().UTC().Truncate(time.Second).Add(987654321 * time.Nanosecond)
	if _, _, err := fixture.server.runAutomationShadowLoopOnce(
		context.Background(),
		now,
		automationShadowLoopCursor{},
	); err != nil {
		t.Fatalf("run shadow loop: %v", err)
	}
	intents, err := fixture.server.store.ListAutomationActionIntents(automationIntentFilterForTest(policyResponse.Policy, fixture.app))
	testkit.Requiref(t, !(err != nil || len(intents) != 1), "list generated intents: count=%d err=%v", len(intents), err)
	intent := intents[0]
	dispatch, err := fixture.server.store.GetAutomationActionDispatchByIntent(intent.ID)
	mustNoErr(t, err)

	list := performJSONRequest(t, fixture.server, http.MethodGet,
		"/v1/automation-dispatches?app_id="+fixture.app.ID,
		fixture.readKey, nil)
	mustStatus(t, list, http.StatusOK)
	var listResponse model.AutomationActionDispatchListResponse
	mustDecodeJSON(t, list, &listResponse)
	testkit.Requiref(t, !(len(listResponse.Dispatches) != 1 || listResponse.Dispatches[0].ID != dispatch.ID ||
		listResponse.Dispatches[0].Status != model.AutomationActionDispatchStatusHeld), "unexpected dispatch list: %+v", listResponse.Dispatches)

	show := performJSONRequest(t, fixture.server, http.MethodGet,
		"/v1/automation-dispatches/"+dispatch.ID,
		fixture.readKey, nil)
	mustStatus(t, show, http.StatusOK)
	var showResponse model.AutomationActionDispatchResponse
	mustDecodeJSON(t, show, &showResponse)
	testkit.Requiref(t, !(showResponse.Dispatch.ID != dispatch.ID || showResponse.Dispatch.IntentID != intent.ID), "unexpected dispatch detail: %+v", showResponse.Dispatch)

	otherList := mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automation-dispatches", fixture.otherReadKey, nil, http.StatusOK)
	var otherListResponse model.AutomationActionDispatchListResponse
	mustDecodeJSON(t, otherList, &otherListResponse)
	testkit.Requiref(t, len(otherListResponse.Dispatches) == 0, "dispatch leaked across tenants: %+v", otherListResponse.Dispatches)
	otherShow := performJSONRequest(t, fixture.server, http.MethodGet,
		"/v1/automation-dispatches/"+dispatch.ID,
		fixture.otherReadKey, nil)
	mustStatus(t, otherShow, http.StatusNotFound)

	for _, test := range []struct {
		name   string
		target string
		key    string
		status int
	}{
		{name: "missing scope", target: "/v1/automation-dispatches", key: fixture.noScopeKey, status: http.StatusForbidden},
		{name: "invalid status", target: "/v1/automation-dispatches?status=bogus", key: fixture.readKey, status: http.StatusBadRequest},
		{name: "invalid limit", target: "/v1/automation-dispatches?limit=0", key: fixture.readKey, status: http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			response := performJSONRequest(t, fixture.server, http.MethodGet, test.target, test.key, nil)
			if response.Code != test.status {
				t.Fatalf("%s: status=%d body=%s", test.name, response.Code, response.Body.String())
			}
		})
	}
}
