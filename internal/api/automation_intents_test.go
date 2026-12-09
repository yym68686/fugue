package api

import (
	"errors"
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestAutomationReplayCreatesOnlyAppendOnlyObserveIntent(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
	appBefore, err := fixture.store.GetApp(fixture.app.ID)
	mustNoErr(t, err)
	operationsBefore, err := fixture.store.ListOperations(fixture.app.TenantID, false)
	mustNoErr(t, err)

	createRequest := automationCreateRequest(fixture.app)
	createRequest.Mode = model.GatePolicyModeShadow
	create := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/automations",
		fixture.writeKey,
		createRequest,
	)
	mustStatus(t, create, http.StatusCreated)
	var policyResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &policyResponse)
	policy := policyResponse.Policy

	now := time.Now().UTC().Truncate(time.Second)
	replayRequest := model.EvaluateAutomationPolicyRequest{
		PolicyID:           policy.ID,
		ExpectedGeneration: policy.Generation,
		RuleID:             policy.Rules[0].ID,
		WindowStartedAt:    now.Add(-2 * time.Minute),
		WindowEndedAt:      now,
		RequestOutcomes: []model.AutomationRequestOutcomeAggregate{
			{StatusCode: 503, Count: 2, FailureDomain: "edge-us"},
			{StatusCode: 504, Count: 1, FailureDomain: "edge-us"},
			{StatusCode: 200, Count: 5, FailureDomain: "edge-us"},
		},
	}
	evaluate := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/admin/automation-evaluations",
		fixture.platformAdminKey,
		replayRequest,
	)
	mustStatus(t, evaluate, http.StatusOK)
	var response model.AutomationEvaluationResponse
	mustDecodeJSON(t, evaluate, &response)
	testkit.Requiref(t, !(!response.Decision.Matched ||
		!response.Decision.WouldAction ||
		response.Decision.ProductionMutationAllowed ||
		response.Decision.MatchingSamples != 3 ||
		!response.IntentCreated ||
		response.Intent == nil), "unexpected replay decision: %+v", response)
	intent := *response.Intent
	testkit.Requiref(t, !(intent.PolicyID != policy.ID ||
		intent.PolicyGeneration != policy.Generation ||
		intent.Scope.ID != fixture.app.ID ||
		intent.Source != model.AutomationIntentSourceAdminReplay ||
		intent.Status != model.AutomationIntentStatusObserved ||
		intent.Mode != model.GatePolicyModeShadow ||
		intent.Evidence.Trusted ||
		intent.ProductionMutationAllowed ||
		intent.Decision.ProductionMutationAllowed ||
		intent.RuleSnapshot.Safety.ActionContractID != "app.restart" ||
		intent.IdempotencyKey == "" ||
		intent.RollbackTarget == ""), "observe-only boundary was not preserved: %+v", intent)
	if _, _, err := fixture.server.prepareAutomationActionDispatch(intent, "admin_replay"); err == nil {
		t.Fatal("untrusted admin replay prepared an action dispatch")
	}
	if _, err := fixture.server.store.GetAutomationActionDispatchByIntent(intent.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("admin replay dispatch lookup error=%v, want not found", err)
	}

	repeated := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/admin/automation-evaluations",
		fixture.platformAdminKey,
		replayRequest,
	)
	mustStatus(t, repeated, http.StatusOK)
	var repeatedResponse model.AutomationEvaluationResponse
	mustDecodeJSON(t, repeated, &repeatedResponse)
	testkit.Requiref(t, !(repeatedResponse.IntentCreated ||
		repeatedResponse.Intent == nil ||
		repeatedResponse.Intent.ID != intent.ID), "identical replay was not idempotent: %+v", repeatedResponse)

	list := performJSONRequest(
		t,
		fixture.server,
		http.MethodGet,
		"/v1/automation-intents?policy_id="+policy.ID+"&app_id="+fixture.app.ID,
		fixture.readKey,
		nil,
	)
	mustStatus(t, list, http.StatusOK)
	var listResponse model.AutomationActionIntentListResponse
	mustDecodeJSON(t, list, &listResponse)
	testkit.Requiref(t, !(len(listResponse.Intents) != 1 || listResponse.Intents[0].ID != intent.ID), "unexpected intent list: %+v", listResponse.Intents)
	show := performJSONRequest(
		t,
		fixture.server,
		http.MethodGet,
		"/v1/automation-intents/"+intent.ID,
		fixture.readKey,
		nil,
	)
	mustStatus(t, show, http.StatusOK)

	otherList := mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automation-intents", fixture.otherReadKey, nil, http.StatusOK)
	var otherListResponse model.AutomationActionIntentListResponse
	mustDecodeJSON(t, otherList, &otherListResponse)
	testkit.Requiref(t, len(otherListResponse.Intents) == 0, "intent leaked across tenants: %+v", otherListResponse.Intents)
	otherShow := performJSONRequest(
		t,
		fixture.server,
		http.MethodGet,
		"/v1/automation-intents/"+intent.ID,
		fixture.otherReadKey,
		nil,
	)
	mustStatus(t, otherShow, http.StatusNotFound)

	remove := performJSONRequest(
		t,
		fixture.server,
		http.MethodDelete,
		"/v1/automations/"+policy.ID+"?expected_generation=1",
		fixture.writeKey,
		nil,
	)
	mustStatus(t, remove, http.StatusOK)
	historical := performJSONRequest(
		t,
		fixture.server,
		http.MethodGet,
		"/v1/automation-intents/"+intent.ID,
		fixture.readKey,
		nil,
	)
	mustStatus(t, historical, http.StatusOK)

	appAfter, err := fixture.store.GetApp(fixture.app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, !(!reflect.DeepEqual(appAfter.Spec, appBefore.Spec) ||
		!reflect.DeepEqual(appAfter.Status, appBefore.Status)), "observe-only replay mutated app: before=%+v after=%+v", appBefore, appAfter)
	operationsAfter, err := fixture.store.ListOperations(fixture.app.TenantID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(operationsAfter) == len(operationsBefore), "observe-only replay created an operation: before=%d after=%d", len(operationsBefore), len(operationsAfter))

	events, err := fixture.store.ListAuditEvents(fixture.app.TenantID, false, 100)
	mustNoErr(t, err)
	replayAudits := 0
	for _, event := range events {
		if event.TargetType != "automation_policy" || event.TargetID != policy.ID {
			continue
		}
		if event.Action == "automation.policy.evaluate_replay" {
			replayAudits++
			testkit.Requiref(t, !(event.Metadata["production_mutation_allowed"] != "false" ||
				event.Metadata["intent_id"] != intent.ID ||
				event.Metadata["evidence_hash"] != intent.EvidenceHash), "incomplete replay audit: %+v", event)
		}
		testkit.Requiref(t, !(strings.Contains(event.Action, "execute") || strings.Contains(event.Action, "restart")), "replay emitted an execution audit: %+v", event)
	}
	testkit.Requiref(t, replayAudits == 2, "replay audit count=%d, want 2", replayAudits)
}

func TestAutomationReplayFailsClosedForDisabledStaleUnauthorizedAndMalformedRequests(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
	create := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/automations",
		fixture.writeKey,
		automationCreateRequest(fixture.app),
	)
	mustStatus(t, create, http.StatusCreated)
	var policyResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &policyResponse)
	policy := policyResponse.Policy
	now := time.Now().UTC().Truncate(time.Second)
	valid := model.EvaluateAutomationPolicyRequest{
		PolicyID:           policy.ID,
		ExpectedGeneration: policy.Generation,
		RuleID:             policy.Rules[0].ID,
		WindowStartedAt:    now.Add(-2 * time.Minute),
		WindowEndedAt:      now,
		RequestOutcomes: []model.AutomationRequestOutcomeAggregate{{
			StatusCode:    503,
			Count:         3,
			FailureDomain: "edge-us",
		}},
	}

	disabled := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/admin/automation-evaluations",
		fixture.platformAdminKey,
		valid,
	)
	mustStatus(t, disabled, http.StatusOK)
	var disabledResponse model.AutomationEvaluationResponse
	mustDecodeJSON(t, disabled, &disabledResponse)
	testkit.Requiref(t, !(disabledResponse.Decision.Matched ||
		disabledResponse.Decision.WouldAction ||
		disabledResponse.Intent != nil ||
		disabledResponse.IntentCreated ||
		!reflect.DeepEqual(disabledResponse.Decision.ReasonCodes, []string{"policy.disabled"})), "disabled policy escaped observe boundary: %+v", disabledResponse)

	stale := valid
	stale.ExpectedGeneration++
	assertAutomationReplayStatus(t, fixture, fixture.platformAdminKey, stale, http.StatusConflict)
	assertAutomationReplayStatus(t, fixture, fixture.writeKey, valid, http.StatusForbidden)

	future := valid
	future.WindowEndedAt = now.Add(time.Minute)
	assertAutomationReplayStatus(t, fixture, fixture.platformAdminKey, future, http.StatusBadRequest)

	negative := valid
	negative.RequestOutcomes = []model.AutomationRequestOutcomeAggregate{{
		StatusCode:    503,
		Count:         -1,
		FailureDomain: "edge-us",
	}}
	assertAutomationReplayStatus(t, fixture, fixture.platformAdminKey, negative, http.StatusBadRequest)

	mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automation-intents", fixture.noScopeKey, nil, http.StatusForbidden)
	mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automation-intents?limit=0", fixture.readKey, nil, http.StatusBadRequest)
}

func assertAutomationReplayStatus(
	t *testing.T,
	fixture automationAPIFixture,
	key string,
	request model.EvaluateAutomationPolicyRequest,
	want int,
) {
	t.Helper()
	recorder := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/admin/automation-evaluations",
		key,
		request,
	)
	testkit.Requiref(t, recorder.Code == want, "automation replay: status=%d want=%d body=%s", recorder.Code, want, recorder.Body.String())
}
