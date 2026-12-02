package api

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"fugue/internal/automationshadow"
	"fugue/internal/model"
	"fugue/internal/observability"
	"fugue/internal/store"
)

func TestAutomationShadowLoopCatchesUpPastExpiredWindows(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
	createRequest := automationCreateRequest(fixture.app)
	createRequest.Mode = model.GatePolicyModeShadow
	create := performJSONRequest(t, fixture.server, http.MethodPost, "/v1/automations", fixture.writeKey, createRequest)
	if create.Code != http.StatusCreated {
		t.Fatalf("create shadow policy: status=%d", create.Code)
	}
	var response model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &response)
	policy := response.Policy
	fixture.server.automationShadowLoopConfig = AutomationShadowLoopConfig{Enabled: true}
	fixture.server.observabilityConfig = observability.Config{
		Enabled: true, ClickHouseDSN: "http://clickhouse.example.test",
	}.Normalize()
	fixture.server.automationRequestOutcomeQuery = func(
		context.Context, string, []int, time.Time, time.Time,
	) ([]model.AutomationRequestOutcomeAggregate, string, error) {
		return []model.AutomationRequestOutcomeAggregate{{StatusCode: 503, Count: 3, FailureDomain: "app:test"}}, "app", nil
	}

	window := 2 * time.Minute
	now := time.Now().UTC()
	latest := now.Add(-automationShadowLoopSettleDelay).Truncate(window)
	key := strings.Join([]string{policy.ID, strconv.FormatInt(policy.Generation, 10), policy.Rules[0].ID}, "\n")
	cursor := automationShadowLoopCursor{key: latest.Add(-8 * window)}
	summary, _, err := fixture.server.runAutomationShadowLoopOnce(t.Context(), now, cursor)
	if err != nil || summary.Evaluations != 8 || summary.CatchupWindowsSkipped == 0 || summary.DispatchesCreated == 0 || !cursor[key].Equal(latest) {
		t.Fatalf("expired windows prevented catch-up: summary=%+v cursor=%v err=%v", summary, cursor, err)
	}
}

func TestAutomationShadowLoopCreatesOneTrustedIntentAcrossLeaderReplay(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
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
	if create.Code != http.StatusCreated {
		t.Fatalf("create shadow policy: status=%d body=%s", create.Code, create.Body.String())
	}
	var policyResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &policyResponse)
	policy := policyResponse.Policy

	fixture.server.automationShadowLoopConfig = AutomationShadowLoopConfig{
		Enabled:  true,
		Interval: 30 * time.Second,
	}
	fixture.server.observabilityConfig = observability.Config{
		Enabled:       true,
		ClickHouseDSN: "http://clickhouse.example.test",
	}.Normalize()

	now := time.Now().UTC().Truncate(time.Second).Add(987654321 * time.Nanosecond)
	var queryCount int
	fixture.server.automationRequestOutcomeQuery = func(
		_ context.Context,
		appID string,
		statusCodes []int,
		startedAt time.Time,
		endedAt time.Time,
	) ([]model.AutomationRequestOutcomeAggregate, string, error) {
		queryCount++
		if appID != fixture.app.ID {
			t.Fatalf("query app=%q, want %q", appID, fixture.app.ID)
		}
		if !reflect.DeepEqual(statusCodes, []int{503, 504}) {
			t.Fatalf("query status codes=%v", statusCodes)
		}
		if endedAt.Sub(startedAt) != 2*time.Minute ||
			endedAt.After(now.Add(-automationShadowLoopSettleDelay)) {
			t.Fatalf("query window start=%s end=%s now=%s", startedAt, endedAt, now)
		}
		return []model.AutomationRequestOutcomeAggregate{
			{StatusCode: 503, Count: 2, FailureDomain: "edge:edge-us"},
			{StatusCode: 504, Count: 1, FailureDomain: "edge:edge-us"},
		}, "edge", nil
	}

	operationsBefore, err := fixture.store.ListOperations(
		fixture.app.TenantID,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	cursor := automationShadowLoopCursor{}
	first, _, err := fixture.server.runAutomationShadowLoopOnce(
		context.Background(),
		now,
		cursor,
	)
	if err != nil {
		t.Fatalf("first shadow loop: %v", err)
	}
	if first.PoliciesScanned != 1 ||
		first.ShadowPolicies != 1 ||
		first.Evaluations != 1 ||
		first.Matches != 1 ||
		first.IntentsCreated != 1 ||
		first.IntentsReused != 0 ||
		first.DispatchesCreated != 1 ||
		first.DispatchesReused != 0 ||
		first.Errors != 0 {
		t.Fatalf("unexpected first run summary: %+v", first)
	}

	repeated, _, err := fixture.server.runAutomationShadowLoopOnce(
		context.Background(),
		now,
		cursor,
	)
	if err != nil {
		t.Fatalf("repeat same leader window: %v", err)
	}
	if repeated.Evaluations != 0 || queryCount != 1 {
		t.Fatalf("same leader reprocessed a completed window: summary=%+v queries=%d", repeated, queryCount)
	}

	if _, err := automationshadow.SaveCursor(t.Context(), fixture.server.store, cursor, nil); err != nil {
		t.Fatal(err)
	}
	resumed, _, err := automationshadow.LoadCursor(t.Context(), fixture.server.store)
	if err != nil || len(resumed) != 1 {
		t.Fatalf("reload completed shadow cursor: %v, %v", resumed, err)
	}
	afterRestart, _, err := fixture.server.runAutomationShadowLoopOnce(t.Context(), now, resumed)
	if err != nil || afterRestart.Evaluations != 0 || queryCount != 1 {
		t.Fatalf("replacement reprocessed a committed window: summary=%+v queries=%d err=%v", afterRestart, queryCount, err)
	}
	if _, err := automationshadow.SaveCursor(t.Context(), fixture.server.store, automationShadowLoopCursor{}, nil); !errors.Is(err, store.ErrConflict) {
		t.Fatalf("stale leader replaced the committed automation cursor: %v", err)
	}

	failover, _, err := fixture.server.runAutomationShadowLoopOnce(
		context.Background(),
		now,
		automationShadowLoopCursor{},
	)
	if err != nil {
		t.Fatalf("leader failover replay: %v", err)
	}
	if failover.Evaluations != 1 ||
		failover.Matches != 1 ||
		failover.IntentsCreated != 0 ||
		failover.IntentsReused != 1 ||
		failover.DispatchesCreated != 0 ||
		failover.DispatchesReused != 1 ||
		queryCount != 2 {
		t.Fatalf("leader replay was not idempotent: summary=%+v queries=%d", failover, queryCount)
	}

	intents, err := fixture.server.store.ListAutomationActionIntents(
		automationIntentFilterForTest(policy, fixture.app),
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(intents) != 1 {
		t.Fatalf("control loop intent count=%d, want 1", len(intents))
	}
	intent := intents[0]
	if intent.Source != model.AutomationIntentSourceControlLoop ||
		!intent.Evidence.Trusted ||
		intent.Mode != model.GatePolicyModeShadow ||
		intent.Status != model.AutomationIntentStatusObserved ||
		intent.ProductionMutationAllowed ||
		intent.Decision.ProductionMutationAllowed {
		t.Fatalf("control loop crossed observe-only boundary: %+v", intent)
	}
	if intent.Decision.EvaluatedAt.Nanosecond()%1_000 != 0 {
		t.Fatalf("control-loop decision timestamp is not PostgreSQL-canonical: %s", intent.Decision.EvaluatedAt)
	}

	events, err := fixture.store.ListAuditEvents(fixture.app.TenantID, false, 100)
	if err != nil {
		t.Fatal(err)
	}
	controlLoopAudits := 0
	for _, event := range events {
		if event.TargetType != "automation_policy" ||
			event.TargetID != policy.ID ||
			event.Action != "automation.policy.evaluate_control_loop" {
			continue
		}
		controlLoopAudits++
		if event.ActorType != model.ActorTypeSystem ||
			event.ActorID != automationShadowLoopActorID ||
			event.Metadata["intent_id"] != intent.ID ||
			event.Metadata["production_mutation_allowed"] != "false" ||
			event.Metadata["observation_layer"] != "edge" {
			t.Fatalf("incomplete control-loop audit: %+v", event)
		}
	}
	if controlLoopAudits != 1 {
		t.Fatalf("control-loop audit count=%d, want 1", controlLoopAudits)
	}
	dispatch, err := fixture.server.store.GetAutomationActionDispatchByIntent(intent.ID)
	if err != nil {
		t.Fatalf("get action dispatch: %v", err)
	}
	if dispatch.Status != model.AutomationActionDispatchStatusHeld ||
		dispatch.FencingToken != 1 ||
		dispatch.SafetyDecision.ProductionMutationAllowed ||
		dispatch.SafetyDecision.EffectiveMode == model.GatePolicyModeEnforced {
		t.Fatalf("shadow action dispatch crossed safety boundary: %+v", dispatch)
	}

	operationsAfter, err := fixture.store.ListOperations(
		fixture.app.TenantID,
		false,
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(operationsAfter) != len(operationsBefore) {
		t.Fatalf("shadow loop created an operation: before=%d after=%d", len(operationsBefore), len(operationsAfter))
	}

	fixture.server.recordAutomationShadowLoopRun(now, 25*time.Millisecond, first, nil)
	var metrics bytes.Buffer
	fixture.server.writeAutomationShadowLoopMetrics(&metrics)
	for _, expected := range []string{
		"fugue_automation_shadow_loop_enabled 1.000000",
		"fugue_automation_shadow_loop_active 1.000000",
		"fugue_automation_shadow_loop_runs_total 1.000000",
		"fugue_automation_shadow_loop_evaluations_total 1.000000",
		"fugue_automation_shadow_loop_matches_total 1.000000",
		"fugue_automation_shadow_loop_intents_created_total 1.000000",
		"fugue_automation_shadow_loop_dispatches_created_total 1.000000",
		"fugue_automation_shadow_loop_dispatches_reused_total 0.000000",
	} {
		if !strings.Contains(metrics.String(), expected) {
			t.Fatalf("metrics missing %q:\n%s", expected, metrics.String())
		}
	}
}

func TestAutomationShadowLoopContinuesAfterPolicyQueryError(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
	for index, app := range []model.App{fixture.app, fixture.otherApp} {
		request := automationCreateRequest(app)
		request.Mode = model.GatePolicyModeShadow
		request.Name = fmt.Sprintf("shadow-%d", index)
		response := performJSONRequest(
			t,
			fixture.server,
			http.MethodPost,
			"/v1/automations",
			fixture.platformAdminKey,
			request,
		)
		if response.Code != http.StatusCreated {
			t.Fatalf("create shadow policy %d: status=%d body=%s", index, response.Code, response.Body.String())
		}
	}

	fixture.server.automationShadowLoopConfig = AutomationShadowLoopConfig{
		Enabled:  true,
		Interval: 30 * time.Second,
	}
	fixture.server.automationRequestOutcomeQuery = func(
		_ context.Context,
		appID string,
		_ []int,
		_ time.Time,
		_ time.Time,
	) ([]model.AutomationRequestOutcomeAggregate, string, error) {
		if appID == fixture.app.ID {
			return nil, "", errorsForAutomationShadowLoopTest
		}
		return []model.AutomationRequestOutcomeAggregate{
			{StatusCode: 503, Count: 3, FailureDomain: "runtime:runtime-a"},
		}, "app", nil
	}

	summary, _, err := fixture.server.runAutomationShadowLoopOnce(
		context.Background(),
		time.Now().UTC(),
		automationShadowLoopCursor{},
	)
	if err == nil || summary.Errors != 1 {
		t.Fatalf("expected one isolated query error, summary=%+v err=%v", summary, err)
	}
	if summary.Evaluations != 1 ||
		summary.Matches != 1 ||
		summary.IntentsCreated != 1 {
		t.Fatalf("healthy policy was blocked by another policy error: %+v", summary)
	}
}

var errorsForAutomationShadowLoopTest = fmt.Errorf("synthetic analytics failure")

func TestAutomationShadowLoopSkipsIneligibleAppWithoutTelemetryQuery(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
	request := automationCreateRequest(fixture.app)
	request.Mode = model.GatePolicyModeShadow
	secondRule := request.Rules[0]
	secondRule.ID = "restart-on-502"
	secondRule.Trigger.RequestMetric.StatusCodes = []int{502}
	request.Rules = append(request.Rules, secondRule)
	response := performJSONRequest(
		t,
		fixture.server,
		http.MethodPost,
		"/v1/automations",
		fixture.writeKey,
		request,
	)
	if response.Code != http.StatusCreated {
		t.Fatalf("create shadow policy: status=%d body=%s", response.Code, response.Body.String())
	}

	app, err := fixture.store.GetApp(fixture.app.ID)
	if err != nil {
		t.Fatal(err)
	}
	app.Spec.Replicas = 0
	disableOperation, err := fixture.server.store.CreateOperation(model.Operation{
		TenantID:        app.TenantID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeAPIKey,
		RequestedByID:   "automation-shadow-loop-test",
		AppID:           app.ID,
		DesiredSpec:     &app.Spec,
		ExecutionMode:   model.ExecutionModeManaged,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.server.store.CompleteManagedOperationWithResult(
		disableOperation.ID,
		"",
		"disabled",
		&app.Spec,
		nil,
	); err != nil {
		t.Fatal(err)
	}
	queryCount := 0
	fixture.server.automationRequestOutcomeQuery = func(
		context.Context,
		string,
		[]int,
		time.Time,
		time.Time,
	) ([]model.AutomationRequestOutcomeAggregate, string, error) {
		queryCount++
		return nil, "none", nil
	}

	cursor := automationShadowLoopCursor{}
	summary, _, err := fixture.server.runAutomationShadowLoopOnce(
		context.Background(),
		time.Date(2026, 7, 29, 3, 20, 7, 0, time.UTC),
		cursor,
	)
	if err != nil {
		t.Fatalf("skip ineligible app: %v", err)
	}
	if summary.IneligiblePolicies != 1 ||
		summary.Evaluations != 0 ||
		queryCount != 0 ||
		len(cursor) != 2 {
		t.Fatalf("ineligible app did not fail closed: summary=%+v queries=%d cursor=%v", summary, queryCount, cursor)
	}
}

func automationIntentFilterForTest(
	policy model.AutomationPolicy,
	app model.App,
) store.AutomationActionIntentFilter {
	return store.AutomationActionIntentFilter{
		TenantID:  app.TenantID,
		ProjectID: app.ProjectID,
		PolicyID:  policy.ID,
		AppID:     app.ID,
		Source:    model.AutomationIntentSourceControlLoop,
		Limit:     100,
	}
}
