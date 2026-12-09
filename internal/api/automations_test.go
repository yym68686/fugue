package api

import (
	"net/http"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/platformcontrol"
	"fugue/internal/testkit"
)

func TestAutomationInventoryRequiresPlatformAdmin(t *testing.T) {
	t.Parallel()

	_, server, tenantKey, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	for _, path := range []string{
		"/v1/admin/automations",
		"/v1/admin/automations/system.dns.answer_filter",
	} {
		mustJSONRequest(t, server, http.MethodGet, path, tenantKey, nil, http.StatusForbidden)
	}
}

func TestAutomationInventoryProjectsManagedPolicies(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/automations", platformAdminKey, nil, http.StatusOK)
	var response model.AutomationPolicyListResponse
	mustDecodeJSON(t, recorder, &response)
	contracts := platformcontrol.AutomaticActionContracts()
	testkit.Requiref(t, !(len(response.Policies) != len(contracts) || response.GeneratedAt.IsZero()), "unexpected automation inventory: policies=%d contracts=%d generated_at=%v", len(response.Policies), len(contracts), response.GeneratedAt)
	for index, policy := range response.Policies {
		if index > 0 && response.Policies[index-1].ID >= policy.ID {
			t.Fatalf("automation inventory is not sorted: %q before %q", response.Policies[index-1].ID, policy.ID)
		}
		testkit.Requiref(t, !(!strings.HasPrefix(policy.ID, "system.") ||
			policy.OwnerType != model.AutomationOwnerSystem ||
			policy.Kind != model.AutomationPolicyKindManagedSystem ||
			!policy.Managed ||
			policy.Generation != 1 ||
			len(policy.Rules) != 1), "incomplete managed automation policy: %+v", policy)
		testkit.Requiref(t, !(policy.CreatedAt.IsZero() || policy.UpdatedAt.IsZero() || policy.UpdatedAt.Before(policy.CreatedAt)), "managed automation policy has invalid timestamps: %+v", policy)
		if policy.Rules[0].Safety.ActionContractID == "" ||
			policy.Rules[0].Safety.GatePolicyID == "" ||
			policy.Rules[0].Trigger.Source == "" ||
			policy.Rules[0].Action.Type == "" {
			t.Fatalf("incomplete managed automation rule: %+v", policy.Rules[0])
		}
	}

	policyID := "system." + platformcontrol.ActionContractDNSAnswerFilter
	show := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/automations/"+policyID, platformAdminKey, nil, http.StatusOK)
	var policyResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, show, &policyResponse)
	testkit.Requiref(t, !(policyResponse.Policy.ID != policyID ||
		policyResponse.Policy.Mode == "" ||
		policyResponse.Policy.Rules[0].Action.Type != "dns_answer_filter"), "unexpected automation policy response: %+v", policyResponse.Policy)

	mustJSONRequest(t, server, http.MethodGet, "/v1/admin/automations/system.missing", platformAdminKey, nil, http.StatusNotFound)
}

func TestUserAutomationPolicyLifecycleDerivesSafetyAndAuditsMutations(t *testing.T) {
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
	var createdResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &createdResponse)
	created := createdResponse.Policy
	testkit.Requiref(t, !(created.TenantID != fixture.app.TenantID ||
		created.ProjectID != fixture.app.ProjectID ||
		created.OwnerType != model.AutomationOwnerUser ||
		created.Managed ||
		created.Kind != model.AutomationPolicyKindAppRecovery ||
		created.Scope.Type != model.AutomationScopeApp ||
		created.Scope.ID != fixture.app.ID ||
		created.Generation != 1 ||
		len(created.Rules) != 1), "unexpected created automation policy: %+v", created)
	rule := created.Rules[0]
	if rule.Trigger.InvariantID != "app.request_unavailability" ||
		rule.Trigger.MinimumSamples != 3 ||
		rule.Trigger.MinimumFailureDomains != 1 ||
		rule.Trigger.RequestMetric == nil ||
		len(rule.Trigger.RequestMetric.StatusCodes) != 2 ||
		rule.Trigger.RequestMetric.StatusCodes[0] != 503 ||
		rule.Trigger.RequestMetric.StatusCodes[1] != 504 {
		t.Fatalf("server did not normalize and floor trigger safety: %+v", rule.Trigger)
	}
	testkit.Requiref(t, !(rule.Safety.ActionContractID != platformcontrol.ActionContractAppRestart ||
		rule.Safety.GatePolicyID != "automation.app-restart" ||
		rule.Safety.BlastRadius.MaxApps != 1 ||
		!rule.Safety.RequiresRollbackTarget ||
		!rule.Safety.RequiresAudit ||
		!rule.Safety.RequiresWAL ||
		!rule.Safety.RequiresIdempotencyKey ||
		!rule.Safety.RequiresFencingToken), "server did not derive the registered action safety contract: %+v", rule.Safety)

	for _, key := range []string{fixture.readKey, fixture.writeKey} {
		list := mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automations", key, nil, http.StatusOK)
		var response model.AutomationPolicyListResponse
		mustDecodeJSON(t, list, &response)
		testkit.Requiref(t, !(len(response.Policies) != 1 || response.Policies[0].ID != created.ID), "unexpected tenant automation list: %+v", response.Policies)
	}
	mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automations/"+created.ID, fixture.readKey, nil, http.StatusOK)

	adminUsers := mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/admin/automations?owner_type=user", fixture.platformAdminKey, nil, http.StatusOK)
	var adminUserResponse model.AutomationPolicyListResponse
	mustDecodeJSON(t, adminUsers, &adminUserResponse)
	testkit.Requiref(t, !(len(adminUserResponse.Policies) != 1 || adminUserResponse.Policies[0].ID != created.ID), "admin inventory did not include persisted user policy: %+v", adminUserResponse.Policies)
	mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/admin/automations/"+created.ID, fixture.platformAdminKey, nil, http.StatusOK)

	updateRequest := automationUpdateRequest(created.Generation)
	update := performJSONRequest(
		t,
		fixture.server,
		http.MethodPut,
		"/v1/automations/"+created.ID,
		fixture.writeKey,
		updateRequest,
	)
	mustStatus(t, update, http.StatusOK)
	var updatedResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, update, &updatedResponse)
	updated := updatedResponse.Policy
	testkit.Requiref(t, !(updated.Generation != 2 || updated.Mode != model.GatePolicyModeShadow || updated.Name != "API recovery shadow"), "unexpected updated automation policy: %+v", updated)

	staleUpdate := performJSONRequest(
		t,
		fixture.server,
		http.MethodPut,
		"/v1/automations/"+created.ID,
		fixture.writeKey,
		updateRequest,
	)
	mustStatus(t, staleUpdate, http.StatusConflict)
	staleDelete := performJSONRequest(
		t,
		fixture.server,
		http.MethodDelete,
		"/v1/automations/"+created.ID+"?expected_generation=1",
		fixture.writeKey,
		nil,
	)
	mustStatus(t, staleDelete, http.StatusConflict)
	remove := performJSONRequest(
		t,
		fixture.server,
		http.MethodDelete,
		"/v1/automations/"+created.ID+"?expected_generation=2",
		fixture.writeKey,
		nil,
	)
	mustStatus(t, remove, http.StatusOK)
	var removed model.DeleteAutomationPolicyResponse
	mustDecodeJSON(t, remove, &removed)
	testkit.Requiref(t, !(!removed.Deleted || removed.Policy.ID != created.ID || removed.Policy.Generation != 2), "unexpected delete response: %+v", removed)
	mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automations/"+created.ID, fixture.readKey, nil, http.StatusNotFound)

	events, err := fixture.store.ListAuditEvents(fixture.app.TenantID, false, 100)
	mustNoErr(t, err)
	actions := map[string]bool{}
	for _, event := range events {
		if event.TargetType == "automation_policy" && event.TargetID == created.ID {
			actions[event.Action] = true
			testkit.Requiref(t, !(event.Metadata["app_id"] != fixture.app.ID ||
				event.Metadata["project_id"] != fixture.app.ProjectID ||
				event.Metadata["generation"] == ""), "automation audit event lost policy identity: %+v", event)
		}
	}
	for _, action := range []string{
		"automation.policy.create",
		"automation.policy.update",
		"automation.policy.delete",
	} {
		testkit.Requiref(t, actions[action], "missing automation mutation audit %q in %+v", action, actions)
	}
}

func TestUserAutomationPolicyAuthorizationIsolationAndInputBoundary(t *testing.T) {
	t.Parallel()

	fixture := setupAutomationAPITestServer(t)
	validRequest := automationCreateRequest(fixture.app)
	create := mustJSONRequest(t, fixture.server, http.MethodPost, "/v1/automations", fixture.writeKey, validRequest, http.StatusCreated)
	var createdResponse model.AutomationPolicyResponse
	mustDecodeJSON(t, create, &createdResponse)
	policyID := createdResponse.Policy.ID

	for _, test := range []struct {
		name   string
		method string
		target string
		key    string
		body   any
		status int
	}{
		{name: "missing read scope", method: http.MethodGet, target: "/v1/automations", key: fixture.noScopeKey, status: http.StatusForbidden},
		{name: "read key cannot create", method: http.MethodPost, target: "/v1/automations", key: fixture.readKey, body: automationCreateRequest(fixture.app), status: http.StatusForbidden},
		{name: "other tenant cannot get", method: http.MethodGet, target: "/v1/automations/" + policyID, key: fixture.otherReadKey, status: http.StatusNotFound},
		{name: "delete requires generation", method: http.MethodDelete, target: "/v1/automations/" + policyID, key: fixture.writeKey, status: http.StatusBadRequest},
	} {
		t.Run(test.name, func(t *testing.T) {
			recorder := performJSONRequest(t, fixture.server, test.method, test.target, test.key, test.body)
			testkit.Requiref(t, recorder.Code == test.status, "expected status %d, got %d body=%s", test.status, recorder.Code, recorder.Body.String())
		})
	}

	otherList := mustJSONRequest(t, fixture.server, http.MethodGet, "/v1/automations", fixture.otherReadKey, nil, http.StatusOK)
	var otherListResponse model.AutomationPolicyListResponse
	mustDecodeJSON(t, otherList, &otherListResponse)
	testkit.Requiref(t, len(otherListResponse.Policies) == 0, "cross-tenant automation list leaked policies: %+v", otherListResponse.Policies)

	forgedSafety := map[string]any{
		"name":  "forged safety",
		"kind":  model.AutomationPolicyKindAppRecovery,
		"scope": map[string]any{"type": model.AutomationScopeApp, "id": fixture.app.ID},
		"mode":  model.GatePolicyModeDisabled,
		"rules": []any{map[string]any{
			"id":      "restart",
			"trigger": automationRuleInput(1).Trigger,
			"action":  automationRuleInput(1).Action,
			"safety":  map[string]any{"requires_audit": false},
		}},
	}
	assertAutomationCreateStatus(t, fixture, forgedSafety, http.StatusBadRequest)

	enforced := automationCreateRequest(fixture.app)
	enforced.Name = "enforced"
	enforced.Mode = model.GatePolicyModeEnforced
	assertAutomationCreateStatus(t, fixture, enforced, http.StatusBadRequest)

	crossTenantApp := automationCreateRequest(fixture.otherApp)
	crossTenantApp.Name = "cross tenant"
	assertAutomationCreateStatus(t, fixture, crossTenantApp, http.StatusNotFound)

	unknownAction := automationCreateRequest(fixture.app)
	unknownAction.Name = "unknown action"
	unknownAction.Rules[0].Action.Type = "shell"
	assertAutomationCreateStatus(t, fixture, unknownAction, http.StatusBadRequest)

	clientError := automationCreateRequest(fixture.app)
	clientError.Name = "client errors"
	clientError.Rules[0].Trigger.RequestMetric.StatusCodes = []int{404}
	assertAutomationCreateStatus(t, fixture, clientError, http.StatusBadRequest)

	missingSelector := automationCreateRequest(fixture.app)
	missingSelector.Name = "missing selector"
	missingSelector.Rules[0].Trigger.RequestMetric = nil
	assertAutomationCreateStatus(t, fixture, missingSelector, http.StatusBadRequest)

	shortWindow := automationCreateRequest(fixture.app)
	shortWindow.Name = "short window"
	shortWindow.Rules[0].Trigger.RequestMetric.Window = "999ms"
	assertAutomationCreateStatus(t, fixture, shortWindow, http.StatusBadRequest)

	errorClass := automationCreateRequest(fixture.app)
	errorClass.Name = "mixed selector"
	errorClass.Rules[0].Trigger.RequestMetric.ErrorClasses = []string{"timeout"}
	assertAutomationCreateStatus(t, fixture, errorClass, http.StatusBadRequest)

	tooManyStatusCodes := automationCreateRequest(fixture.app)
	tooManyStatusCodes.Name = "too many status codes"
	tooManyStatusCodes.Rules[0].Trigger.RequestMetric.StatusCodes = make([]int, 101)
	for index := range tooManyStatusCodes.Rules[0].Trigger.RequestMetric.StatusCodes {
		tooManyStatusCodes.Rules[0].Trigger.RequestMetric.StatusCodes[index] = 500 + index%100
	}
	assertAutomationCreateStatus(t, fixture, tooManyStatusCodes, http.StatusBadRequest)

	negativeSamples := automationCreateRequest(fixture.app)
	negativeSamples.Name = "negative samples"
	negativeSamples.Rules[0].Trigger.MinimumSamples = -1
	assertAutomationCreateStatus(t, fixture, negativeSamples, http.StatusBadRequest)

	targetOverride := automationCreateRequest(fixture.app)
	targetOverride.Name = "target override"
	targetOverride.Rules[0].Action.Parameters["app_id"] = fixture.otherApp.ID
	assertAutomationCreateStatus(t, fixture, targetOverride, http.StatusBadRequest)

	duplicateNormalizedParameter := automationCreateRequest(fixture.app)
	duplicateNormalizedParameter.Name = "duplicate parameter"
	duplicateNormalizedParameter.Rules[0].Action.Parameters[" reason"] = "second value"
	assertAutomationCreateStatus(t, fixture, duplicateNormalizedParameter, http.StatusBadRequest)
}

type automationAPIFixture struct {
	store interface {
		ListAuditEvents(string, bool, int) ([]model.AuditEvent, error)
		GetApp(string) (model.App, error)
		ListOperations(string, bool) ([]model.Operation, error)
	}
	server           *Server
	app              model.App
	otherApp         model.App
	readKey          string
	writeKey         string
	noScopeKey       string
	otherReadKey     string
	platformAdminKey string
}

func setupAutomationAPITestServer(t *testing.T) automationAPIFixture {
	t.Helper()

	stateStore, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	_, readKey := mustCreateAPIKey(t, stateStore, app.TenantID, "automation-reader", []string{automationReadScope})
	_, writeKey := mustCreateAPIKey(t, stateStore, app.TenantID, "automation-writer", []string{automationWriteScope})
	_, noScopeKey := mustCreateAPIKey(t, stateStore, app.TenantID, "automation-no-scope", []string{"app.read"})
	otherTenant := mustCreateTenant(t, stateStore, "Other Automation Tenant")
	otherProject := mustCreateProject(t, stateStore, otherTenant.ID, "other", "")
	otherApp, err := stateStore.CreateApp(otherTenant.ID, otherProject.ID, "other", "", model.AppSpec{
		Image:     "ghcr.io/example/other:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	_, otherReadKey := mustCreateAPIKey(t, stateStore, otherTenant.ID, "other-automation-reader", []string{automationReadScope})
	return automationAPIFixture{
		store:            stateStore,
		server:           server,
		app:              app,
		otherApp:         otherApp,
		readKey:          readKey,
		writeKey:         writeKey,
		noScopeKey:       noScopeKey,
		otherReadKey:     otherReadKey,
		platformAdminKey: platformAdminKey,
	}
}

func automationCreateRequest(app model.App) model.CreateAutomationPolicyRequest {
	return model.CreateAutomationPolicyRequest{
		Name: "API recovery",
		Kind: model.AutomationPolicyKindAppRecovery,
		Scope: model.AutomationScope{
			Type: model.AutomationScopeApp,
			ID:   app.ID,
		},
		Mode:     model.GatePolicyModeDisabled,
		Priority: 100,
		Rules:    []model.AutomationRuleInput{automationRuleInput(1)},
		Metadata: map[string]string{"team": "platform"},
	}
}

func automationUpdateRequest(expectedGeneration int64) model.UpdateAutomationPolicyRequest {
	return model.UpdateAutomationPolicyRequest{
		ExpectedGeneration: expectedGeneration,
		Name:               "API recovery shadow",
		Description:        "observe request failures without production mutation",
		Mode:               model.GatePolicyModeShadow,
		Priority:           200,
		Rules:              []model.AutomationRuleInput{automationRuleInput(5)},
		Metadata:           map[string]string{"team": "platform"},
	}
}

func automationRuleInput(minimumSamples int) model.AutomationRuleInput {
	return model.AutomationRuleInput{
		ID:          "restart-on-503-504",
		Description: "propose a restart after repeated upstream unavailable responses",
		Trigger: model.AutomationTriggerInput{
			Type:   model.AutomationTriggerRequestMetric,
			Source: "app_request_outcomes",
			RequestMetric: &model.AutomationRequestMetricSelector{
				Metric:      "http_status",
				Window:      "2m",
				StatusCodes: []int{504, 503, 503},
			},
			RequiredEvidence:      []string{"operator_context"},
			MinimumSamples:        minimumSamples,
			MinimumFailureDomains: 0,
		},
		Action: model.AutomationActionInput{
			Type:       "restart_app",
			Parameters: map[string]string{"reason": "repeated 503/504 responses"},
		},
	}
}

func assertAutomationCreateStatus(
	t *testing.T,
	fixture automationAPIFixture,
	body any,
	wantStatus int,
) {
	t.Helper()
	recorder := performJSONRequest(t, fixture.server, http.MethodPost, "/v1/automations", fixture.writeKey, body)
	testkit.Requiref(t, recorder.Code == wantStatus, "create automation: expected status %d, got %d body=%s", wantStatus, recorder.Code, recorder.Body.String())
}
