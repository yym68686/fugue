package api

import (
	"net/http"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPlatformControlRegistryRequiresPlatformAdmin(t *testing.T) {
	t.Parallel()

	_, server, tenantKey, _, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	for _, test := range []struct {
		method string
		path   string
		body   any
	}{
		{method: http.MethodGet, path: "/v1/admin/invariants"},
		{method: http.MethodGet, path: "/v1/admin/invariants/inventory"},
		{method: http.MethodGet, path: "/v1/admin/action-contracts"},
		{method: http.MethodPost, path: "/v1/admin/action-safety/evaluate", body: model.ActionSafetyRequest{}},
	} {
		mustJSONRequest(t, server, test.method, test.path, tenantKey, test.body, http.StatusForbidden)
	}
}

func TestPlatformControlRegistryExposesInvariantActionAndInventory(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")

	list := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/invariants", platformAdminKey, nil, http.StatusOK)
	var invariantList model.InvariantDefinitionListResponse
	mustDecodeJSON(t, list, &invariantList)
	testkit.Requiref(t, !(len(invariantList.Invariants) < 30 || invariantList.GeneratedAt.IsZero()), "unexpected invariant registry response: %+v", invariantList)

	show := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/invariants/release.no_new_block_publish", platformAdminKey, nil, http.StatusOK)
	var invariantResponse model.InvariantDefinitionResponse
	mustDecodeJSON(t, show, &invariantResponse)
	testkit.Requiref(t, !(invariantResponse.Invariant.ID != "release.no_new_block_publish" ||
		invariantResponse.Invariant.GatePolicyID == "" ||
		invariantResponse.Invariant.RunbookRef == ""), "invariant binding is incomplete: %+v", invariantResponse.Invariant)

	contracts := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/action-contracts", platformAdminKey, nil, http.StatusOK)
	var contractList model.AutomaticActionContractListResponse
	mustDecodeJSON(t, contracts, &contractList)
	testkit.Requiref(t, !(len(contractList.Contracts) < 10 || contractList.GeneratedAt.IsZero()), "unexpected action contract response: %+v", contractList)

	inventory := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/invariants/inventory", platformAdminKey, nil, http.StatusOK)
	var inventoryResponse model.PlatformControlInventoryResponse
	mustDecodeJSON(t, inventory, &inventoryResponse)
	got := inventoryResponse.Inventory
	testkit.Requiref(t, !(got.GeneratedAt.IsZero() ||
		len(got.ArtifactKinds) == 0 ||
		len(got.Consumers) == 0 ||
		len(got.GatePolicies) == 0 ||
		len(got.AutomaticActions) == 0 ||
		len(got.SyntheticProbes) == 0 ||
		len(got.LKGPolicies) == 0 ||
		len(got.Mechanisms) == 0), "platform control inventory is incomplete: %+v", got)
	testkit.Requiref(t, hasPlatformControlMechanism(got.Mechanisms, "action_safety_evaluator", model.PlatformControlMechanismShadow), "action safety evaluator must be explicitly reported as shadow: %+v", got.Mechanisms)
}

func TestActionSafetyEndpointIsEvaluationOnlyAndFailsClosed(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, _, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	now := time.Now().UTC()
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/admin/action-safety/evaluate", platformAdminKey, model.ActionSafetyRequest{
		ActionType:       "dns_answer_filter",
		ContractID:       "dns.answer_filter",
		TriggerInvariant: "dns.answer_route_ready",
		Scope:            model.GatePolicyScopeHostname,
		Subject:          "api.example.test",
		Evidence: []model.ActionSafetyEvidence{{
			ID:            "dns.answer_route_ready",
			State:         model.InvariantEvidenceStatePass,
			Source:        "synthetic-a",
			FailureDomain: "provider-a",
			ObservedAt:    now,
		}},
		CurrentCounts:    map[string]int{"api.example.test": 2},
		CandidateCounts:  map[string]int{"api.example.test": 1},
		FailureDomains:   []string{"provider-a", "provider-b"},
		SampleCount:      3,
		TTL:              "1m",
		IdempotencyKey:   "test-evaluation",
		AuditReady:       true,
		CanaryScopeMatch: true,
	})
	mustStatus(t, recorder, http.StatusOK)
	var response model.ActionSafetyDecisionResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(response.Decision.ProductionMutationAllowed || response.Decision.Allowed), "read-only evaluation must not allow a disabled action: %+v", response.Decision)
	testkit.Requiref(t, response.Decision.EffectiveMode == model.GatePolicyModeDisabled, "missing action enable switch must fail closed, got %+v", response.Decision)
}

func hasPlatformControlMechanism(mechanisms []model.PlatformControlMechanism, id, status string) bool {
	for _, mechanism := range mechanisms {
		if mechanism.ID == id && mechanism.Status == status {
			return true
		}
	}
	return false
}
