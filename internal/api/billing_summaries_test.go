package api

import (
	"net/http"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBillingSummariesRequiresPlatformAdminAndKeepsAllTenants(t *testing.T) {
	state, server, tenantKey, app := setupSearchTestServer(t)
	_, adminKey := mustCreateAPIKey(t, state, app.TenantID, "platform", []string{"platform.admin"})
	other := mustCreateTenant(t, state, "other tenant")
	path := "/v1/billing/summaries?tenant_ids=" + app.TenantID + "," + other.ID + "," + app.TenantID + "&include_current_usage=false"
	mustJSONRequest(t, server, http.MethodGet, path, tenantKey, nil, http.StatusForbidden)
	response := mustJSONRequest(t, server, http.MethodGet, path, adminKey, nil, http.StatusOK)
	var body struct {
		Billings []model.TenantBillingSummary `json:"billings"`
	}
	mustDecodeJSON(t, response, &body)
	testkit.Requiref(t, !(len(body.Billings) != 2 || body.Billings[0].TenantID != app.TenantID || body.Billings[1].TenantID != other.ID), "wrong tenant order/count: %+v", body.Billings)
	for _, summary := range body.Billings {
		testkit.Require(t, summary.CurrentUsage == nil, "usage must be absent when disabled")
	}
	missing := mustJSONRequest(t, server, http.MethodGet, "/v1/billing/summaries?tenant_ids="+app.TenantID+",missing&include_current_usage=false", adminKey, nil, http.StatusOK)
	var absent struct {
		Billings []model.TenantBillingSummary `json:"billings"`
		Missing  []string                     `json:"missing_tenant_ids"`
	}
	mustDecodeJSON(t, missing, &absent)
	testkit.Requiref(t, !(len(absent.Billings) != 1 || len(absent.Missing) != 1 || absent.Missing[0] != "missing"), "wrong absent tenant result: %+v", absent)
}
