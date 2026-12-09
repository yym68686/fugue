package api

import (
	"net/http"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPlatformDomainBindingAPIAllowsAdminBindingPlatformRootAndSubdomain(t *testing.T) {
	t.Parallel()

	_, server, apiKey, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	tenantRecorder := performJSONRequest(t, server, http.MethodPut, "/v1/admin/domains/www.fugue.pro", apiKey, map[string]any{
		"app_id": app.ID,
	})
	mustStatus(t, tenantRecorder, http.StatusForbidden)

	rootRecorder := performJSONRequest(t, server, http.MethodPut, "/v1/admin/domains/fugue.pro", platformAdminKey, map[string]any{
		"app_id": app.ID,
	})
	mustStatus(t, rootRecorder, http.StatusOK)
	var rootResponse struct {
		Binding model.PlatformDomainBinding `json:"binding"`
	}
	mustDecodeJSON(t, rootRecorder, &rootResponse)
	testkit.Requiref(t, !(rootResponse.Binding.Hostname != "fugue.pro" ||
		rootResponse.Binding.AppID != app.ID ||
		rootResponse.Binding.RoutePolicy != model.EdgeRoutePolicyEnabled ||
		rootResponse.Binding.TLSStatus != model.AppDomainTLSStatusReady), "unexpected root binding: %+v", rootResponse.Binding)

	subdomainRecorder := performJSONRequest(t, server, http.MethodPut, "/v1/admin/domains/www.fugue.pro", platformAdminKey, map[string]any{
		"app_id":        app.ID,
		"route_policy":  model.EdgeRoutePolicyCanary,
		"edge_group_id": "edge-group-country-us",
	})
	mustStatus(t, subdomainRecorder, http.StatusOK)
	var subdomainResponse struct {
		Binding model.PlatformDomainBinding `json:"binding"`
	}
	mustDecodeJSON(t, subdomainRecorder, &subdomainResponse)
	testkit.Requiref(t, !(subdomainResponse.Binding.Hostname != "www.fugue.pro" ||
		subdomainResponse.Binding.RoutePolicy != model.EdgeRoutePolicyCanary ||
		subdomainResponse.Binding.EdgeGroupID != "edge-group-country-us"), "unexpected subdomain binding: %+v", subdomainResponse.Binding)

	listRecorder := mustJSONRequest(t, server, http.MethodGet, "/v1/admin/domains?zone=fugue.pro", platformAdminKey, nil, http.StatusOK)
	var listResponse struct {
		Bindings []model.PlatformDomainBinding `json:"bindings"`
	}
	mustDecodeJSON(t, listRecorder, &listResponse)
	testkit.Requiref(t, len(listResponse.Bindings) == 2, "expected two platform domain bindings, got %+v", listResponse.Bindings)
}

func TestPlatformDomainBindingAPIRejectsReservedSubzones(t *testing.T) {
	t.Parallel()

	_, server, _, platformAdminKey, app, _ := setupAppDomainTestServerWithDomains(t, "fugue.pro")
	recorder := performJSONRequest(t, server, http.MethodPut, "/v1/admin/domains/d-test.dns.fugue.pro", platformAdminKey, map[string]any{
		"app_id": app.ID,
	})
	mustStatus(t, recorder, http.StatusBadRequest)
}
