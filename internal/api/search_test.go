package api

import (
	"encoding/json"
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestSearchResourcesFindsProjectAppAndDomain(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app := setupSearchTestServer(t)
	domain := testkit.Must(stateStore.PutAppDomain(model.AppDomain{
		AppID:       app.ID,
		TenantID:    app.TenantID,
		Hostname:    "sample-api.example.com",
		Status:      model.AppDomainStatusVerified,
		DNSStatus:   model.AppDomainDNSStatusReady,
		TLSStatus:   model.AppDomainTLSStatusReady,
		RouteTarget: "sample-api-web-api.apps.example.com",
	}))(t)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/search?q=sample-api&limit=20", apiKey, nil, http.StatusOK)

	var response model.SearchResponse
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, searchResponseHas(response, "project", "sample-api-web"), "expected project match in %+v", response.Results)
	appResult, ok := searchResponseFind(response, "app", app.ID)
	testkit.Requiref(t, ok, "expected app match in %+v", response.Results)
	if want := appInternalURL(app); appResult.InternalURL != want {
		t.Fatalf("expected app internal_url %q, got %q", want, appResult.InternalURL)
	}
	testkit.Requiref(t, searchResponseHas(response, "domain", domain.Hostname), "expected domain match in %+v", response.Results)
}

func TestListAppsSupportsSearchAndProjectFilters(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app := setupSearchTestServer(t)
	_, platformKey := mustCreateAPIKey(t, stateStore, app.TenantID, "platform-admin", []string{"platform.admin"})
	testkit.NoErr(t, testkit.Err(stateStore.CreateApp(app.TenantID, app.ProjectID, "billing-worker", "", model.AppSpec{Image: "ghcr.io/example/billing-worker:latest", Ports: []int{8080}, Replicas: 1})), "create extra app")
	otherTenant := mustCreateTenant(t, stateStore, "Other Discovery Tenant")
	otherProject := mustCreateProject(t, stateStore, otherTenant.ID, "sample-api-web", "")
	raiseManagedTestCap(t, stateStore, otherTenant.ID)
	testkit.NoErr(t, testkit.Err(stateStore.CreateApp(otherTenant.ID, otherProject.ID, "sample-api-web-api", "", model.AppSpec{Image: "ghcr.io/example/sample-api-web-api:latest", Ports: []int{8080}, Replicas: 1})), "create other app")

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps?tenant_id="+app.TenantID+"&project_id="+app.ProjectID+"&q=sample-api&include_live_status=false&include_resource_usage=false", platformKey, nil, http.StatusOK)
	var response struct {
		Apps []model.App `json:"apps"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, !(len(response.Apps) != 1 || response.Apps[0].ID != app.ID), "expected only filtered app %s, got %+v", app.ID, response.Apps)

	mustJSONRequest(t, server, http.MethodGet, "/v1/apps?project_id="+app.ProjectID+"&q=sample-api&include_live_status=false&include_resource_usage=false", apiKey, nil, http.StatusOK)
}

func setupSearchTestServer(t *testing.T) (*store.Store, *Server, string, model.App) {
	t.Helper()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Discovery Tenant")
	project := mustCreateProject(t, stateStore, tenant.ID, "sample-api-web", "")
	raiseManagedTestCap(t, stateStore, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, stateStore, tenant.ID, "viewer", []string{"app.read"})
	app := testkit.Must(stateStore.CreateApp(tenant.ID, project.ID, "sample-api-web-api", "", model.AppSpec{Image: "ghcr.io/example/sample-api-web-api:latest", Ports: []int{8080}, Replicas: 1}))(t)
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	return stateStore, server, apiKey, app
}

func searchResponseHas(response model.SearchResponse, kind, idOrName string) bool {
	_, ok := searchResponseFind(response, kind, idOrName)
	return ok
}

func searchResponseFind(response model.SearchResponse, kind, idOrName string) (model.SearchResult, bool) {
	for _, result := range response.Results {
		if result.Kind == kind && (result.ID == idOrName || result.Name == idOrName) {
			return result, true
		}
	}
	return model.SearchResult{}, false
}
