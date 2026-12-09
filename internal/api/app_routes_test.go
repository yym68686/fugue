package api

import (
	"errors"
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestGetAppRouteAvailabilityReportsCurrentConflictAndInvalid(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app, occupiedApp := setupAppRouteTestServer(t)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/route/availability?hostname=demo", apiKey, nil, http.StatusOK)
	var currentResponse struct {
		Availability appRouteAvailability `json:"availability"`
	}
	mustDecodeJSON(t, recorder, &currentResponse)
	testkit.Requiref(t, !(!currentResponse.Availability.Valid || !currentResponse.Availability.Available || !currentResponse.Availability.Current), "expected current hostname to be valid/current/available, got %+v", currentResponse.Availability)
	if got := currentResponse.Availability.Hostname; got != "demo.apps.example.com" {
		t.Fatalf("expected normalized hostname demo.apps.example.com, got %q", got)
	}

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/route/availability?hostname=taken.apps.example.com", apiKey, nil, http.StatusOK)
	var occupiedResponse struct {
		Availability appRouteAvailability `json:"availability"`
	}
	mustDecodeJSON(t, recorder, &occupiedResponse)
	testkit.Requiref(t, occupiedResponse.Availability.Valid, "expected occupied hostname to be syntactically valid, got %+v", occupiedResponse.Availability)
	testkit.Requiref(t, !(occupiedResponse.Availability.Available || occupiedResponse.Availability.Current), "expected occupied hostname to be unavailable, got %+v", occupiedResponse.Availability)
	testkit.Requiref(t, occupiedResponse.Availability.Hostname == occupiedApp.Route.Hostname, "expected occupied hostname %q, got %q", occupiedApp.Route.Hostname, occupiedResponse.Availability.Hostname)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/route/availability?hostname=bad_name", apiKey, nil, http.StatusOK)
	var invalidResponse struct {
		Availability appRouteAvailability `json:"availability"`
	}
	mustDecodeJSON(t, recorder, &invalidResponse)
	testkit.Requiref(t, !(invalidResponse.Availability.Valid || invalidResponse.Availability.Available), "expected invalid hostname to be rejected, got %+v", invalidResponse.Availability)
	testkit.Require(t, invalidResponse.Availability.Reason != "", "expected invalid hostname reason")
}

func TestAppRouteAvailabilityAllowsVerifiedCustomDomainPathSplit(t *testing.T) {
	t.Parallel()

	s, server, apiKey, app, occupiedApp := setupAppRouteTestServer(t)

	domainHostname := "api2.example.com"
	domain, err := s.PutAppDomain(model.AppDomain{
		Hostname:    domainHostname,
		AppID:       app.ID,
		TenantID:    app.TenantID,
		Status:      model.AppDomainStatusVerified,
		DNSStatus:   model.AppDomainDNSStatusReady,
		TLSStatus:   model.AppDomainTLSStatusReady,
		RouteTarget: "demo.apps.example.com",
	})
	mustNoErr(t, err)
	testkit.Requiref(t, domain.Status == model.AppDomainStatusVerified, "expected verified custom domain, got %+v", domain)

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+occupiedApp.ID+"/route/availability?hostname="+domainHostname+"&path_prefix=/v1", apiKey, nil, http.StatusOK)
	var splitResponse struct {
		Availability appRouteAvailability `json:"availability"`
	}
	mustDecodeJSON(t, recorder, &splitResponse)
	testkit.Requiref(t, !(!splitResponse.Availability.Valid || !splitResponse.Availability.Available || splitResponse.Availability.Current), "expected split route to be valid and available, got %+v", splitResponse.Availability)
	testkit.Requiref(t, splitResponse.Availability.Hostname == domainHostname, "expected hostname %q, got %q", domainHostname, splitResponse.Availability.Hostname)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+occupiedApp.ID+"/route/availability?hostname="+domainHostname+"&path_prefix=/", apiKey, nil, http.StatusOK)
	mustDecodeJSON(t, recorder, &splitResponse)
	testkit.Requiref(t, !(splitResponse.Availability.Valid || splitResponse.Availability.Available), "expected root custom-domain route to be rejected for a different app, got %+v", splitResponse.Availability)
	testkit.Require(t, splitResponse.Availability.Reason != "", "expected root custom-domain route rejection reason")

	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+occupiedApp.ID+"/route", apiKey, map[string]any{
		"hostname":    domainHostname,
		"path_prefix": "/v1",
	})
	mustStatus(t, recorder, http.StatusOK)
	var patchResponse struct {
		App            model.App            `json:"app"`
		Availability   appRouteAvailability `json:"availability"`
		AlreadyCurrent bool                 `json:"already_current"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected first split route patch to change hostname")
	testkit.Require(t, patchResponse.App.Route != nil, "expected app route in patch response")
	if got := patchResponse.App.Route.Hostname; got != domainHostname {
		t.Fatalf("expected split route hostname %q, got %q", domainHostname, got)
	}
	if got := patchResponse.App.Route.PathPrefix; got != "/v1" {
		t.Fatalf("expected split route path prefix /v1, got %q", got)
	}

	found, err := s.GetAppByRoutePrefix(domainHostname, "/v1")
	mustNoErr(t, err)
	testkit.Requiref(t, found.ID == occupiedApp.ID, "expected split route to resolve to app %s, got %s", occupiedApp.ID, found.ID)

	persistedDomain, err := s.GetAppDomain(domainHostname)
	mustNoErr(t, err)
	testkit.Requiref(t, persistedDomain.AppID == app.ID, "expected custom domain to remain attached to frontend app %s, got %s", app.ID, persistedDomain.AppID)
}

func TestPatchAppRouteUpdatesHostnameAndIsIdempotent(t *testing.T) {
	t.Parallel()

	s, server, apiKey, app, _ := setupAppRouteTestServer(t)

	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/route", apiKey, map[string]any{
		"hostname": "fresh-name",
	})
	mustStatus(t, recorder, http.StatusOK)
	var patchResponse struct {
		App            model.App            `json:"app"`
		Availability   appRouteAvailability `json:"availability"`
		AlreadyCurrent bool                 `json:"already_current"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected first route patch to change hostname")
	testkit.Require(t, patchResponse.App.Route != nil, "expected app route in patch response")
	if got := patchResponse.App.Route.Hostname; got != "fresh-name.apps.example.com" {
		t.Fatalf("expected updated hostname fresh-name.apps.example.com, got %q", got)
	}
	testkit.Requiref(t, !(!patchResponse.Availability.Valid || !patchResponse.Availability.Available), "expected patched hostname availability to be valid and available, got %+v", patchResponse.Availability)

	found, err := s.GetAppByHostname("fresh-name.apps.example.com")
	mustNoErr(t, err)
	testkit.Requiref(t, found.ID == app.ID, "expected patched hostname to resolve to app %s, got %s", app.ID, found.ID)
	if _, err := s.GetAppByHostname("demo.apps.example.com"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected previous hostname to be released, got %v", err)
	}

	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/route", apiKey, map[string]any{
		"hostname": "fresh-name.apps.example.com",
	})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.AlreadyCurrent, "expected repeated route patch to be idempotent")
}

func TestAppRouteEndpointsRejectBackgroundApps(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Background Route Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})

	app, err := s.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{
		Image:       "ghcr.io/example/worker:latest",
		NetworkMode: model.AppNetworkModeBackground,
		Replicas:    1,
		RuntimeID:   "runtime_managed_shared",
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain:   "apps.example.com",
		APIPublicDomain: "api.example.com",
	})

	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/route/availability?hostname=worker", apiKey, nil, http.StatusBadRequest)

	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/route", apiKey, map[string]any{
		"hostname": "worker",
	})
	mustStatus(t, recorder, http.StatusBadRequest)
}

func setupAppRouteTestServer(t *testing.T) (*store.Store, *Server, string, model.App, model.App) {
	t.Helper()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Route Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})

	spec := model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}
	app, err := s.CreateAppWithRoute(tenant.ID, project.ID, "demo", "", spec, model.AppRoute{
		Hostname:    "demo.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)
	occupiedApp, err := s.CreateAppWithRoute(tenant.ID, project.ID, "taken", "", spec, model.AppRoute{
		Hostname:    "taken.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://taken.apps.example.com",
		ServicePort: 8080,
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain:   "apps.example.com",
		APIPublicDomain: "api.example.com",
	})
	return s, server, apiKey, app, occupiedApp
}
