package api

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

type fakeServiceResolver struct {
	ips map[string][]net.IPAddr
}

func (f fakeServiceResolver) LookupCNAME(context.Context, string) (string, error) {
	return "", nil
}

func (f fakeServiceResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	if addrs, ok := f.ips[host]; ok {
		return addrs, nil
	}
	return nil, &net.DNSError{IsNotFound: true}
}

func TestMaybeHandleAppProxyUsesCustomDomainLookup(t *testing.T) {
	t.Parallel()

	const hostname = "apps.example.com"
	storeState, server, _, platformAdminKey, app, resolver := setupAppDomainTestServerWithDomains(t, hostname)
	expectedTarget := server.primaryCustomDomainTarget(app)
	resolver.cname[hostname] = expectedTarget + "."

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/domains", platformAdminKey, map[string]any{
		"hostname": hostname,
	})
	mustStatus(t, recorder, http.StatusOK)

	var result struct {
		Domain model.AppDomain `json:"domain"`
	}
	mustDecodeJSON(t, recorder, &result)
	testkit.Requiref(t, result.Domain.Status == model.AppDomainStatusVerified, "expected verified custom domain, got %+v", result.Domain)

	request := httptest.NewRequest(http.MethodGet, "https://"+hostname+"/application-probe", nil)
	proxied := httptest.NewRecorder()
	server.Handler().ServeHTTP(proxied, request)
	mustStatus(t, proxied, http.StatusServiceUnavailable)

	if _, err := storeState.GetAppDomain(hostname); err != nil {
		t.Fatalf("expected custom domain to be stored: %v", err)
	}
}

func TestMaybeHandleAppProxyReturnsLiveFailureDetailsWhenReplicasAreUnavailable(t *testing.T) {
	t.Parallel()

	_, server, _, _, app, _ := setupAppDomainTestServer(t)
	managedMap := runtime.BuildManagedAppObject(app, runtime.SchedulingConstraints{})
	managed, err := runtime.ManagedAppObjectFromMap(managedMap)
	mustNoErr(t, err)
	managed.Status.Phase = runtime.ManagedAppPhaseError
	managed.Status.Message = "image pull backoff"
	managed.Status.ReadyReplicas = 0
	managed.Metadata.Generation = 1
	managed.Status.ObservedGeneration = 1
	now := time.Now()
	server.managedAppStatusCache.SetApp(managedAppStatusCacheKey(app), managedAppStatusCacheEntry{
		Managed:     managed,
		Found:       true,
		OK:          true,
		ClusterID:   "cluster-test-uid",
		RefreshedAt: now,
		ExpiresAt:   now.Add(time.Minute),
	})

	req := httptest.NewRequest(http.MethodGet, "http://"+app.Route.Hostname+"/healthz", nil)
	req.Host = app.Route.Hostname
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusServiceUnavailable)
	body := recorder.Body.String()
	testkit.Requiref(t, strings.Contains(body, "app is unavailable: failed: image pull backoff"), "expected live failure detail in body, got %q", body)
}

func TestMaybeHandleAppProxyReturnsDisabledWhenDesiredReplicasAreZero(t *testing.T) {
	t.Parallel()

	stateStore, server, _, _, app, _ := setupAppDomainTestServer(t)
	replicas := 0
	scaleOp, err := stateStore.CreateOperation(model.Operation{
		TenantID:        app.TenantID,
		Type:            model.OperationTypeScale,
		RequestedByType: model.ActorTypeAPIKey,
		RequestedByID:   "test-key",
		AppID:           app.ID,
		DesiredReplicas: &replicas,
	})
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperation(scaleOp.ID, "", "disabled"); err != nil {
		t.Fatalf("complete disable operation: %v", err)
	}
	app, err = stateStore.GetApp(app.ID)
	mustNoErr(t, err)

	req := httptest.NewRequest(http.MethodGet, "http://"+app.Route.Hostname+"/healthz", nil)
	req.Host = app.Route.Hostname
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusServiceUnavailable)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "app is disabled"), "expected disabled message, got %q", recorder.Body.String())
}
