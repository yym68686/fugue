package api

import (
	"fugue/internal/testkit"
	"net/http/httptest"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store"
)

func mustCreateTenant(t testing.TB, s *store.Store, name string) model.Tenant {
	t.Helper()
	tenant, err := s.CreateTenant(name)
	testkit.Requiref(t, err == nil, "create tenant %q: %v", name, err)
	return tenant
}

func mustCreateProject(t testing.TB, s *store.Store, tenantID, name, description string, defaultRuntimeID ...string) model.Project {
	t.Helper()
	project, err := s.CreateProject(tenantID, name, description, defaultRuntimeID...)
	testkit.Requiref(t, err == nil, "create project %q: %v", name, err)
	return project
}

func mustCreateAPIKey(t testing.TB, s *store.Store, tenantID, name string, scopes []string) (model.APIKey, string) {
	t.Helper()
	key, secret, err := s.CreateAPIKey(tenantID, name, scopes)
	testkit.Requiref(t, err == nil, "create api key %q: %v", name, err)
	return key, secret
}

func mustStatus(t testing.TB, recorder *httptest.ResponseRecorder, want int) {
	t.Helper()
	testkit.Requiref(t, recorder.Code == want, "expected status %d, got %d body=%s", want, recorder.Code, recorder.Body.String())
}

func mustJSONRequest(t *testing.T, server *Server, method, target, apiKey string, body any, wantStatus int) *httptest.ResponseRecorder {
	t.Helper()
	recorder := performJSONRequest(t, server, method, target, apiKey, body)
	mustStatus(t, recorder, wantStatus)
	return recorder
}

func mustJSONRequestDecode(t *testing.T, server *Server, method, target, apiKey string, body any, wantStatus int, dst any) *httptest.ResponseRecorder {
	t.Helper()
	recorder := mustJSONRequest(t, server, method, target, apiKey, body, wantStatus)
	mustDecodeJSON(t, recorder, dst)
	return recorder
}

func mustNoErr(t testing.TB, err error) {
	t.Helper()
	testkit.Require(t, err == nil, err)
}
