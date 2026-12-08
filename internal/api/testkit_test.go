package api

import (
	"net/http/httptest"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store"
)

func mustCreateTenant(t testing.TB, s *store.Store, name string) model.Tenant {
	t.Helper()
	tenant, err := s.CreateTenant(name)
	if err != nil {
		t.Fatalf("create tenant %q: %v", name, err)
	}
	return tenant
}

func mustCreateProject(t testing.TB, s *store.Store, tenantID, name, description string, defaultRuntimeID ...string) model.Project {
	t.Helper()
	project, err := s.CreateProject(tenantID, name, description, defaultRuntimeID...)
	if err != nil {
		t.Fatalf("create project %q: %v", name, err)
	}
	return project
}

func mustCreateAPIKey(t testing.TB, s *store.Store, tenantID, name string, scopes []string) (model.APIKey, string) {
	t.Helper()
	key, secret, err := s.CreateAPIKey(tenantID, name, scopes)
	if err != nil {
		t.Fatalf("create api key %q: %v", name, err)
	}
	return key, secret
}

func mustStatus(t testing.TB, recorder *httptest.ResponseRecorder, want int) {
	t.Helper()
	if recorder.Code != want {
		t.Fatalf("expected status %d, got %d body=%s", want, recorder.Code, recorder.Body.String())
	}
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
	if err != nil {
		t.Fatal(err)
	}
}
