package store

import (
	"testing"

	"fugue/internal/model"
)

func mustCreateTenant(t testing.TB, s *Store, name string) model.Tenant {
	t.Helper()
	tenant, err := s.CreateTenant(name)
	if err != nil {
		t.Fatalf("create tenant %q: %v", name, err)
	}
	return tenant
}

func mustCreateProject(t testing.TB, s *Store, tenantID, name, description string, defaultRuntimeID ...string) model.Project {
	t.Helper()
	project, err := s.CreateProject(tenantID, name, description, defaultRuntimeID...)
	if err != nil {
		t.Fatalf("create project %q: %v", name, err)
	}
	return project
}

func mustCreateAPIKey(t testing.TB, s *Store, tenantID, name string, scopes []string) (model.APIKey, string) {
	t.Helper()
	key, secret, err := s.CreateAPIKey(tenantID, name, scopes)
	if err != nil {
		t.Fatalf("create api key %q: %v", name, err)
	}
	return key, secret
}

func mustNoErr(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
