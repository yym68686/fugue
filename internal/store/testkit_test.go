package store

import (
	"fugue/internal/testkit"
	"testing"

	"fugue/internal/model"
)

func mustCreateTenant(t testing.TB, s *Store, name string) model.Tenant {
	t.Helper()
	tenant, err := s.CreateTenant(name)
	testkit.Requiref(t, err == nil, "create tenant %q: %v", name, err)
	return tenant
}

func mustCreateProject(t testing.TB, s *Store, tenantID, name, description string, defaultRuntimeID ...string) model.Project {
	t.Helper()
	project, err := s.CreateProject(tenantID, name, description, defaultRuntimeID...)
	testkit.Requiref(t, err == nil, "create project %q: %v", name, err)
	return project
}

func mustCreateAPIKey(t testing.TB, s *Store, tenantID, name string, scopes []string) (model.APIKey, string) {
	t.Helper()
	key, secret, err := s.CreateAPIKey(tenantID, name, scopes)
	testkit.Requiref(t, err == nil, "create api key %q: %v", name, err)
	return key, secret
}

func mustNoErr(t testing.TB, err error) {
	t.Helper()
	testkit.Require(t, err == nil, err)
}
