package controller

import (
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
	"testing"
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

func mustNoErr(t testing.TB, err error) {
	t.Helper()
	testkit.Require(t, err == nil, err)
}
