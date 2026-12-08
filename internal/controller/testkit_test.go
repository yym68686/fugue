package controller

import (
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

func mustNoErr(t testing.TB, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
