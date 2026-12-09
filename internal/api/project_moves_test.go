package api

import (
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestMoveAppProjectMovesOwnedBackingServiceAtomically(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Project Move API Tenant")
	sourceProject := mustCreateProject(t, s, tenant.ID, "default", "")
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    1000,
		MemoryMebibytes:  2048,
		StorageGibibytes: 30,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}
	app, err := s.CreateApp(tenant.ID, sourceProject.ID, "dataocean", "", model.AppSpec{
		Image:     "ghcr.io/example/dataocean:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "dataocean",
			User:     "dataocean",
			Password: "secret",
		},
	})
	mustNoErr(t, err)
	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	ownedServiceID := app.BackingServices[0].ID

	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "project.write"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/move-project", apiKey, map[string]any{
		"target_project_name":    "dataocean",
		"create_project":         true,
		"include_owned_services": true,
	})
	mustStatus(t, recorder, http.StatusOK)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "\"plan\""), "expected plan response, got %s", recorder.Body.String())

	movedApp, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, movedApp.ProjectID != sourceProject.ID, "expected app to move out of source project, got %s", movedApp.ProjectID)
	testkit.Requiref(t, !(len(movedApp.BackingServices) != 1 || movedApp.BackingServices[0].ID != ownedServiceID), "expected owned service to follow app, got %+v", movedApp.BackingServices)
	if movedApp.BackingServices[0].ProjectID != movedApp.ProjectID {
		t.Fatalf("expected owned service project %s, got %s", movedApp.ProjectID, movedApp.BackingServices[0].ProjectID)
	}
	testkit.Requiref(t, !(len(movedApp.Bindings) != 1 || movedApp.Bindings[0].ServiceID != ownedServiceID), "expected binding to keep service attachment, got %+v", movedApp.Bindings)
	if _, err := s.GetProject(movedApp.ProjectID); err != nil {
		t.Fatalf("expected target project to exist: %v", err)
	}
}
