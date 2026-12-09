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
	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{CPUMilliCores: 1000, MemoryMebibytes: 2048, StorageGibibytes: 30})), "raise billing cap")
	app := testkit.Must(s.CreateApp(tenant.ID, sourceProject.ID, "dataocean", "", model.AppSpec{
		Image:     "ghcr.io/example/dataocean:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres:  &model.AppPostgresSpec{Database: "dataocean", User: "dataocean", Password: "secret"},
	}))(t)
	app = testkit.Must(s.GetApp(app.ID))(t)
	ownedServiceID := app.BackingServices[0].ID

	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "project.write"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/move-project", apiKey, map[string]any{"target_project_name": "dataocean", "create_project": true, "include_owned_services": true})
	mustStatus(t, recorder, http.StatusOK)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "\"plan\""), "expected plan response, got %s", recorder.Body.String())

	movedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Requiref(t, movedApp.ProjectID != sourceProject.ID, "expected app to move out of source project, got %s", movedApp.ProjectID)
	testkit.Requiref(t, !(len(movedApp.BackingServices) != 1 || movedApp.BackingServices[0].ID != ownedServiceID), "expected owned service to follow app, got %+v", movedApp.BackingServices)
	testkit.Requiref(t, movedApp.BackingServices[0].ProjectID == movedApp.ProjectID, "expected owned service project %s, got %s", movedApp.ProjectID, movedApp.BackingServices[0].ProjectID)
	testkit.Requiref(t, !(len(movedApp.Bindings) != 1 || movedApp.Bindings[0].ServiceID != ownedServiceID), "expected binding to keep service attachment, got %+v", movedApp.Bindings)
	testkit.NoErr(t, testkit.Err(s.GetProject(movedApp.ProjectID)), "expected target project to exist")
}
