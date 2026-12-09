package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestCreateAppStagesGitHubSource(t *testing.T) {
	t.Parallel()

	s, server, apiKey, existingApp := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps", apiKey, map[string]any{
		"tenant_id":  existingApp.TenantID,
		"project_id": existingApp.ProjectID,
		"name":       "worker",
		"spec": map[string]any{
			"runtime_id":   "runtime_managed_shared",
			"replicas":     1,
			"network_mode": "background",
		},
		"source": map[string]any{
			"repo_url":       "example/worker",
			"repo_branch":    "main",
			"build_strategy": "buildpacks",
		},
	})
	mustStatus(t, recorder, http.StatusCreated)

	var response struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.App.Name == "worker", "expected app name worker, got %q", response.App.Name)
	testkit.Requiref(t, response.App.Status.Phase == "importing", "expected importing phase, got %q", response.App.Status.Phase)
	testkit.Require(t, response.App.Source != nil, "expected staged source on created app")
	testkit.Requiref(t, response.App.Source.Type == model.AppSourceTypeGitHubPublic, "expected github public source, got %+v", response.App.Source)
	testkit.Requiref(t, !(response.App.Source.RepoURL != "https://github.com/example/worker" || response.App.Source.RepoBranch != "main" || response.App.Source.BuildStrategy != model.AppBuildStrategyBuildpacks), "unexpected created source %+v", response.App.Source)

	storedApp, err := s.GetApp(response.App.ID)
	mustNoErr(t, err)
	if storedApp.Source == nil || storedApp.Source.Type != model.AppSourceTypeGitHubPublic {
		t.Fatalf("expected stored staged source, got %+v", storedApp.Source)
	}
	testkit.Requiref(t, storedApp.Status.Phase == "importing", "expected stored app phase importing, got %q", storedApp.Status.Phase)
	if storedApp.Route != nil {
		t.Fatalf("expected no auto route without app base domain, got %+v", storedApp.Route)
	}
}

func TestCreateAppDefaultsManagedPostgresStorageClass(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Managed Postgres Storage Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{ManagedPostgresStorageClass: "fugue-postgres-rwo"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps", apiKey, map[string]any{
		"tenant_id":  tenant.ID,
		"project_id": project.ID,
		"name":       "api",
		"spec": map[string]any{
			"image":    "ghcr.io/example/api:latest",
			"replicas": 1,
			"postgres": map[string]any{
				"database": "api",
				"user":     "api",
				"password": "secret",
			},
		},
	})
	mustStatus(t, recorder, http.StatusCreated)

	var response struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &response)
	postgres := store.OwnedManagedPostgresSpec(response.App)
	if postgres == nil {
		t.Fatalf("expected managed postgres spec, got %+v", response.App)
	}
	if got := postgres.StorageClassName; got != "fugue-postgres-rwo" {
		t.Fatalf("expected default managed postgres storage class, got %q", got)
	}
}
