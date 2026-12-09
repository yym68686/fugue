package api

import (
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestFailoverAppAllowsStatefulAppsWithConfiguredTarget(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Failover Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.failover"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Workspace: &model.AppWorkspaceSpec{MountPath: "/workspace"},
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
		},
		Failover: &model.AppFailoverSpec{
			TargetRuntimeID: targetRuntime.ID,
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/failover", apiKey, map[string]any{}, http.StatusAccepted)
}

func TestFailoverAppRejectsStatefulAppWithoutVolumeReplication(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Failover Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.failover"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Workspace: &model.AppWorkspaceSpec{MountPath: "/workspace"},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/failover", apiKey, map[string]any{
		"target_runtime_id": targetRuntime.ID,
	})
	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "volume_replication must be enabled"), "expected volume replication error, got %s", recorder.Body.String())
}
