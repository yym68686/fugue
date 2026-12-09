package api

import (
	"net/http"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestImportImageStoresRequestedEnvStartupCommandAndPersistentStorageOnCreatedApp(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Import Image Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "importer", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain:    "apps.example.com",
		RegistryPushBase: "registry.internal.example",
	})
	startupCommand := "npm run serve"
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", apiKey, map[string]any{
		"tenant_id":       tenant.ID,
		"image_ref":       "ghcr.io/example/demo:1.2.3",
		"service_port":    9090,
		"startup_command": startupCommand,
		"persistent_storage": map[string]any{
			"mounts": []map[string]any{
				{
					"kind": "directory",
					"path": "/var/lib/data",
				},
				{
					"kind":         "file",
					"path":         "/srv/config.json",
					"seed_content": "{\"demo\":true}",
				},
			},
		},
		"env": map[string]string{
			"OPENAI_API_KEY": "sk-demo",
			"APP_ENV":        "production",
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)

	testkit.Requiref(t, response.App.Name == "demo", "expected generated app name demo, got %q", response.App.Name)
	testkit.Require(t, response.App.Source != nil, "expected app source in response")
	testkit.Requiref(t, response.App.Source.Type == model.AppSourceTypeDockerImage, "expected source type %q, got %q", model.AppSourceTypeDockerImage, response.App.Source.Type)
	testkit.Requiref(t, response.App.Source.ImageRef == "ghcr.io/example/demo:1.2.3", "expected image_ref to be preserved, got %q", response.App.Source.ImageRef)

	app, err := s.GetApp(response.App.ID)
	mustNoErr(t, err)
	if got := app.Spec.Env["OPENAI_API_KEY"]; got != "sk-demo" {
		t.Fatalf("expected app env OPENAI_API_KEY=sk-demo, got %q", got)
	}
	if got := app.Spec.Env["APP_ENV"]; got != "production" {
		t.Fatalf("expected app env APP_ENV=production, got %q", got)
	}
	testkit.Requiref(t, !(len(app.Spec.Ports) != 1 || app.Spec.Ports[0] != 9090), "expected requested service port 9090, got %v", app.Spec.Ports)
	testkit.Requiref(t, !(len(app.Spec.Command) != 3 || app.Spec.Command[0] != "sh" || app.Spec.Command[1] != "-lc" || app.Spec.Command[2] != startupCommand), "expected app command to wrap startup command, got %#v", app.Spec.Command)
	if app.Spec.PersistentStorage == nil || len(app.Spec.PersistentStorage.Mounts) != 2 {
		t.Fatalf("expected app persistent storage mounts, got %+v", app.Spec.PersistentStorage)
	}
	if got := app.Spec.PersistentStorage.Mode; got != model.AppPersistentStorageModeMovableRWO {
		t.Fatalf("expected default persistent storage mode %q, got %q", model.AppPersistentStorageModeMovableRWO, got)
	}
	if got := app.Spec.PersistentStorage.StorageClassName; got != defaultImportedMovableRWOStorageClassName {
		t.Fatalf("expected default persistent storage class %q, got %q", defaultImportedMovableRWOStorageClassName, got)
	}
	if got := app.Spec.PersistentStorage.Mounts[0].Mode; got != 0o755 {
		t.Fatalf("expected directory mount mode 0755, got %o", got)
	}
	if got := app.Spec.PersistentStorage.Mounts[1].Mode; got != 0o644 {
		t.Fatalf("expected file mount mode 0644, got %o", got)
	}
	if got := app.Spec.PersistentStorage.Mounts[1].SeedContent; got != "{\"demo\":true}" {
		t.Fatalf("expected persistent storage seed content, got %q", got)
	}

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source on queued operation")
	testkit.Requiref(t, op.DesiredSource.Type == model.AppSourceTypeDockerImage, "expected desired source type %q, got %q", model.AppSourceTypeDockerImage, op.DesiredSource.Type)
	testkit.Requiref(t, op.DesiredSource.ImageRef == "ghcr.io/example/demo:1.2.3", "expected queued image_ref to match request, got %q", op.DesiredSource.ImageRef)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on queued operation")
	if got := op.DesiredSpec.Env["OPENAI_API_KEY"]; got != "sk-demo" {
		t.Fatalf("expected desired spec env OPENAI_API_KEY=sk-demo, got %q", got)
	}
	if got := op.DesiredSpec.Env["APP_ENV"]; got != "production" {
		t.Fatalf("expected desired spec env APP_ENV=production, got %q", got)
	}
	testkit.Requiref(t, !(len(op.DesiredSpec.Command) != 3 || op.DesiredSpec.Command[0] != "sh" || op.DesiredSpec.Command[1] != "-lc" || op.DesiredSpec.Command[2] != startupCommand), "expected desired spec command to wrap startup command, got %#v", op.DesiredSpec.Command)
	if op.DesiredSpec.PersistentStorage == nil || len(op.DesiredSpec.PersistentStorage.Mounts) != 2 {
		t.Fatalf("expected desired spec persistent storage mounts, got %+v", op.DesiredSpec.PersistentStorage)
	}
	if got := op.DesiredSpec.PersistentStorage.Mode; got != model.AppPersistentStorageModeMovableRWO {
		t.Fatalf("expected desired default persistent storage mode %q, got %q", model.AppPersistentStorageModeMovableRWO, got)
	}
	if got := op.DesiredSpec.PersistentStorage.StorageClassName; got != defaultImportedMovableRWOStorageClassName {
		t.Fatalf("expected desired default persistent storage class %q, got %q", defaultImportedMovableRWOStorageClassName, got)
	}
}

func TestImportImageBackgroundModeSkipsRouteAndServicePort(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Import Image Background Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "importer", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain:    "apps.example.com",
		RegistryPushBase: "registry.internal.example",
	})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", apiKey, map[string]any{
		"tenant_id":    tenant.ID,
		"image_ref":    "ghcr.io/example/demo:1.2.3",
		"network_mode": model.AppNetworkModeBackground,
		"service_port": 9090,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)

	app, err := s.GetApp(response.App.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Spec.NetworkMode == model.AppNetworkModeBackground, "expected app network mode %q, got %q", model.AppNetworkModeBackground, app.Spec.NetworkMode)
	testkit.Requiref(t, len(app.Spec.Ports) == 0, "expected background app to clear service ports, got %v", app.Spec.Ports)
	if app.Route != nil && app.Route.Hostname != "" {
		t.Fatalf("expected background app route to stay empty, got %+v", app.Route)
	}

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on queued operation")
	testkit.Requiref(t, op.DesiredSpec.NetworkMode == model.AppNetworkModeBackground, "expected desired spec network mode %q, got %q", model.AppNetworkModeBackground, op.DesiredSpec.NetworkMode)
	testkit.Requiref(t, len(op.DesiredSpec.Ports) == 0, "expected background desired spec to clear service ports, got %v", op.DesiredSpec.Ports)
}

func TestImportImageInternalModeSkipsRouteButExposesInternalService(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Import Image Internal Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "importer", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		RegistryPushBase: "registry.internal.example",
	})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-image", apiKey, map[string]any{
		"tenant_id":    tenant.ID,
		"image_ref":    "ghcr.io/example/demo:1.2.3",
		"network_mode": model.AppNetworkModeInternal,
		"service_port": 7777,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)

	testkit.Require(t, response.App.InternalService != nil, "expected internal service metadata on response app")
	testkit.Requiref(t, response.App.InternalService.Port == 7777, "expected internal service port 7777, got %+v", response.App.InternalService)
	if response.App.Route != nil && response.App.Route.Hostname != "" {
		t.Fatalf("expected internal app route to stay empty, got %+v", response.App.Route)
	}

	app, err := s.GetApp(response.App.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Spec.NetworkMode == model.AppNetworkModeInternal, "expected app network mode %q, got %q", model.AppNetworkModeInternal, app.Spec.NetworkMode)
	testkit.Requiref(t, !(len(app.Spec.Ports) != 1 || app.Spec.Ports[0] != 7777), "expected internal app to preserve service port 7777, got %v", app.Spec.Ports)
	if app.Route != nil && app.Route.Hostname != "" {
		t.Fatalf("expected stored internal app route to stay empty, got %+v", app.Route)
	}

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on queued operation")
	testkit.Requiref(t, op.DesiredSpec.NetworkMode == model.AppNetworkModeInternal, "expected desired spec network mode %q, got %q", model.AppNetworkModeInternal, op.DesiredSpec.NetworkMode)
	testkit.Requiref(t, !(len(op.DesiredSpec.Ports) != 1 || op.DesiredSpec.Ports[0] != 7777), "expected internal desired spec to preserve service port 7777, got %v", op.DesiredSpec.Ports)
}
