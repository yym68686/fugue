package api

import (
	"archive/tar"
	"archive/zip"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestImportUploadAppQueuesPendingImportWithPersistentStorage(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustTarGz(t, map[string]string{
		"index.html": "<h1>demo</h1>\n",
	})
	startupCommand := "npm run preview"
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		Name:           "demo-app",
		BuildStrategy:  model.AppBuildStrategyStaticSite,
		StartupCommand: &startupCommand,
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mounts: []model.AppPersistentStorageMount{
				{
					Kind: "directory",
					Path: "/var/lib/data",
				},
				{
					Kind:        "file",
					Path:        "/srv/config.json",
					SeedContent: "{\"demo\":true}",
				},
			},
		},
	}, "demo-app.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Require(t, response.App.ID != "", "expected app id in response")
	testkit.Require(t, response.Operation.ID != "", "expected operation id in response")
	testkit.Requiref(t, response.Operation.Type == model.OperationTypeImport, "expected import operation, got %q", response.Operation.Type)

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source on queued operation")
	testkit.Requiref(t, op.DesiredSource.Type == model.AppSourceTypeUpload, "expected upload source type, got %q", op.DesiredSource.Type)
	testkit.Require(t, op.DesiredSource.UploadID != "", "expected upload id on queued source")

	upload, archiveData, err := s.GetSourceUploadArchive(op.DesiredSource.UploadID)
	mustNoErr(t, err)
	testkit.Requiref(t, upload.TenantID == tenant.ID, "expected upload tenant %q, got %q", tenant.ID, upload.TenantID)
	testkit.Require(t, len(archiveData) != 0, "expected stored archive bytes")

	app, err := s.GetApp(response.App.ID)
	mustNoErr(t, err)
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
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on queued operation")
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

func TestImportUploadAppPreservesManagedPostgresStorageOverride(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Postgres Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustTarGz(t, map[string]string{
		"Dockerfile": "FROM nginx:alpine\n",
	})
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		Name:          "demo-api",
		BuildStrategy: model.AppBuildStrategyDockerfile,
		Postgres: &model.AppPostgresSpec{
			Database:         "appdb",
			User:             "app_user",
			Password:         "secret",
			StorageSize:      "5Gi",
			StorageClassName: "fast-rwo",
		},
	}, "demo-api.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	app, err := s.GetApp(response.App.ID)
	mustNoErr(t, err)
	postgres := store.OwnedManagedPostgresSpec(app)
	testkit.Requiref(t, postgres != nil, "expected owned managed postgres spec, got %+v", app)
	if got := postgres.StorageSize; got != "5Gi" {
		t.Fatalf("expected postgres storage size 5Gi, got %q", got)
	}
	if got := postgres.StorageClassName; got != "fast-rwo" {
		t.Fatalf("expected postgres storage class fast-rwo, got %q", got)
	}
}

func TestImportUploadAppDerivesNameFromArchiveWhenRequestNameBlank(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Derive Name Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustTarGz(t, map[string]string{
		"index.html": "<h1>demo</h1>\n",
	})
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		BuildStrategy: model.AppBuildStrategyStaticSite,
	}, "demo-main.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, response.App.Name == "demo-main", "expected derived app name demo-main, got %q", response.App.Name)
	testkit.Require(t, response.Operation.ID != "", "expected operation id in response")
}

func TestImportUploadAppAcceptsZipArchive(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Zip Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustZip(t, map[string]string{
		"demo-main/index.html": "<h1>zip upload</h1>\n",
	})
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		BuildStrategy: model.AppBuildStrategyStaticSite,
	}, "demo-main.zip", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, response.App.Name == "demo-main", "expected derived app name demo-main, got %q", response.App.Name)
	testkit.Require(t, response.Operation.ID != "", "expected operation id in response")

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source on queued operation")
	testkit.Require(t, op.DesiredSource.UploadID != "", "expected upload id on queued source")

	upload, archiveData, err := s.GetSourceUploadArchive(op.DesiredSource.UploadID)
	mustNoErr(t, err)
	testkit.Requiref(t, upload.Filename == "demo-main.zip", "expected stored upload filename demo-main.zip, got %q", upload.Filename)
	testkit.Require(t, len(archiveData) != 0, "expected stored archive bytes")
}

func TestImportUploadBackgroundModeSkipsRouteAndServicePort(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Background Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustTarGz(t, map[string]string{
		"Dockerfile": "FROM nginx:alpine\n",
	})
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		Name:           "demo-app",
		BuildStrategy:  model.AppBuildStrategyDockerfile,
		NetworkMode:    model.AppNetworkModeBackground,
		ServicePort:    8080,
		DockerfilePath: "Dockerfile",
	}, "demo-app.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))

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

func TestImportUploadInternalModeSkipsRouteButExposesInternalService(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Internal Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	archiveBytes := mustTarGz(t, map[string]string{
		"Dockerfile": "FROM nginx:alpine\n",
	})
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		Name:           "demo-app",
		BuildStrategy:  model.AppBuildStrategyDockerfile,
		NetworkMode:    model.AppNetworkModeInternal,
		ServicePort:    7777,
		DockerfilePath: "Dockerfile",
	}, "demo-app.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App       model.App       `json:"app"`
		Operation model.Operation `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))

	if response.App.InternalService == nil || response.App.InternalService.Port != 7777 {
		t.Fatalf("expected internal service metadata with port 7777, got %+v", response.App.InternalService)
	}
	if response.App.Route != nil && response.App.Route.Hostname != "" {
		t.Fatalf("expected response app route to stay empty, got %+v", response.App.Route)
	}

	app, err := s.GetApp(response.App.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, app.Spec.NetworkMode == model.AppNetworkModeInternal, "expected app network mode %q, got %q", model.AppNetworkModeInternal, app.Spec.NetworkMode)
	testkit.Requiref(t, !(len(app.Spec.Ports) != 1 || app.Spec.Ports[0] != 7777), "expected internal app to preserve service port 7777, got %v", app.Spec.Ports)
	if app.Route != nil && app.Route.Hostname != "" {
		t.Fatalf("expected internal app route to stay empty, got %+v", app.Route)
	}

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on queued operation")
	testkit.Requiref(t, op.DesiredSpec.NetworkMode == model.AppNetworkModeInternal, "expected desired spec network mode %q, got %q", model.AppNetworkModeInternal, op.DesiredSpec.NetworkMode)
	testkit.Requiref(t, !(len(op.DesiredSpec.Ports) != 1 || op.DesiredSpec.Ports[0] != 7777), "expected internal desired spec to preserve service port 7777, got %v", op.DesiredSpec.Ports)
}

func TestImportUploadAppImportsComposeTopology(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Compose Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustTarGz(t, map[string]string{
		"docker-compose.yml": `
services:
  web:
    build:
      context: ./web
      dockerfile: Dockerfile
    ports:
      - "3000:3000"
    depends_on:
      - db
      - worker
    environment:
      DATABASE_URL: postgresql://demo:secret@db:5432/demo
      WORKER_URL: http://worker:8080
  worker:
    image: ghcr.io/example/worker:latest
    environment:
      DATABASE_URL: postgresql://demo:secret@db:5432/demo
  db:
    image: postgres:17-alpine
    environment:
      POSTGRES_DB: demo
      POSTGRES_USER: demo
      POSTGRES_PASSWORD: secret
`,
		"web/Dockerfile": "FROM node:22-alpine\nEXPOSE 3000\n",
	})
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		Name: "demo-stack",
		Postgres: &model.AppPostgresSpec{
			StorageSize:      "5Gi",
			StorageClassName: "fast-rwo",
		},
		ServiceEnv: map[string]map[string]string{
			"web": {
				"GATEWAY_ONLY": "1",
				"WORKER_URL":   "http://override.internal:9000",
			},
			"worker": {
				"WORKER_ONLY": "1",
			},
		},
	}, "demo-stack.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		App        model.App         `json:"app"`
		Operation  model.Operation   `json:"operation"`
		Apps       []model.App       `json:"apps"`
		Operations []model.Operation `json:"operations"`
		Compose    struct {
			ComposePath    string `json:"compose_path"`
			PrimaryService string `json:"primary_service"`
			Services       []struct {
				Service        string `json:"service"`
				BuildStrategy  string `json:"build_strategy"`
				AppID          string `json:"app_id"`
				OperationID    string `json:"operation_id"`
				ComposeService string `json:"compose_service"`
			} `json:"services"`
		} `json:"compose_stack"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, response.Compose.ComposePath == "docker-compose.yml", "expected compose path docker-compose.yml, got %q", response.Compose.ComposePath)
	testkit.Requiref(t, response.Compose.PrimaryService == "web", "expected primary service web, got %q", response.Compose.PrimaryService)
	testkit.Requiref(t, len(response.Apps) == 2, "expected 2 apps, got %d", len(response.Apps))
	testkit.Requiref(t, len(response.Operations) == 2, "expected 2 operations, got %d", len(response.Operations))
	testkit.Requiref(t, len(response.Compose.Services) == 2, "expected 2 compose services, got %d", len(response.Compose.Services))

	appsByService := map[string]model.App{}
	for _, app := range response.Apps {
		if app.Source == nil {
			t.Fatalf("expected app %s to preserve source metadata", app.Name)
		}
		appsByService[app.Source.ComposeService] = app
	}

	webApp, ok := appsByService["web"]
	testkit.Require(t, ok, "expected web app in compose response")
	testkit.Requiref(t, webApp.Source.Type == model.AppSourceTypeUpload, "expected web source type %q, got %q", model.AppSourceTypeUpload, webApp.Source.Type)
	testkit.Require(t, webApp.Source.UploadID != "", "expected upload-backed web source to keep upload id")
	testkit.Requiref(t, webApp.Source.DockerfilePath == "web/Dockerfile", "expected dockerfile path web/Dockerfile, got %q", webApp.Source.DockerfilePath)
	testkit.Requiref(t, webApp.Source.BuildContextDir == "web", "expected build context web, got %q", webApp.Source.BuildContextDir)
	testkit.Requiref(t, !stringsContain(webApp.Source.ComposeDependsOn, "db"), "expected managed postgres backing to be removed from dependencies, got %v", webApp.Source.ComposeDependsOn)
	if webApp.Route == nil || webApp.Route.ServicePort != 3000 {
		t.Fatalf("expected web route service port 3000, got %+v", webApp.Route)
	}
	if got := webApp.Spec.Env["WORKER_URL"]; got != "http://override.internal:9000" {
		t.Fatalf("expected service env override to win for worker URL, got %+v", webApp.Spec.Env)
	}
	if got := webApp.Spec.Env["DATABASE_URL"]; got == "" {
		t.Fatalf("expected rewritten database url, got %+v", webApp.Spec.Env)
	}
	if got := webApp.Spec.Env["GATEWAY_ONLY"]; got != "1" {
		t.Fatalf("expected web service env override, got %+v", webApp.Spec.Env)
	}
	postgres := store.OwnedManagedPostgresSpec(webApp)
	testkit.Requiref(t, postgres != nil, "expected web app to own managed postgres backing service, got %+v", webApp)
	if got := postgres.StorageSize; got != "5Gi" {
		t.Fatalf("expected postgres storage size override 5Gi, got %q", got)
	}
	if got := postgres.StorageClassName; got != "fast-rwo" {
		t.Fatalf("expected postgres storage class override fast-rwo, got %q", got)
	}

	workerApp, ok := appsByService["worker"]
	testkit.Require(t, ok, "expected worker app in compose response")
	testkit.Requiref(t, workerApp.Source.Type == model.AppSourceTypeDockerImage, "expected worker source type %q, got %q", model.AppSourceTypeDockerImage, workerApp.Source.Type)
	testkit.Requiref(t, workerApp.Source.ImageRef == "ghcr.io/example/worker:latest", "expected worker image ref ghcr.io/example/worker:latest, got %q", workerApp.Source.ImageRef)
	if got := workerApp.Spec.Env["WORKER_ONLY"]; got != "1" {
		t.Fatalf("expected worker-only override on worker app, got %+v", workerApp.Spec.Env)
	}
	if _, ok := workerApp.Spec.Env["GATEWAY_ONLY"]; ok {
		t.Fatalf("expected gateway override to stay off worker app, got %+v", workerApp.Spec.Env)
	}

	storedApps, err := s.ListApps(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(storedApps) == 2, "expected 2 stored apps, got %d", len(storedApps))
}

func TestImportUploadAppRejectsStartupCommandForTopologyImport(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Compose Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustTarGz(t, map[string]string{
		"docker-compose.yml": `
services:
  web:
    image: ghcr.io/example/web:latest
    ports:
      - "3000:3000"
`,
	})
	startupCommand := "npm run start"
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		Name:           "demo-stack",
		StartupCommand: &startupCommand,
	}, "demo-stack.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusBadRequest)

	var response struct {
		Error string `json:"error"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, response.Error == "startup_command is only supported for single-app imports", "expected startup command topology error, got %q", response.Error)
}

func TestImportUploadAppRejectsPersistentStorageForTopologyImport(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Upload Compose Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain: "apps.example.com",
	})

	archiveBytes := mustTarGz(t, map[string]string{
		"docker-compose.yml": `
services:
  web:
    image: ghcr.io/example/web:latest
    ports:
      - "3000:3000"
`,
	})
	body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
		Name: "demo-stack",
		PersistentStorage: &model.AppPersistentStorageSpec{
			Mounts: []model.AppPersistentStorageMount{
				{
					Kind: "directory",
					Path: "/var/lib/data",
				},
			},
		},
	}, "demo-stack.tgz", archiveBytes)

	req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", contentType)
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusBadRequest)

	var response struct {
		Error string `json:"error"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Requiref(t, response.Error == "persistent_storage is only supported for single-app imports", "expected persistent storage topology error, got %q", response.Error)
}

func TestGetSourceUploadArchiveRequiresDownloadToken(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Download Tenant")
	archiveBytes := mustTarGz(t, map[string]string{
		"index.html": "<h1>download</h1>\n",
	})
	upload, err := s.CreateSourceUpload(tenant.ID, "site.tgz", "application/gzip", archiveBytes)
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})

	missingTokenReq := httptest.NewRequest(http.MethodGet, "/v1/source-uploads/"+upload.ID+"/archive", nil)
	missingTokenRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(missingTokenRecorder, missingTokenReq)
	mustStatus(t, missingTokenRecorder, http.StatusBadRequest)

	invalidTokenReq := httptest.NewRequest(http.MethodGet, "/v1/source-uploads/"+upload.ID+"/archive?download_token=wrong", nil)
	invalidTokenRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(invalidTokenRecorder, invalidTokenReq)
	mustStatus(t, invalidTokenRecorder, http.StatusNotFound)

	validTokenReq := httptest.NewRequest(http.MethodGet, "/v1/source-uploads/"+upload.ID+"/archive", nil)
	validTokenQuery := url.Values{}
	validTokenQuery.Set("download_token", upload.DownloadToken)
	validTokenReq.URL.RawQuery = validTokenQuery.Encode()
	validTokenRecorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(validTokenRecorder, validTokenReq)
	mustStatus(t, validTokenRecorder, http.StatusOK)
	if got := validTokenRecorder.Body.Bytes(); !bytes.Equal(got, archiveBytes) {
		t.Fatalf("unexpected archive response body length=%d want=%d", len(got), len(archiveBytes))
	}
	if got := validTokenRecorder.Header().Get("Content-Type"); got != "application/octet-stream" {
		t.Fatalf("expected application/octet-stream response, got %q", got)
	}
	if got := validTokenRecorder.Header().Get("Content-Length"); got != strconv.Itoa(len(archiveBytes)) {
		t.Fatalf("expected Content-Length %d, got %q", len(archiveBytes), got)
	}
	disposition, params, err := mime.ParseMediaType(validTokenRecorder.Header().Get("Content-Disposition"))
	mustNoErr(t, err)
	testkit.Requiref(t, !(disposition != "attachment" || params["filename"] != "site.tgz"), "unexpected Content-Disposition %q params=%v", disposition, params)
}

func TestImportUploadExistingAppOriginOwnershipModes(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name                  string
		replaceSource         bool
		expectedOriginType    string
		expectedOriginRepoURL string
	}{
		{
			name:                  "preserve-origin-by-default",
			replaceSource:         false,
			expectedOriginType:    model.AppSourceTypeGitHubPublic,
			expectedOriginRepoURL: "https://github.com/example/demo",
		},
		{
			name:               "replace-origin-when-requested",
			replaceSource:      true,
			expectedOriginType: model.AppSourceTypeUpload,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newStoreTestDatabase(t, "")

			tenant := mustCreateTenant(t, s, "Upload Override Tenant")
			project := mustCreateProject(t, s, tenant.ID, "web", "")
			_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.write", "app.deploy"})

			app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
				Image:        "registry.pull.example/fugue-apps/demo:git-current",
				Replicas:     1,
				RuntimeID:    "runtime_managed_shared",
				RestartToken: "restart_old",
			}, model.AppSource{
				Type:             model.AppSourceTypeGitHubPublic,
				RepoURL:          "https://github.com/example/demo",
				RepoBranch:       "main",
				BuildStrategy:    model.AppBuildStrategyDockerfile,
				CommitSHA:        "git-current",
				DockerfilePath:   "Dockerfile",
				BuildContextDir:  ".",
				ImageNameSuffix:  "gateway",
				ComposeService:   "gateway",
				ComposeDependsOn: []string{"runtime"},
			}, model.AppRoute{})
			mustNoErr(t, err)

			server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
				AppBaseDomain: "apps.example.com",
			})

			archiveBytes := mustTarGz(t, map[string]string{
				"Dockerfile": "FROM nginx:alpine\n",
			})
			body, contentType := newImportUploadMultipartBody(t, importUploadRequest{
				AppID:         app.ID,
				ReplaceSource: tc.replaceSource,
			}, "demo-override.tgz", archiveBytes)

			req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
			req.Header.Set("Authorization", "Bearer "+apiKey)
			req.Header.Set("Content-Type", contentType)
			recorder := httptest.NewRecorder()

			server.Handler().ServeHTTP(recorder, req)

			mustStatus(t, recorder, http.StatusAccepted)

			var response struct {
				App       model.App       `json:"app"`
				Operation model.Operation `json:"operation"`
			}
			mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))

			op, err := s.GetOperation(response.Operation.ID)
			mustNoErr(t, err)
			if op.DesiredSource == nil || op.DesiredSource.Type != model.AppSourceTypeUpload {
				t.Fatalf("expected upload build source on override operation, got %+v", op.DesiredSource)
			}
			if got := op.DesiredSource.ComposeService; got != "gateway" {
				t.Fatalf("expected compose service to be preserved on upload build source, got %q", got)
			}
			if got := op.DesiredSource.ImageNameSuffix; got != "gateway" {
				t.Fatalf("expected image name suffix to be preserved on upload build source, got %q", got)
			}
			testkit.Requiref(t, !(len(op.DesiredSource.ComposeDependsOn) != 1 || op.DesiredSource.ComposeDependsOn[0] != "runtime"), "expected compose dependencies to be preserved on upload build source, got %+v", op.DesiredSource.ComposeDependsOn)

			testkit.Require(t, op.DesiredOriginSource != nil, "expected override operation to record origin ownership")
			if got := op.DesiredOriginSource.Type; got != tc.expectedOriginType {
				t.Fatalf("expected origin source type %q, got %q", tc.expectedOriginType, got)
			}
			testkit.Requiref(t, !(tc.expectedOriginRepoURL != "" && op.DesiredOriginSource.RepoURL != tc.expectedOriginRepoURL), "expected origin repo url %q, got %q", tc.expectedOriginRepoURL, op.DesiredOriginSource.RepoURL)
			if tc.replaceSource {
				if got := op.DesiredOriginSource.UploadID; got != op.DesiredSource.UploadID {
					t.Fatalf("expected replace_source to adopt upload ownership, got %q want %q", got, op.DesiredSource.UploadID)
				}
			}
		})
	}
}

func TestImportUploadExistingAppCanReplaceDeclarativeFiles(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		request    importUploadRequest
		wantFiles  []model.AppFile
		wantStatus int
	}{
		{
			name: "clear-files",
			request: importUploadRequest{
				ClearFiles: true,
			},
			wantFiles:  nil,
			wantStatus: http.StatusAccepted,
		},
		{
			name: "replace-files",
			request: importUploadRequest{
				Files: []model.AppFile{{
					Path:    "/app/current.js",
					Content: "console.log('current')",
					Mode:    0o644,
				}},
			},
			wantFiles: []model.AppFile{{
				Path:    "/app/current.js",
				Content: "console.log('current')",
				Mode:    0o644,
			}},
			wantStatus: http.StatusAccepted,
		},
		{
			name: "clear-and-files-conflict",
			request: importUploadRequest{
				ClearFiles: true,
				Files: []model.AppFile{{
					Path:    "/app/current.js",
					Content: "console.log('current')",
					Mode:    0o644,
				}},
			},
			wantStatus: http.StatusBadRequest,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			s := newStoreTestDatabase(t, "")
			tenant := mustCreateTenant(t, s, "Upload Files Tenant")
			project := mustCreateProject(t, s, tenant.ID, "web", "")
			_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "uploader", []string{"app.deploy"})
			app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
				Image:     "registry.pull.example/fugue-apps/demo:git-current",
				Replicas:  1,
				RuntimeID: "runtime_managed_shared",
				Files: []model.AppFile{{
					Path:    "/app/old.js",
					Content: "console.log('old')",
					Mode:    0o644,
				}},
			}, model.AppSource{
				Type:          model.AppSourceTypeGitHubPublic,
				RepoURL:       "https://github.com/example/demo",
				RepoBranch:    "main",
				BuildStrategy: model.AppBuildStrategyDockerfile,
			}, model.AppRoute{})
			mustNoErr(t, err)

			server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
				AppBaseDomain: "apps.example.com",
			})
			archiveBytes := mustTarGz(t, map[string]string{
				"Dockerfile": "FROM nginx:alpine\n",
			})
			reqBody := tc.request
			reqBody.AppID = app.ID
			body, contentType := newImportUploadMultipartBody(t, reqBody, "demo-override.tgz", archiveBytes)

			req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
			req.Header.Set("Authorization", "Bearer "+apiKey)
			req.Header.Set("Content-Type", contentType)
			recorder := httptest.NewRecorder()

			server.Handler().ServeHTTP(recorder, req)

			testkit.Requiref(t, recorder.Code == tc.wantStatus, "expected status %d, got %d body=%s", tc.wantStatus, recorder.Code, recorder.Body.String())
			if tc.wantStatus != http.StatusAccepted {
				return
			}

			var response struct {
				Operation model.Operation `json:"operation"`
			}
			mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
			op, err := s.GetOperation(response.Operation.ID)
			mustNoErr(t, err)
			testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on operation")
			testkit.Requiref(t, appFilesEqual(op.DesiredSpec.Files, tc.wantFiles), "expected desired files %+v, got %+v", tc.wantFiles, op.DesiredSpec.Files)
		})
	}
}

func newImportUploadMultipartBody(t *testing.T, req importUploadRequest, archiveName string, archiveBytes []byte) (*bytes.Buffer, string) {
	t.Helper()

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)

	requestJSON, err := json.Marshal(req)
	mustNoErr(t, err)
	mustNoErr(t, writer.WriteField("request", string(requestJSON)))
	part, err := writer.CreateFormFile("archive", archiveName)
	mustNoErr(t, err)
	if _, err := part.Write(archiveBytes); err != nil {
		t.Fatalf("write archive part: %v", err)
	}
	mustNoErr(t, writer.Close())
	return &body, writer.FormDataContentType()
}

func mustTarGz(t *testing.T, files map[string]string) []byte {
	t.Helper()

	var buffer bytes.Buffer
	gzipWriter := gzip.NewWriter(&buffer)
	tarWriter := tar.NewWriter(gzipWriter)
	for name, content := range files {
		header := &tar.Header{
			Name: name,
			Mode: 0o644,
			Size: int64(len(content)),
		}
		mustNoErr(t, tarWriter.WriteHeader(header))
		if _, err := tarWriter.Write([]byte(content)); err != nil {
			t.Fatalf("write tar content: %v", err)
		}
	}
	mustNoErr(t, tarWriter.Close())
	mustNoErr(t, gzipWriter.Close())
	return buffer.Bytes()
}

func mustZip(t *testing.T, files map[string]string) []byte {
	t.Helper()

	var buffer bytes.Buffer
	writer := zip.NewWriter(&buffer)
	for name, content := range files {
		entry, err := writer.Create(name)
		mustNoErr(t, err)
		if _, err := entry.Write([]byte(content)); err != nil {
			t.Fatalf("write zip content: %v", err)
		}
	}
	mustNoErr(t, writer.Close())
	return buffer.Bytes()
}
