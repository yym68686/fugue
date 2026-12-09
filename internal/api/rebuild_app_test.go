package api

import (
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestRebuildAppQueuesImportForGitHubSource(t *testing.T) {
	t.Parallel()

	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	app := createImportedAppForRebuildTest(t, s, tenant.ID, project.ID, "demo-github", model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		RepoBranch:       "main",
		SourceDir:        "public",
		BuildStrategy:    model.AppBuildStrategyStaticSite,
		ImageNameSuffix:  "web",
		ComposeService:   "app",
		ComposeDependsOn: []string{"redis"},
	})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, map[string]any{
		"branch":     "release",
		"source_dir": "dist",
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
		Build     struct {
			SourceType    string `json:"source_type"`
			Branch        string `json:"branch"`
			SourceDir     string `json:"source_dir"`
			BuildStrategy string `json:"build_strategy"`
		} `json:"build"`
	}
	mustDecodeJSON(t, recorder, &response)

	testkit.Require(t, response.Operation.ID != "", "expected operation id in response")
	testkit.Requiref(t, response.Build.SourceType == model.AppSourceTypeGitHubPublic, "expected build source type %q, got %q", model.AppSourceTypeGitHubPublic, response.Build.SourceType)
	testkit.Requiref(t, response.Build.Branch == "release", "expected build branch release, got %q", response.Build.Branch)
	testkit.Requiref(t, response.Build.SourceDir == "dist", "expected build source_dir dist, got %q", response.Build.SourceDir)
	testkit.Require(t, response.Operation.DesiredSource != nil, "expected sanitized desired source in response")
	testkit.Requiref(t, len(response.Operation.DesiredSource.ComposeDependsOn) == 0, "expected response desired source to hide internal compose dependencies, got %v", response.Operation.DesiredSource.ComposeDependsOn)

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, op.Type == model.OperationTypeImport, "expected import operation, got %q", op.Type)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source on queued operation")
	testkit.Requiref(t, op.DesiredSource.Type == model.AppSourceTypeGitHubPublic, "expected queued source type %q, got %q", model.AppSourceTypeGitHubPublic, op.DesiredSource.Type)
	testkit.Requiref(t, op.DesiredSource.RepoBranch == "release", "expected queued branch release, got %q", op.DesiredSource.RepoBranch)
	testkit.Requiref(t, op.DesiredSource.SourceDir == "dist", "expected queued source_dir dist, got %q", op.DesiredSource.SourceDir)
	testkit.Requiref(t, op.DesiredSource.ImageNameSuffix == "web", "expected queued image name suffix web, got %q", op.DesiredSource.ImageNameSuffix)
	testkit.Requiref(t, op.DesiredSource.ComposeService == "app", "expected queued compose service app, got %q", op.DesiredSource.ComposeService)
	testkit.Requiref(t, !(len(op.DesiredSource.ComposeDependsOn) != 1 || op.DesiredSource.ComposeDependsOn[0] != "redis"), "expected queued compose dependencies [redis], got %v", op.DesiredSource.ComposeDependsOn)
}

func TestRebuildAppCanClearConfiguredFiles(t *testing.T) {
	t.Parallel()

	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo-files", "", model.AppSpec{
		Image:     "registry.example.com/demo-files:current",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Files: []model.AppFile{
			{
				Path:    "/app/old.js",
				Content: "console.log('old')",
				Mode:    0o644,
			},
			{
				Path:    "/app/config.yaml",
				Content: "debug: true\n",
				Secret:  true,
				Mode:    0o600,
			},
		},
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyDockerfile,
	}, model.AppRoute{
		Hostname:    "demo-files.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo-files.apps.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, map[string]any{
		"clear_files": true,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
		Build     struct {
			ClearFiles bool `json:"clear_files"`
		} `json:"build"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, response.Build.ClearFiles, "expected rebuild response to report clear_files=true")

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on queued operation")
	testkit.Requiref(t, len(op.DesiredSpec.Files) == 0, "expected clear_files to remove configured files from rebuild spec, got %+v", op.DesiredSpec.Files)
}

func TestRebuildAppQueuesImportForUploadSource(t *testing.T) {
	t.Parallel()

	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	archiveBytes := mustTarGz(t, map[string]string{
		"index.html": "<h1>demo</h1>\n",
	})
	upload, err := s.CreateSourceUpload(tenant.ID, "demo-upload.tgz", "application/gzip", archiveBytes)
	mustNoErr(t, err)
	source, err := buildQueuedUploadSource(upload, "public", "", "", model.AppBuildStrategyStaticSite, "site", "")
	mustNoErr(t, err)
	app := createImportedAppForRebuildTest(t, s, tenant.ID, project.ID, "demo-upload", source)

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, map[string]any{
		"source_dir": "dist",
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
		Build     struct {
			SourceType    string `json:"source_type"`
			UploadID      string `json:"upload_id"`
			SourceDir     string `json:"source_dir"`
			BuildStrategy string `json:"build_strategy"`
		} `json:"build"`
	}
	mustDecodeJSON(t, recorder, &response)

	testkit.Requiref(t, response.Build.SourceType == model.AppSourceTypeUpload, "expected build source type %q, got %q", model.AppSourceTypeUpload, response.Build.SourceType)
	testkit.Requiref(t, response.Build.UploadID == upload.ID, "expected build upload_id %q, got %q", upload.ID, response.Build.UploadID)
	testkit.Requiref(t, response.Build.SourceDir == "dist", "expected build source_dir dist, got %q", response.Build.SourceDir)

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, op.Type == model.OperationTypeImport, "expected import operation, got %q", op.Type)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source on queued operation")
	testkit.Requiref(t, op.DesiredSource.Type == model.AppSourceTypeUpload, "expected queued source type %q, got %q", model.AppSourceTypeUpload, op.DesiredSource.Type)
	testkit.Requiref(t, op.DesiredSource.UploadID == upload.ID, "expected queued upload_id %q, got %q", upload.ID, op.DesiredSource.UploadID)
	testkit.Requiref(t, op.DesiredSource.UploadFilename == upload.Filename, "expected queued upload filename %q, got %q", upload.Filename, op.DesiredSource.UploadFilename)
	testkit.Requiref(t, op.DesiredSource.ArchiveSHA256 == upload.SHA256, "expected queued archive sha256 %q, got %q", upload.SHA256, op.DesiredSource.ArchiveSHA256)
	testkit.Requiref(t, op.DesiredSource.SourceDir == "dist", "expected queued source_dir dist, got %q", op.DesiredSource.SourceDir)
	testkit.Requiref(t, op.DesiredSource.ImageNameSuffix == "site", "expected queued image name suffix site, got %q", op.DesiredSource.ImageNameSuffix)
}

func TestRebuildAppRejectsImageOverrideForSourceBackedApps(t *testing.T) {
	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	upload, err := s.CreateSourceUpload(tenant.ID, "demo.tgz", "application/gzip", mustTarGz(t, map[string]string{"Dockerfile": "FROM scratch"}))
	mustNoErr(t, err)
	for _, source := range []model.AppSource{
		{Type: model.AppSourceTypeUpload, UploadID: upload.ID, BuildStrategy: model.AppBuildStrategyDockerfile},
		{Type: model.AppSourceTypeGitHubPublic, RepoURL: "https://github.com/example/demo", BuildStrategy: model.AppBuildStrategyDockerfile},
	} {
		t.Run(source.Type, func(t *testing.T) {
			app := createImportedAppForRebuildTest(t, s, tenant.ID, project.ID, "demo-"+source.Type, source)
			recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, map[string]string{
				"image_ref": "ghcr.io/example/demo:new",
			})
			testkit.Requiref(t, !(recorder.Code != http.StatusBadRequest ||
				!strings.Contains(recorder.Body.String(), "image_ref is supported only for a docker-image origin")), "expected an actionable 400, got %d %s", recorder.Code, recorder.Body.String())
			ops, err := s.ListOperationsByApp(tenant.ID, false, app.ID)
			testkit.Requiref(t, !(err != nil || len(ops) != 0), "image override queued operations or failed listing: count=%d err=%v", len(ops), err)
		})
	}
}

func TestRebuildAppQueuesImportForDockerImageSource(t *testing.T) {
	t.Parallel()

	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	app := createImportedAppForRebuildTest(t, s, tenant.ID, project.ID, "demo-image", model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo:1.2.3",
		ResolvedImageRef: "registry.example.com/fugue-apps/demo-image:image-abc123",
	})

	const replacement = "ghcr.io/example/demo:new"
	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, map[string]string{"image_ref": replacement}, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
		Build     struct {
			SourceType       string `json:"source_type"`
			ImageRef         string `json:"image_ref"`
			ResolvedImageRef string `json:"resolved_image_ref"`
		} `json:"build"`
	}
	mustDecodeJSON(t, recorder, &response)

	testkit.Requiref(t, response.Build.SourceType == model.AppSourceTypeDockerImage, "expected build source type %q, got %q", model.AppSourceTypeDockerImage, response.Build.SourceType)
	testkit.Requiref(t, response.Build.ImageRef == replacement, "expected build image_ref to match requested override, got %q", response.Build.ImageRef)
	testkit.Requiref(t, response.Build.ResolvedImageRef == "", "expected queued rebuild resolved image ref to be empty, got %q", response.Build.ResolvedImageRef)

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, op.Type == model.OperationTypeImport, "expected import operation, got %q", op.Type)
	testkit.Require(t, op.DesiredSource != nil, "expected desired source on queued operation")
	testkit.Requiref(t, op.DesiredSource.Type == model.AppSourceTypeDockerImage, "expected queued source type %q, got %q", model.AppSourceTypeDockerImage, op.DesiredSource.Type)
	testkit.Requiref(t, op.DesiredSource.ImageRef == replacement, "expected queued image_ref ghcr.io/example/demo:1.2.3, got %q", op.DesiredSource.ImageRef)
}

func TestRebuildAppRejectsActiveAutomaticImageOperation(t *testing.T) {
	t.Parallel()

	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	app := createImportedAppForRebuildTest(t, s, tenant.ID, project.ID, "demo-active-op", model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/acme/api:main",
		ImageNameSuffix:  "api",
		ComposeService:   "api",
		DetectedProvider: "docker-image",
	})
	spec := app.Spec
	activeOp, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByImageTracking,
		AppID:           app.ID,
		DesiredSpec:     &spec,
	})
	mustNoErr(t, err)

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, map[string]any{
		"image_ref": "ghcr.io/acme/api:main",
	})
	mustStatus(t, recorder, http.StatusConflict)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "active automatic image update"), "expected automatic image update error body, got %s", recorder.Body.String())
	ops, err := s.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(ops) != 1 || ops[0].ID != activeOp.ID), "expected only active operation %s, got %+v", activeOp.ID, ops)
}

func TestRebuildAppReturnsNotFoundWhenUploadArchiveMetadataIsMissing(t *testing.T) {
	t.Parallel()

	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	app := createImportedAppForRebuildTest(t, s, tenant.ID, project.ID, "demo-missing-upload", model.AppSource{
		Type:            model.AppSourceTypeUpload,
		UploadID:        "upload_missing",
		UploadFilename:  "missing.tgz",
		ArchiveSHA256:   strings.Repeat("a", 64),
		BuildStrategy:   model.AppBuildStrategyStaticSite,
		ImageNameSuffix: "site",
	})

	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, nil, http.StatusNotFound)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "resource not found"), "expected not found error body, got %s", recorder.Body.String())

	ops, err := s.ListOperations("", true)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 0, "expected no queued operations, got %d", len(ops))
}

func TestRebuildAppRefreshesWorkspaceResetToken(t *testing.T) {
	t.Parallel()

	s, server, apiKey, tenant, project := setupRebuildAppTestServer(t)
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "worker-1", model.RuntimeTypeManagedOwned, "https://runtime.example.com", nil)
	mustNoErr(t, err)

	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo-workspace", "", model.AppSpec{
		Image:     "registry.example.com/demo-workspace:current",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: runtimeObj.ID,
		Workspace: &model.AppWorkspaceSpec{
			ResetToken: "workspace-reset-old",
		},
	}, model.AppSource{
		Type:          model.AppSourceTypeGitHubPublic,
		RepoURL:       "https://github.com/example/demo",
		RepoBranch:    "main",
		BuildStrategy: model.AppBuildStrategyStaticSite,
	}, model.AppRoute{
		Hostname:    "demo-workspace.apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://demo-workspace.apps.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)

	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, nil, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, !(response.Operation.DesiredSpec == nil || response.Operation.DesiredSpec.Workspace == nil), "expected desired spec workspace on rebuild operation")
	testkit.Require(t, response.Operation.DesiredSpec.Workspace.ResetToken != "", "expected workspace reset token to be refreshed")
	testkit.Require(t, response.Operation.DesiredSpec.Workspace.ResetToken != "workspace-reset-old", "expected rebuild to generate a fresh workspace reset token")
}

func TestRebuildAppRecoversFailedImportedAppPatchedEnv(t *testing.T) {
	t.Parallel()

	s, server, apiKey, app, recoveredImage, _ := setupFailedImportedAppRecoveryServer(t)

	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/env", apiKey, map[string]any{
		"set": map[string]string{
			"FIXED": "1",
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)

	recorder = mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/rebuild", apiKey, nil, http.StatusAccepted)

	var response struct {
		Operation model.Operation `json:"operation"`
		Build     struct {
			SourceType    string `json:"source_type"`
			Branch        string `json:"branch"`
			BuildStrategy string `json:"build_strategy"`
		} `json:"build"`
	}
	mustDecodeJSON(t, recorder, &response)

	testkit.Requiref(t, response.Build.SourceType == model.AppSourceTypeDockerImage, "expected rebuild source type %q, got %q", model.AppSourceTypeDockerImage, response.Build.SourceType)

	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, op.Type == model.OperationTypeImport, "expected import operation, got %q", op.Type)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on rebuild operation")
	if got := op.DesiredSpec.Image; got != recoveredImage {
		t.Fatalf("expected recovered image %q, got %q", recoveredImage, got)
	}
	if got := op.DesiredSpec.Env["BROKEN"]; got != "1" {
		t.Fatalf("expected rebuild to recover BROKEN=1, got %q", got)
	}
	if got := op.DesiredSpec.Env["FIXED"]; got != "1" {
		t.Fatalf("expected rebuild to preserve patched FIXED=1, got %q", got)
	}
}

func setupRebuildAppTestServer(t *testing.T) (*store.Store, *Server, string, model.Tenant, model.Project) {
	t.Helper()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Rebuild Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "deployer", []string{"app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	return s, server, apiKey, tenant, project
}

func createImportedAppForRebuildTest(t *testing.T, s *store.Store, tenantID, projectID, name string, source model.AppSource) model.App {
	t.Helper()

	app, err := s.CreateImportedApp(tenantID, projectID, name, "", model.AppSpec{
		Image:     "registry.example.com/" + name + ":current",
		Ports:     []int{80},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	}, source, model.AppRoute{
		Hostname:    name + ".apps.example.com",
		BaseDomain:  "apps.example.com",
		PublicURL:   "https://" + name + ".apps.example.com",
		ServicePort: 80,
	})
	mustNoErr(t, err)
	return app
}
