package api

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestPatchAppSourceRebindsOriginWithoutChangingBuildSource(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Source Repair Tenant")
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "repair", []string{"app.write"})

	upload := testkit.Must(s.CreateSourceUpload(tenant.ID, "demo.tgz", "application/gzip", []byte("archive-bytes")))(t)
	app := testkit.Must(s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:        "registry.pull.example/fugue-apps/demo:upload-current",
		Replicas:     1,
		RuntimeID:    "runtime_managed_shared",
		RestartToken: "restart_old",
	}, model.AppSource{
		Type:             model.AppSourceTypeUpload,
		UploadID:         upload.ID,
		UploadFilename:   upload.Filename,
		ArchiveSHA256:    upload.SHA256,
		ArchiveSizeBytes: upload.SizeBytes,
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		DockerfilePath:   "Dockerfile",
		BuildContextDir:  ".",
		ImageNameSuffix:  "gateway",
		ComposeService:   "gateway",
		ComposeDependsOn: []string{"runtime"},
	}, model.AppRoute{}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{AppBaseDomain: "apps.example.com"})

	requestBody := testkit.Must(json.Marshal(map[string]any{"origin_source": map[string]any{"repo_url": "https://github.com/example/demo", "repo_branch": "main"}}))(t)
	req := httptest.NewRequest(http.MethodPatch, "/v1/apps/"+app.ID+"/source", bytes.NewReader(requestBody))
	req.Header.Set("Authorization", "Bearer "+apiKey)
	req.Header.Set("Content-Type", "application/json")
	recorder := httptest.NewRecorder()

	server.Handler().ServeHTTP(recorder, req)

	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		App            model.App `json:"app"`
		AlreadyCurrent bool      `json:"already_current,omitempty"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	testkit.Require(t, !response.AlreadyCurrent, "expected origin repair to report already_current=false")
	if got := model.AppBuildSource(response.App); got == nil || got.Type != model.AppSourceTypeUpload {
		t.Fatalf("expected response build source to remain upload-backed, got %+v", got)
	}
	if got := model.AppOriginSource(response.App); got == nil || got.Type != model.AppSourceTypeGitHubPublic {
		t.Fatalf("expected response origin source to switch to github-public, got %+v", got)
	}

	persistedApp := testkit.Must(s.GetApp(app.ID))(t)
	if persistedApp.Source == nil || persistedApp.Source.Type != model.AppSourceTypeUpload {
		t.Fatalf("expected persisted current build source to remain upload-backed, got %+v", persistedApp.Source)
	}
	if persistedApp.BuildSource == nil || persistedApp.BuildSource.Type != model.AppSourceTypeUpload {
		t.Fatalf("expected persisted build source to remain upload-backed, got %+v", persistedApp.BuildSource)
	}
	testkit.Require(t, persistedApp.OriginSource != nil, "expected persisted origin source to be recorded")
	if got := persistedApp.OriginSource.Type; got != model.AppSourceTypeGitHubPublic {
		t.Fatalf("expected persisted origin source type %q, got %q", model.AppSourceTypeGitHubPublic, got)
	}
	testkit.Equal(t, persistedApp.OriginSource.RepoURL, "https://github.com/example/demo", "expected persisted origin repo url, got")
	testkit.Equal(t, persistedApp.OriginSource.RepoBranch, "main", "expected persisted origin branch main, got")
	if got := persistedApp.OriginSource.BuildStrategy; got != model.AppBuildStrategyDockerfile {
		t.Fatalf("expected persisted origin build strategy to be preserved, got %q", got)
	}
	testkit.Equal(t, persistedApp.OriginSource.DockerfilePath, "Dockerfile", "expected persisted origin dockerfile path to be preserved, got")
	testkit.Equal(t, persistedApp.OriginSource.ComposeService, "gateway", "expected persisted origin compose service to be preserved, got")
	testkit.Requiref(t, !(len(persistedApp.OriginSource.ComposeDependsOn) != 1 || persistedApp.OriginSource.ComposeDependsOn[0] != "runtime"), "expected persisted origin compose dependencies to be preserved, got %+v", persistedApp.OriginSource.ComposeDependsOn)
}
