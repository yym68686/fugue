package api

import (
	"bytes"
	"encoding/json"
	"errors"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/store"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func raiseManagedTestCap(t *testing.T, s *store.Store, tenantID string) {
	t.Helper()
	testkit.NoErr(t, testkit.Err(s.UpdateTenantBilling(tenantID, model.BillingResourceSpec{CPUMilliCores: 2000, MemoryMebibytes: 4096, StorageGibibytes: 30})), "raise billing cap")
}

func TestAppReadRedactsSecretFilesButDedicatedConfigEndpointsReturnValues(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"OPENAI_API_KEY": "sk-demo", "LOG_LEVEL": "debug"}, Files: []model.AppFile{{Path: "/home/api.yaml", Content: "providers: []", Secret: true, Mode: 0o600}, {Path: "/srv/banner.txt", Content: "hello", Mode: 0o644}}})
	_ = s
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID, apiKey, nil, http.StatusOK)
	var appResponse struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &appResponse)
	testkit.Equal(t, appResponse.App.Spec.Files[0].Content, "")
	testkit.Equal(t, appResponse.App.Spec.Files[1].Content, "hello")
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", apiKey, nil, http.StatusOK)
	var listResponse struct {
		Apps []model.App `json:"apps"`
	}
	mustDecodeJSON(t, recorder, &listResponse)
	testkit.Requiref(t, len(listResponse.Apps) == 1, "expected 1 app, got %d", len(listResponse.Apps))
	testkit.Equal(t, listResponse.Apps[0].Spec.Files[0].Content, "")
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	var envResponse struct {
		Env map[string]string `json:"env"`
	}
	mustDecodeJSON(t, recorder, &envResponse)
	testkit.Equal(t, envResponse.Env["OPENAI_API_KEY"], "sk-demo")
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/files", apiKey, nil, http.StatusOK)
	var filesResponse struct {
		Files []model.AppFile `json:"files"`
	}
	mustDecodeJSON(t, recorder, &filesResponse)
	testkit.Requiref(t, len(filesResponse.Files) == 2, "expected 2 files, got %d", len(filesResponse.Files))
	testkit.Equal(t, filesResponse.Files[0].Content, "providers: []")
}

func TestPatchAppEnvAndRestartCreateDeployOperations(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"OLD": "1"}})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/env", apiKey, map[string]any{"set": map[string]string{"OLD": "3", "NEW": "2"}, "delete": []string{"MISSING"}})
	mustStatus(t, recorder, http.StatusAccepted)
	var patchResponse struct {
		Env            map[string]string     `json:"env"`
		Operation      model.Operation       `json:"operation"`
		ReleaseAttempt *model.ReleaseAttempt `json:"release_attempt"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.Operation.DesiredSpec != nil, "expected desired spec in deploy operation")
	testkit.Equal(t, patchResponse.Operation.DesiredSpec.Env["NEW"], apiRedactedSecretValue)
	testkit.Equal(t, patchResponse.Env["OLD"], "3")
	testkit.Require(t, patchResponse.ReleaseAttempt != nil, "expected env patch release attempt")
	testkit.Requiref(t, patchResponse.ReleaseAttempt.TriggerType == model.ReleaseAttemptTriggerEnvPatch, "expected env_patch release attempt, got %+v", patchResponse.ReleaseAttempt)
	testkit.Requiref(t, patchResponse.ReleaseAttempt.RootOperationID == patchResponse.Operation.ID, "expected release attempt to reference deploy operation %s, got %+v", patchResponse.Operation.ID, patchResponse.ReleaseAttempt)
	testkit.Requiref(t, patchResponse.ReleaseAttempt.DesiredSource["values"] == "redacted", "expected env patch desired source to redact values, got %+v", patchResponse.ReleaseAttempt.DesiredSource)
	releaseTimeline := testkit.Must(s.ListReleaseTimeline(app.TenantID, false, patchResponse.ReleaseAttempt.ID))(t)
	testkit.Requiref(t, len(releaseTimeline) >= 2, "expected env patch release timeline, got %+v", releaseTimeline)
	completeNextManagedOperation(t, s)
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	var envResponse struct {
		Env map[string]string `json:"env"`
	}
	mustDecodeJSON(t, recorder, &envResponse)
	testkit.Equal(t, envResponse.Env["OLD"], "3")
	testkit.Equal(t, envResponse.Env["NEW"], "2")
	recorder = mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/restart", apiKey, map[string]any{}, http.StatusAccepted)
	var restartResponse struct {
		RestartToken string          `json:"restart_token"`
		Operation    model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &restartResponse)
	testkit.Require(t, restartResponse.RestartToken != "", "expected restart token")
	testkit.Require(t, !(restartResponse.Operation.DesiredSpec == nil || restartResponse.Operation.DesiredSpec.RestartToken == ""), "expected restart token in desired spec")
	completeNextManagedOperation(t, s)
	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Require(t, updatedApp.Spec.RestartToken != "", "expected restart token to persist on app spec")
}

func TestAppEnvReservesFugueInjectedNames(t *testing.T) {
	t.Parallel()
	_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Env: map[string]string{
			"APP_ENV":                          "prod",
			"FUGUE_API_URL":                    "https://api.internal",
			"FUGUE_TOKEN":                      "runtime-token",
			"FUGUE_OBSERVABILITY_ENDPOINT":     "http://telemetry-agent:7834",
			"OTEL_EXPORTER_OTLP_ENDPOINT":      "http://telemetry-agent:7834",
			"FUGUE_OBSERVABILITY_TENANT_ID":    "tenant_demo",
			"FUGUE_OBSERVABILITY_PROJECT_ID":   "project_demo",
			"FUGUE_OBSERVABILITY_APP_ID":       "app_demo",
			"FUGUE_OBSERVABILITY_RUNTIME_ID":   "runtime_demo",
			"FUGUE_OBSERVABILITY_SERVICE_NAME": "demo",
			"FUGUE_ONLY":                       "user-defined",
			"FUGUE_APP_NAME":                   "runtime-name",
		},
	})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	var envResponse struct {
		Env     map[string]string   `json:"env"`
		Entries []model.AppEnvEntry `json:"entries"`
	}
	mustDecodeJSON(t, recorder, &envResponse)
	testkit.Equal(t, envResponse.Env["APP_ENV"], "prod")
	testkit.Equal(t, envResponse.Env["FUGUE_ONLY"], "user-defined")
	for _, key := range []string{"FUGUE_API_URL", "FUGUE_TOKEN", "FUGUE_APP_NAME", "FUGUE_OBSERVABILITY_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT", "FUGUE_OBSERVABILITY_TENANT_ID", "FUGUE_OBSERVABILITY_PROJECT_ID", "FUGUE_OBSERVABILITY_APP_ID", "FUGUE_OBSERVABILITY_RUNTIME_ID", "FUGUE_OBSERVABILITY_SERVICE_NAME"} {
		testkit.Equal(t, envResponse.Env[key], "")
		for _, entry := range envResponse.Entries {
			testkit.Requiref(t, entry.Key != key, "expected injected env %s to be omitted from entries, got %+v", key, entry)
		}
	}
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/env", apiKey, map[string]any{"set": map[string]string{"FUGUE_TOKEN": "manual"}})
	mustStatus(t, recorder, http.StatusBadRequest)
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/env", apiKey, map[string]any{"set": map[string]string{"FUGUE_ONLY": "updated"}})
	mustStatus(t, recorder, http.StatusAccepted)
	var patchResponse struct {
		Env       map[string]string `json:"env"`
		Operation model.Operation   `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Equal(t, patchResponse.Env["FUGUE_ONLY"], "updated")
	testkit.Require(t, patchResponse.Operation.DesiredSpec != nil, "expected desired spec")
	testkit.Equal(t, patchResponse.Operation.DesiredSpec.Env["FUGUE_TOKEN"], "")
}

func TestStripFugueInjectedAppEnvDetailsOmitsLegacyEntries(t *testing.T) {
	t.Parallel()
	details := stripFugueInjectedAppEnvDetails(appEnvDetails{
		Env: map[string]string{
			"APP_ENV":                          "prod",
			"FUGUE_API_URL":                    "https://api.internal",
			"FUGUE_TOKEN":                      "runtime-token",
			"FUGUE_OBSERVABILITY_ENDPOINT":     "http://telemetry-agent:7834",
			"OTEL_EXPORTER_OTLP_ENDPOINT":      "http://telemetry-agent:7834",
			"FUGUE_OBSERVABILITY_TENANT_ID":    "tenant_demo",
			"FUGUE_OBSERVABILITY_PROJECT_ID":   "project_demo",
			"FUGUE_OBSERVABILITY_APP_ID":       "app_demo",
			"FUGUE_OBSERVABILITY_RUNTIME_ID":   "runtime_demo",
			"FUGUE_OBSERVABILITY_SERVICE_NAME": "demo",
			"FUGUE_ONLY":                       "user-defined",
			"FUGUE_APP_NAME":                   "demo",
		},
		Entries: []model.AppEnvEntry{
			{Key: "APP_ENV", Value: "prod", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_API_URL", Value: "https://api.internal", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_TOKEN", Value: "runtime-token", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_OBSERVABILITY_ENDPOINT", Value: "http://telemetry-agent:7834", Source: "app", SourceRef: "spec.env"},
			{Key: "OTEL_EXPORTER_OTLP_ENDPOINT", Value: "http://telemetry-agent:7834", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_OBSERVABILITY_TENANT_ID", Value: "tenant_demo", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_OBSERVABILITY_PROJECT_ID", Value: "project_demo", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_OBSERVABILITY_APP_ID", Value: "app_demo", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_OBSERVABILITY_RUNTIME_ID", Value: "runtime_demo", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_OBSERVABILITY_SERVICE_NAME", Value: "demo", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_ONLY", Value: "user-defined", Source: "app", SourceRef: "spec.env"},
			{Key: "FUGUE_APP_NAME", Value: "demo", Source: "app", SourceRef: "spec.env"},
		},
	})
	testkit.Equal(t, details.Env["APP_ENV"], "prod")
	testkit.Equal(t, details.Env["FUGUE_ONLY"], "user-defined")
	for _, key := range []string{"FUGUE_API_URL", "FUGUE_TOKEN", "FUGUE_APP_NAME", "FUGUE_OBSERVABILITY_ENDPOINT", "OTEL_EXPORTER_OTLP_ENDPOINT", "FUGUE_OBSERVABILITY_TENANT_ID", "FUGUE_OBSERVABILITY_PROJECT_ID", "FUGUE_OBSERVABILITY_APP_ID", "FUGUE_OBSERVABILITY_RUNTIME_ID", "FUGUE_OBSERVABILITY_SERVICE_NAME"} {
		testkit.Equal(t, details.Env[key], "")
		for _, entry := range details.Entries {
			testkit.Requiref(t, entry.Key != key, "expected injected env entry %s to be omitted, got %+v", key, entry)
		}
	}
}

func TestPatchAppEnvAndRestartRecoverFailedImportedAppDesiredState(t *testing.T) {
	t.Parallel()
	stateStore, server, apiKey, app, recoveredImage, recoveredSource := setupFailedImportedAppRecoveryServer(t)
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID+"/env", apiKey, map[string]any{"set": map[string]string{"FIXED": "1"}})
	mustStatus(t, recorder, http.StatusAccepted)
	var patchResponse struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.Operation.DesiredSpec != nil, "expected desired spec in recovered deploy operation")
	testkit.Equal(t, patchResponse.Operation.DesiredSpec.Image, recoveredImage)
	testkit.Equal(t, patchResponse.Operation.DesiredSpec.Env["BROKEN"], apiRedactedSecretValue)
	testkit.Equal(t, patchResponse.Operation.DesiredSpec.Env["FIXED"], apiRedactedSecretValue)
	testkit.Require(t, patchResponse.Operation.DesiredSource != nil, "expected desired source in recovered deploy operation")
	testkit.Equal(t, patchResponse.Operation.DesiredSource.ResolvedImageRef, recoveredSource.ResolvedImageRef)
	persistedPatch := testkit.Must(stateStore.GetOperation(patchResponse.Operation.ID))(t)
	if persistedPatch.DesiredSpec == nil || persistedPatch.DesiredSpec.Env["BROKEN"] != "1" || persistedPatch.DesiredSpec.Env["FIXED"] != "1" {
		t.Fatalf("persisted patch operation lost recovered desired env: %+v", persistedPatch.DesiredSpec)
	}
	recorder = mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/restart", apiKey, map[string]any{}, http.StatusAccepted)
	var restartResponse struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &restartResponse)
	testkit.Require(t, restartResponse.Operation.DesiredSpec != nil, "expected desired spec on restart operation")
	testkit.Equal(t, restartResponse.Operation.DesiredSpec.Image, recoveredImage)
	testkit.Equal(t, restartResponse.Operation.DesiredSpec.Env["FIXED"], apiRedactedSecretValue)
	testkit.Requiref(t, restartResponse.Operation.DesiredSpec.RestartToken == apiRedactedSecretValue, "expected restart token to be redacted, got %q", restartResponse.Operation.DesiredSpec.RestartToken)
	testkit.Require(t, restartResponse.Operation.DesiredSource != nil, "expected desired source on restart operation")
	testkit.Equal(t, restartResponse.Operation.DesiredSource.ResolvedImageRef, recoveredSource.ResolvedImageRef)
	persistedRestart := testkit.Must(stateStore.GetOperation(restartResponse.Operation.ID))(t)
	if persistedRestart.DesiredSpec == nil || persistedRestart.DesiredSpec.Env["FIXED"] != "1" || persistedRestart.DesiredSpec.RestartToken == "" {
		t.Fatalf("persisted restart operation lost recovered desired state: %+v", persistedRestart.DesiredSpec)
	}
}

func TestGetAppEnvRecoversFailedImportedAppDesiredState(t *testing.T) {
	t.Parallel()
	_, server, apiKey, app, _, _ := setupFailedImportedAppRecoveryServer(t)
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	var envResponse struct {
		Env map[string]string `json:"env"`
	}
	mustDecodeJSON(t, recorder, &envResponse)
	testkit.Equal(t, envResponse.Env["BASE"], "1")
	testkit.Equal(t, envResponse.Env["BROKEN"], "1")
}

func TestRestartAppRejectsBlankDeployableImage(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Blank Image Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app := testkit.Must(s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Replicas: 1, RuntimeID: "runtime_managed_shared"}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "ghcr.io/example/demo:latest"}, model.AppRoute{}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/restart", apiKey, map[string]any{}, http.StatusConflict)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "app has no deployable image"), "expected conflict to mention missing deployable image, got body=%s", recorder.Body.String())
	ops := testkit.Must(s.ListOperationsByApp(app.TenantID, false, app.ID))(t)
	testkit.Requiref(t, len(ops) == 0, "expected no operations to be queued, got %d", len(ops))
}

func TestPatchAppImageMirrorLimitUpdatesAppWithoutDeployOperation(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID, apiKey, nil, http.StatusOK)
	var getResponse struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &getResponse)
	testkit.Equal(t, getResponse.App.Spec.ImageMirrorLimit, model.DefaultAppImageMirrorLimit)
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"image_mirror_limit": 3})
	mustStatus(t, recorder, http.StatusOK)
	var patchResponse struct {
		AlreadyCurrent bool      `json:"already_current"`
		App            model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected patch response to report a change")
	testkit.Equal(t, patchResponse.App.Spec.ImageMirrorLimit, 3)
	ops := testkit.Must(s.ListOperations("", true))(t)
	testkit.Requiref(t, len(ops) == 0, "expected no deploy operations for image mirror limit patch, got %d", len(ops))
	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Equal(t, updatedApp.Spec.ImageMirrorLimit, 3)
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"image_mirror_limit": 3})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.AlreadyCurrent, "expected repeated patch response to report already_current")
}

func TestPatchAppRightSizingUpdatesControlPlanePolicyWithoutDeployOperation(t *testing.T) {
	t.Parallel()
	s, server, _, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", RightSizing: &model.AppRightSizingSpec{Mode: model.AppRightSizingModeAuto, WindowHours: 168, MinSamples: 12}})
	apiKey := resourceAdministratorTestKey(t, s)
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"right_sizing": map[string]any{"mode": model.AppRightSizingModeRecommend, "window_hours": 24, "min_samples": 6}})
	mustStatus(t, recorder, http.StatusOK)
	var patchResponse struct {
		AlreadyCurrent bool             `json:"already_current"`
		App            model.App        `json:"app"`
		Operation      *model.Operation `json:"operation,omitempty"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected right-sizing policy patch to report a change")
	if patchResponse.Operation != nil {
		t.Fatalf("right-sizing policy-only patch must not create a deploy operation: %+v", patchResponse.Operation)
	}
	if got := patchResponse.App.Spec.RightSizing; got == nil || got.Mode != model.AppRightSizingModeRecommend || got.WindowHours != 24 || got.MinSamples != 6 {
		t.Fatalf("unexpected right-sizing policy in response: %+v", got)
	}
	ops := testkit.Must(s.ListOperationsByApp(app.TenantID, false, app.ID))(t)
	testkit.Requiref(t, len(ops) == 0, "right-sizing policy-only patch must not queue workload operations: %+v", ops)
	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	if got := updatedApp.Spec.RightSizing; got == nil || got.Mode != model.AppRightSizingModeRecommend || got.WindowHours != 24 || got.MinSamples != 6 {
		t.Fatalf("unexpected stored right-sizing policy: %+v", got)
	}
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"right_sizing": map[string]any{"mode": model.AppRightSizingModeRecommend, "window_hours": 24, "min_samples": 6}})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.AlreadyCurrent, "expected repeated right-sizing policy patch to report already_current")
}

func TestPatchAppTerminationGracePeriodQueuesDeployOperation(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"termination_grace_period_seconds": 2100})
	mustStatus(t, recorder, http.StatusOK)
	var patchResponse struct {
		AlreadyCurrent bool            `json:"already_current"`
		Operation      model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected termination grace period patch to report a change")
	testkit.Require(t, patchResponse.Operation.ID != "", "expected deploy operation in patch response")
	op := testkit.Must(s.GetOperation(patchResponse.Operation.ID))(t)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on deploy operation")
	testkit.Equal(t, op.DesiredSpec.TerminationGracePeriodSeconds, 2100)
	completeNextManagedOperation(t, s)
	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Equal(t, updatedApp.Spec.TerminationGracePeriodSeconds, 2100)
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"termination_grace_period_seconds": 2100})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.AlreadyCurrent, "expected repeated termination grace period patch to report already_current")
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"termination_grace_period_seconds": model.MaxAppTerminationGracePeriodSeconds + 1})
	mustStatus(t, recorder, http.StatusBadRequest)
}

func TestPatchAppStartupCommandQueuesDeployOperation(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	startupCommand := "npm run start"
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"startup_command": startupCommand})
	mustStatus(t, recorder, http.StatusOK)
	var patchResponse struct {
		AlreadyCurrent bool            `json:"already_current"`
		App            model.App       `json:"app"`
		Operation      model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected startup command patch to report a change")
	testkit.Require(t, patchResponse.Operation.ID != "", "expected deploy operation in patch response")
	testkit.Requiref(t, len(patchResponse.App.Spec.Command) == 0, "expected response app to remain unchanged until deploy completes, got %#v", patchResponse.App.Spec.Command)
	op := testkit.Must(s.GetOperation(patchResponse.Operation.ID))(t)
	testkit.Requiref(t, op.Type == model.OperationTypeDeploy, "expected deploy operation, got %q", op.Type)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on deploy operation")
	testkit.Requiref(t, !(len(op.DesiredSpec.Command) != 3 || op.DesiredSpec.Command[0] != "sh" || op.DesiredSpec.Command[1] != "-lc" || op.DesiredSpec.Command[2] != startupCommand), "expected desired spec command to wrap startup command, got %#v", op.DesiredSpec.Command)
	completeNextManagedOperation(t, s)
	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Requiref(t, !(len(updatedApp.Spec.Command) != 3 || updatedApp.Spec.Command[0] != "sh" || updatedApp.Spec.Command[1] != "-lc" || updatedApp.Spec.Command[2] != startupCommand), "expected stored command to wrap startup command, got %#v", updatedApp.Spec.Command)
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"startup_command": startupCommand})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.AlreadyCurrent, "expected repeated startup command patch to report already_current")
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"startup_command": ""})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected clearing startup command to report a change")
	testkit.Require(t, patchResponse.Operation.ID != "", "expected deploy operation when clearing startup command")
	op = testkit.Must(s.GetOperation(patchResponse.Operation.ID))(t)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec when clearing startup command")
	testkit.Requiref(t, len(op.DesiredSpec.Command) == 0, "expected cleared startup command to remove command, got %#v", op.DesiredSpec.Command)
	completeNextManagedOperation(t, s)
	updatedApp = testkit.Must(s.GetApp(app.ID))(t)
	testkit.Requiref(t, len(updatedApp.Spec.Command) == 0, "expected cleared startup command to persist, got %#v", updatedApp.Spec.Command)
}

func TestPatchAppPersistentStorageQueuesCombinedDeployOperation(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	startupCommand := "npm run start"
	requestBody := map[string]any{"startup_command": startupCommand, "persistent_storage": map[string]any{"mounts": []map[string]any{{"kind": "directory", "path": "/var/lib/data"}, {"kind": "file", "path": "/srv/config.json", "seed_content": "{\"enabled\":true}"}}}}
	recorder := mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, requestBody, http.StatusOK)
	var patchResponse struct {
		AlreadyCurrent bool            `json:"already_current"`
		App            model.App       `json:"app"`
		Operation      model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected persistent storage patch to report a change")
	testkit.Require(t, patchResponse.Operation.ID != "", "expected deploy operation for persistent storage patch")
	if patchResponse.App.Spec.PersistentStorage != nil {
		t.Fatalf("expected response app persistent storage to stay unchanged until deploy completes, got %+v", patchResponse.App.Spec.PersistentStorage)
	}
	testkit.Requiref(t, len(patchResponse.App.Spec.Command) == 0, "expected response app command to stay unchanged until deploy completes, got %#v", patchResponse.App.Spec.Command)
	op := testkit.Must(s.GetOperation(patchResponse.Operation.ID))(t)
	testkit.Requiref(t, op.Type == model.OperationTypeDeploy, "expected deploy operation, got %q", op.Type)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on persistent storage patch operation")
	testkit.Requiref(t, !(len(op.DesiredSpec.Command) != 3 || op.DesiredSpec.Command[0] != "sh" || op.DesiredSpec.Command[1] != "-lc" || op.DesiredSpec.Command[2] != startupCommand), "expected desired spec command to wrap startup command, got %#v", op.DesiredSpec.Command)
	if op.DesiredSpec.PersistentStorage == nil || len(op.DesiredSpec.PersistentStorage.Mounts) != 2 {
		t.Fatalf("expected desired persistent storage mounts, got %+v", op.DesiredSpec.PersistentStorage)
	}
	testkit.Equal(t, op.DesiredSpec.PersistentStorage.Mode, model.AppPersistentStorageModeMovableRWO)
	testkit.Equal(t, op.DesiredSpec.PersistentStorage.StorageClassName, defaultImportedMovableRWOStorageClassName)
	testkit.Equal(t, op.DesiredSpec.PersistentStorage.Mounts[0].Mode, 0o755)
	testkit.Equal(t, op.DesiredSpec.PersistentStorage.Mounts[1].Mode, 0o644)
	testkit.Equal(t, op.DesiredSpec.PersistentStorage.Mounts[1].SeedContent, "{\"enabled\":true}")
	ops := testkit.Must(s.ListOperations("", true))(t)
	testkit.Requiref(t, len(ops) == 1, "expected a single combined deploy operation, got %d", len(ops))
	completeNextManagedOperation(t, s)
	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Requiref(t, !(len(updatedApp.Spec.Command) != 3 || updatedApp.Spec.Command[0] != "sh" || updatedApp.Spec.Command[1] != "-lc" || updatedApp.Spec.Command[2] != startupCommand), "expected stored command to wrap startup command, got %#v", updatedApp.Spec.Command)
	if updatedApp.Spec.PersistentStorage == nil || len(updatedApp.Spec.PersistentStorage.Mounts) != 2 {
		t.Fatalf("expected stored persistent storage mounts, got %+v", updatedApp.Spec.PersistentStorage)
	}
	testkit.Equal(t, updatedApp.Spec.PersistentStorage.Mode, model.AppPersistentStorageModeMovableRWO)
	testkit.Equal(t, updatedApp.Spec.PersistentStorage.StorageClassName, defaultImportedMovableRWOStorageClassName)
	recorder = mustJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, requestBody, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, patchResponse.AlreadyCurrent, "expected repeated persistent storage patch to report already_current")
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"persistent_storage": map[string]any{"mounts": []map[string]any{}}})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected clearing persistent storage to report a change")
	testkit.Require(t, patchResponse.Operation.ID != "", "expected deploy operation when clearing persistent storage")
	op = testkit.Must(s.GetOperation(patchResponse.Operation.ID))(t)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on clear persistent storage operation")
	if op.DesiredSpec.PersistentStorage != nil {
		t.Fatalf("expected persistent storage to be cleared in desired spec, got %+v", op.DesiredSpec.PersistentStorage)
	}
	testkit.Requiref(t, !(len(op.DesiredSpec.Command) != 3 || op.DesiredSpec.Command[0] != "sh" || op.DesiredSpec.Command[1] != "-lc" || op.DesiredSpec.Command[2] != startupCommand), "expected startup command to remain unchanged when clearing persistent storage, got %#v", op.DesiredSpec.Command)
	completeNextManagedOperation(t, s)
	updatedApp = testkit.Must(s.GetApp(app.ID))(t)
	if updatedApp.Spec.PersistentStorage != nil {
		t.Fatalf("expected persistent storage to be cleared, got %+v", updatedApp.Spec.PersistentStorage)
	}
}

func TestPatchAppPersistentStorageRejectsShrink(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1,
		RuntimeID:         "runtime_managed_shared",
		PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: defaultImportedMovableRWOStorageClassName, StorageSize: "256Mi", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/var/lib/data"}}},
	})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"image_mirror_limit": 17, "persistent_storage": map[string]any{"mode": model.AppPersistentStorageModeMovableRWO, "storage_size": "128Mi", "mounts": []map[string]any{{"kind": "directory", "path": "/var/lib/data"}}}})
	testkit.Requiref(t, !(recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), "cannot be shrunk")), "expected storage shrink rejection, got %d body=%s", recorder.Code, recorder.Body.String())
	unchanged, err := s.GetApp(app.ID)
	testkit.Requiref(t, !(err != nil || unchanged.Spec.ImageMirrorLimit != app.Spec.ImageMirrorLimit), "rejected shrink partially changed settings: %+v err=%v", unchanged.Spec, err)
	ops, err := s.ListOperationsByApp(app.TenantID, false, app.ID)
	testkit.Requiref(t, !(err != nil || len(ops) != 0), "rejected shrink queued operations: %+v err=%v", ops, err)
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"persistent_storage": map[string]any{"mounts": []map[string]any{{"kind": "directory", "path": "/new-data"}}}})
	mustStatus(t, recorder, http.StatusOK)
	ops, err = s.ListOperationsByApp(app.TenantID, false, app.ID)
	testkit.Requiref(t, !(err != nil || len(ops) != 1 || ops[0].DesiredSpec.PersistentStorage.StorageSize != "256Mi"), "omitted size lost allocation: %+v err=%v", ops, err)
}

func TestAppStorageUpdateRejectsShrinkThroughDeployAndUpload(t *testing.T) {
	for _, endpoint := range []string{"deploy", "upload"} {
		t.Run(endpoint, func(t *testing.T) {
			s, server, key, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
				PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: defaultImportedMovableRWOStorageClassName, StorageSize: "256Mi", Mounts: []model.AppPersistentStorageMount{{Path: "/data", Kind: model.AppPersistentStorageMountKindDirectory}}},
			})
			desired := cloneAppSpec(app.Spec)
			desired.PersistentStorage.StorageSize = "128Mi"
			var recorder *httptest.ResponseRecorder
			if endpoint == "deploy" {
				recorder = performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", key, map[string]any{"spec": desired})
			} else {
				body, contentType := newImportUploadMultipartBody(t, importUploadRequest{AppID: app.ID, BuildStrategy: model.AppBuildStrategyStaticSite, PersistentStorage: desired.PersistentStorage}, "demo.tgz", mustTarGz(t, map[string]string{"index.html": "demo"}))
				req := httptest.NewRequest(http.MethodPost, "/v1/apps/import-upload", body)
				req.Header.Set("Authorization", "Bearer "+key)
				req.Header.Set("Content-Type", contentType)
				recorder = httptest.NewRecorder()
				server.Handler().ServeHTTP(recorder, req)
			}
			testkit.Requiref(t, !(recorder.Code != http.StatusBadRequest || !strings.Contains(recorder.Body.String(), "cannot be shrunk")), "shrink accepted: %d %s", recorder.Code, recorder.Body.String())
			ops, err := s.ListOperationsByApp(app.TenantID, false, app.ID)
			testkit.Requiref(t, !(err != nil || len(ops) != 0), "shrink queued operations: %+v err=%v", ops, err)
		})
	}
}

func TestPatchAppVolumeReplicationQueuesDeployOperation(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", PersistentStorage: &model.AppPersistentStorageSpec{Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/var/lib/data"}}}})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"volume_replication": map[string]any{"mode": "scheduled", "schedule": "*/15 * * * *"}})
	mustStatus(t, recorder, http.StatusOK)
	var patchResponse struct {
		AlreadyCurrent bool            `json:"already_current"`
		Operation      model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected volume replication patch to report a change")
	testkit.Require(t, patchResponse.Operation.ID != "", "expected deploy operation for volume replication patch")
	op := testkit.Must(s.GetOperation(patchResponse.Operation.ID))(t)
	if op.DesiredSpec == nil || op.DesiredSpec.VolumeReplication == nil {
		t.Fatalf("expected desired volume replication spec, got %+v", op.DesiredSpec)
	}
	testkit.Equal(t, op.DesiredSpec.VolumeReplication.Mode, model.AppVolumeReplicationModeScheduled)
	testkit.Equal(t, op.DesiredSpec.VolumeReplication.Schedule, "*/15 * * * *")
	completeNextManagedOperation(t, s)
	updatedApp := testkit.Must(s.GetApp(app.ID))(t)
	if updatedApp.Spec.VolumeReplication == nil || updatedApp.Spec.VolumeReplication.Mode != model.AppVolumeReplicationModeScheduled {
		t.Fatalf("expected stored volume replication spec, got %+v", updatedApp.Spec.VolumeReplication)
	}
	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, apiKey, map[string]any{"volume_replication": map[string]any{"mode": "disabled"}})
	mustStatus(t, recorder, http.StatusOK)
	mustDecodeJSON(t, recorder, &patchResponse)
	testkit.Require(t, !patchResponse.AlreadyCurrent, "expected disabling volume replication to report a change")
	op = testkit.Must(s.GetOperation(patchResponse.Operation.ID))(t)
	testkit.Require(t, op.DesiredSpec != nil, "expected desired spec on disable volume replication operation")
	if op.DesiredSpec.VolumeReplication != nil {
		t.Fatalf("expected desired volume replication to be cleared, got %+v", op.DesiredSpec.VolumeReplication)
	}
}

func TestGetAppEnvMergesBindingEnvAndAppEnvOverrides(t *testing.T) {
	t.Parallel()
	_, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"DB_HOST": "override-db.internal", "LOG_LEVEL": "debug"}, Postgres: &model.AppPostgresSpec{Database: "demo", User: "root", Password: "secret"}})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	var response struct {
		Env     map[string]string   `json:"env"`
		Entries []model.AppEnvEntry `json:"entries"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Equal(t, response.Env["DB_TYPE"], "postgres")
	testkit.Equal(t, response.Env["DB_HOST"], "override-db.internal")
	testkit.Equal(t, response.Env["DB_USER"], "root")
	testkit.Equal(t, response.Env["DB_NAME"], "demo")
	testkit.Equal(t, response.Env["LOG_LEVEL"], "debug")
	byKey := make(map[string]model.AppEnvEntry, len(response.Entries))
	for _, entry := range response.Entries {
		byKey[entry.Key] = entry
	}
	if entry := byKey["DB_HOST"]; entry.Source != "app" || entry.SourceRef != "spec.env" {
		t.Fatalf("expected DB_HOST source app/spec.env, got %+v", entry)
	}
	if entry := byKey["DB_HOST"]; len(entry.Overrides) == 0 {
		t.Fatalf("expected DB_HOST overrides metadata, got %+v", entry)
	}
	if entry := byKey["DB_USER"]; entry.Source == "" {
		t.Fatalf("expected DB_USER source metadata, got %+v", entry)
	}
}

func TestGetImportedAppEnvMergesBindingEnvWithoutRecovery(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Imported Config Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.read"})
	app := testkit.Must(s.CreateImportedApp(
		tenant.ID,
		project.ID,
		"demo",
		"",
		model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"DB_HOST": "override-db.internal", "LOG_LEVEL": "debug"}, Postgres: &model.AppPostgresSpec{Database: "demo", User: "root", Password: "secret"}},
		model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "ghcr.io/example/demo:latest"},
		model.AppRoute{},
	))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	var response struct {
		Env map[string]string `json:"env"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Equal(t, response.Env["DB_TYPE"], "postgres")
	testkit.Equal(t, response.Env["DB_HOST"], "override-db.internal")
	testkit.Equal(t, response.Env["DB_USER"], "root")
	testkit.Equal(t, response.Env["DB_NAME"], "demo")
	testkit.Equal(t, response.Env["LOG_LEVEL"], "debug")
}

func TestUpsertAndDeleteAppFilesCreateDeployOperations(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Files: []model.AppFile{{Path: "/home/api.yaml", Content: "providers: []", Secret: true, Mode: 0o600}}})
	recorder := performJSONRequest(t, server, http.MethodPut, "/v1/apps/"+app.ID+"/files", apiKey, map[string]any{"files": []map[string]any{{"path": "/home/api.yaml", "content": "providers:\n  - gemini", "secret": true, "mode": 0o600}, {"path": "/srv/banner.txt", "content": "hello", "mode": 0o644}}})
	mustStatus(t, recorder, http.StatusAccepted)
	var upsertResponse struct {
		Files     []model.AppFile `json:"files"`
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &upsertResponse)
	testkit.Requiref(t, len(upsertResponse.Files) == 2, "expected 2 files after upsert, got %d", len(upsertResponse.Files))
	testkit.Require(t, !(upsertResponse.Operation.DesiredSpec == nil || len(upsertResponse.Operation.DesiredSpec.Files) != 2), "expected desired spec with 2 files")
	completeNextManagedOperation(t, s)
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/files", apiKey, nil, http.StatusOK)
	var filesResponse struct {
		Files []model.AppFile `json:"files"`
	}
	mustDecodeJSON(t, recorder, &filesResponse)
	testkit.Requiref(t, len(filesResponse.Files) == 2, "expected 2 files after deploy, got %d", len(filesResponse.Files))
	testkit.Equal(t, filesResponse.Files[0].Content, "providers:\n  - gemini")
	recorder = mustJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID+"/files?path=/srv/banner.txt", apiKey, nil, http.StatusAccepted)
	completeNextManagedOperation(t, s)
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/files", apiKey, nil, http.StatusOK)
	mustDecodeJSON(t, recorder, &filesResponse)
	testkit.Requiref(t, len(filesResponse.Files) == 1, "expected 1 file after delete, got %d", len(filesResponse.Files))
	if filesResponse.Files[0].Path != "/home/api.yaml" {
		t.Fatalf("unexpected remaining file path %q", filesResponse.Files[0].Path)
	}
}

func TestDeleteAppIsIdempotentAndHiddenFromAppListWhileDeleting(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	recorder := mustJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID, apiKey, nil, http.StatusAccepted)
	var firstDelete struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &firstDelete)
	testkit.Require(t, firstDelete.Operation.ID != "", "expected delete operation id")
	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps", apiKey, nil, http.StatusOK)
	var listResponse struct {
		Apps []model.App `json:"apps"`
	}
	mustDecodeJSON(t, recorder, &listResponse)
	testkit.Requiref(t, len(listResponse.Apps) == 0, "expected deleting app to be hidden from app list, got %+v", listResponse.Apps)
	recorder = mustJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID, apiKey, nil, http.StatusAccepted)
	var secondDelete struct {
		AlreadyDeleting bool            `json:"already_deleting"`
		Operation       model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &secondDelete)
	testkit.Require(t, secondDelete.AlreadyDeleting, "expected already_deleting=true")
	testkit.Requiref(t, secondDelete.Operation.ID == firstDelete.Operation.ID, "expected repeated delete to return same operation %q, got %q", firstDelete.Operation.ID, secondDelete.Operation.ID)
	ops := testkit.Must(s.ListOperations("", true))(t)
	testkit.Requiref(t, len(ops) == 1, "expected exactly one delete operation, got %d", len(ops))
}

func TestForceDeletePurgesFailedImportedApp(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app, _, _ := setupFailedImportedAppRecoveryServer(t)
	recorder := performJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID+"?force=true", apiKey, nil)
	mustStatus(t, recorder, http.StatusAccepted)
	var response struct {
		Deleted bool `json:"deleted"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, response.Deleted, "expected deleted=true")
	testkit.ErrIs(t, testkit.Err(s.GetApp(app.ID)), store.ErrNotFound, "expected app to be purged")
}

func TestForceDeleteFailsActiveDeployAndQueuesDelete(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared"})
	nextSpec := app.Spec
	nextSpec.Image = "ghcr.io/example/demo:next"
	deployOp := testkit.Must(s.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &nextSpec}))(t)
	if _, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate); err != nil {
		t.Fatalf("claim deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected deploy operation to be claimable")
	}
	recorder := performJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID+"?force=true", apiKey, nil)
	mustStatus(t, recorder, http.StatusAccepted)
	var response struct {
		Deleted   bool            `json:"deleted"`
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Require(t, !response.Deleted, "expected delete to be queued, not immediate")
	testkit.Requiref(t, response.Operation.Type == model.OperationTypeDelete, "expected delete operation response, got %+v", response.Operation)
	failedDeploy := testkit.Must(s.GetOperation(deployOp.ID))(t)
	testkit.Requiref(t, failedDeploy.Status == model.OperationStatusFailed, "expected failed deploy status, got %q", failedDeploy.Status)
	storedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Equal(t, storedApp.Status.Phase, "deleting")
	testkit.ErrIs(t, testkit.Err(storetest.Complete(s, deployOp.ID, "/tmp/deploy.yaml", "done")), store.ErrConflict, "expected complete failed deploy to conflict")
}

func TestForceDeleteBlocksActiveManagedPostgresResizeWithoutMutation(t *testing.T) {
	t.Parallel()
	s, server, apiKey, app := setupAppConfigTestServer(t, model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Postgres: &model.AppPostgresSpec{Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 256, CPULimitMilliCores: 200, MemoryLimitMebibytes: 384}}})
	app = testkit.Must(s.GetApp(app.ID))(t)
	var service model.BackingService
	for _, candidate := range app.BackingServices {
		if candidate.OwnerAppID == app.ID && candidate.Spec.Postgres != nil {
			service = candidate
			break
		}
	}
	if service.ID == "" || service.Spec.Postgres == nil || service.Spec.Postgres.Resources == nil {
		t.Fatalf("expected app-owned managed postgres service, got %+v", app.BackingServices)
	}
	targetResources := model.CloneResourceSpec(service.Spec.Postgres.RuntimeResources)
	if targetResources == nil {
		targetResources = model.CloneResourceSpec(service.Spec.Postgres.Resources)
	}
	resizeOp := testkit.Must(s.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDatabaseResize, AppID: app.ID, ServiceID: service.ID, DesiredSpec: &model.AppSpec{Postgres: &model.AppPostgresSpec{RuntimeResources: targetResources}}}))(t)
	if claimed, found, err := queuetest.Start(s.OperationQueue(), resizeOp); err != nil || !found || claimed.Status != model.OperationStatusRunning {
		t.Fatalf("claim resize operation: claimed=%+v found=%t err=%v", claimed, found, err)
	}
	recorder := performJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID+"?force=true", apiKey, nil)
	testkit.Requiref(t, !(recorder.Code != http.StatusConflict || !strings.Contains(recorder.Body.String(), managedPostgresResizeForceDeleteConflictMessage)), "expected exact resize conflict, got status=%d body=%s", recorder.Code, recorder.Body.String())
	storedResize := testkit.Must(s.GetOperation(resizeOp.ID))(t)
	testkit.Requiref(t, storedResize.Status == model.OperationStatusRunning, "force delete mutated resize operation: %+v", storedResize)
	testkit.NoErr(t, testkit.Err(s.GetApp(app.ID)), "force delete removed app despite resize fence")
	operations := testkit.Must(s.ListOperationsByApp(app.TenantID, false, app.ID))(t)
	for _, operation := range operations {
		testkit.Requiref(t, operation.Type != model.OperationTypeDelete, "force delete queued delete despite resize fence: %+v", operation)
	}
}

func setupAppConfigTestServer(t *testing.T, spec model.AppSpec) (*store.Store, *Server, string, model.App) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Config Test Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", spec))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.dnsResolver = fakeServiceResolver{} // These synthetic apps have no cluster DNS.
	return s, server, apiKey, app
}

func setupFailedImportedAppRecoveryServer(t *testing.T) (*store.Store, *Server, string, model.App, string, model.AppSource) {
	t.Helper()
	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Recovered Import Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app := testkit.Must(s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"BASE": "1"}}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "ghcr.io/example/demo:1.2.3"}, model.AppRoute{}))(t)
	importSpec := app.Spec
	importSource := *app.Source
	importOp := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeImport, AppID: app.ID, DesiredSpec: &importSpec, DesiredSource: &importSource}))(t)
	if _, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundImport); err != nil {
		t.Fatalf("claim import operation: %v", err)
	} else if !found {
		t.Fatal("expected import operation")
	}
	recoveredSpec := app.Spec
	recoveredSpec.Image = "registry.pull.example/fugue-apps/demo:image-abc123"
	recoveredSpec.Env = map[string]string{"BASE": "1", "BROKEN": "1"}
	recoveredSource := *app.Source
	recoveredSource.ResolvedImageRef = "registry.push.example/fugue-apps/demo:image-abc123"
	testkit.NoErr(t, testkit.Err(storetest.CompleteWithResult(s, importOp.ID, "/tmp/import.yaml", "imported", &recoveredSpec, &recoveredSource)), "complete import operation")
	failedDeploySpec := recoveredSpec
	failedDeployOp := testkit.Must(s.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &failedDeploySpec, DesiredSource: &recoveredSource}))(t)
	if _, found, err := queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate); err != nil {
		t.Fatalf("claim failed deploy operation: %v", err)
	} else if !found {
		t.Fatal("expected failed deploy operation")
	}
	testkit.NoErr(t, testkit.Err(queuetest.FailCurrent(s, failedDeployOp.ID, "runtime exited with code 3")), "fail deploy operation")
	storedApp := testkit.Must(s.GetApp(app.ID))(t)
	testkit.Requiref(t, storedApp.Spec.Image == "", "expected stored app image to remain empty after failed deploy, got %q", storedApp.Spec.Image)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	return s, server, apiKey, storedApp, recoveredSpec.Image, recoveredSource
}

func performJSONRequest(t *testing.T, server *Server, method, target, apiKey string, body any) *httptest.ResponseRecorder {
	t.Helper()
	if method == http.MethodPost && strings.HasPrefix(target, "/v1/edge/heartbeat") {
		if heartbeat, ok := body.(map[string]any); ok {
			clone := make(map[string]any, len(heartbeat)+3)
			for key, value := range heartbeat {
				clone[key] = value
			}
			edgeID, _ := clone["edge_id"].(string)
			groupID, _ := clone["edge_group_id"].(string)
			if _, _, err := server.store.GetEdgeNode(edgeID); errors.Is(err, store.ErrNotFound) {
				testkit.NoErr(t, testkit.Err2(server.store.UpdateEdgeHeartbeat(model.EdgeNode{ID: edgeID, EdgeGroupID: groupID, Status: model.EdgeHealthUnknown})), "create heartbeat test control identity")
			} else if err != nil {
				t.Fatalf("read heartbeat test control identity: %v", err)
			}
			if _, ok := clone["slot"]; !ok {
				clone["slot"] = model.EdgeSlotDirect
			}
			if _, ok := clone["instance_uid"]; !ok {
				clone["instance_uid"] = "test-" + edgeID
			}
			if _, ok := clone["release_epoch"]; !ok {
				clone["release_epoch"] = "test-" + groupID
			}
			body = clone
		}
	}
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		mustNoErr(t, err)
	}
	req := httptest.NewRequest(method, target, bytes.NewReader(payload))
	if !req.URL.IsAbs() {
		// Relative targets exercise the control plane even when example.com
		// is a verified application domain in the test database.
		req.Host = "localhost"
	}
	req.Header.Set("Authorization", "Bearer "+apiKey)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, req)
	return recorder
}

func mustDecodeJSON(t *testing.T, recorder *httptest.ResponseRecorder, dst any) {
	t.Helper()
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), dst))
}

// Compare the whole wire projection without making Go-specific time.Location
// pointers or nil/empty distinctions behind omitempty part of the contract.
func equalJSONProjection(t *testing.T, expected, actual any) bool {
	t.Helper()
	want := testkit.Must(json.Marshal(expected))(t)
	got := testkit.Must(json.Marshal(actual))(t)
	return bytes.Equal(want, got)
}

func completeNextManagedOperation(t *testing.T, s *store.Store) {
	t.Helper()
	op, found := testkit.Must2(queuetest.Claim(s.OperationQueue(), operationqueue.ForegroundActivate))(t)
	testkit.Require(t, found, "expected pending operation")
	testkit.NoErr(t, testkit.Err(storetest.Complete(s, op.ID, "/tmp/app.yaml", "done")), "complete managed operation")
}

func TestPatchAppPersistentStorageWriterPolicyPreservesExistingClaim(t *testing.T) {
	t.Parallel()
	storage := &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLonghornRWO, StorageSize: "5Gi", ClaimName: "existing-queue", Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/work", Mode: 0o755}}}
	for _, tc := range []struct {
		name       string
		replicas   int
		wantStatus int
	}{{name: "serving", replicas: 1, wantStatus: http.StatusConflict}, {name: "stopped", replicas: 0, wantStatus: http.StatusOK}} {
		t.Run(tc.name, func(t *testing.T) {
			st, server, key, app := setupAppConfigTestServer(t, model.AppSpec{Image: "registry.example/app:stable", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", PersistentStorage: storage})
			if tc.replicas == 0 {
				replicas := 0
				testkit.NoErr(t, testkit.Err(st.CreateOperation(model.Operation{Type: model.OperationTypeScale, TenantID: app.TenantID, AppID: app.ID, DesiredReplicas: &replicas})), "request stop")
				completeNextManagedOperation(t, st)
			}
			response := performJSONRequest(t, server, http.MethodPatch, "/v1/apps/"+app.ID, key, map[string]any{"persistent_storage": map[string]string{"writer_policy": model.AppStorageWriterPolicyExclusive}})
			testkit.Requiref(t, response.Code == tc.wantStatus, "status=%d want=%d body=%s", response.Code, tc.wantStatus, response.Body)
			if tc.replicas == 0 {
				completeNextManagedOperation(t, st)
				updated, err := st.GetApp(app.ID)
				want := *storage
				want.WriterPolicy = model.AppStorageWriterPolicyExclusive
				testkit.Requiref(t, !(err != nil || !appPersistentStorageEqual(updated.Spec.PersistentStorage, &want)), "expected existing storage with exclusive policy: got=%+v err=%v", updated.Spec.PersistentStorage, err)
			}
		})
	}
}
