package api

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

func resourceAdministratorTestKey(t *testing.T, stateStore *store.Store) string {
	t.Helper()
	_, key, err := stateStore.CreateAPIKey("", "platform resources", []string{"platform.admin"})
	if err != nil {
		t.Fatal(err)
	}
	return key
}

func TestTenantResourceSpecKeepsPlatformAllocation(t *testing.T) {
	current := model.AppSpec{
		Resources:   &model.ResourceSpec{CPUMilliCores: 50, MemoryMebibytes: 128, MemoryLimitMebibytes: 256},
		RightSizing: &model.AppRightSizingSpec{Mode: model.AppRightSizingModeAuto, WindowHours: 168, MinSamples: 12},
		Postgres: &model.AppPostgresSpec{
			Resources:        &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 512},
			RuntimeResources: &model.ResourceSpec{CPUMilliCores: 120, MemoryMebibytes: 640},
		},
	}
	proposed := model.AppSpec{
		Image:    "example/app:next",
		Replicas: 2,
		Postgres: &model.AppPostgresSpec{Database: "app"},
	}
	if !acceptTenantResourceSpec(httptest.NewRecorder(), &proposed, current, "spec") {
		t.Fatal("omitting Fugue's resource fields must be allowed")
	}
	if !resourceSpecsEqual(proposed.Resources, current.Resources) ||
		!appRightSizingEqual(proposed.RightSizing, current.RightSizing) ||
		!resourceSpecsEqual(proposed.Postgres.Resources, current.Postgres.Resources) ||
		proposed.Postgres.RuntimeResources != nil ||
		proposed.Image != "example/app:next" || proposed.Replicas != 2 {
		t.Fatalf("unexpected inherited spec: %+v", proposed)
	}
	proposed.Postgres.RuntimeResources = model.CloneResourceSpec(current.Postgres.RuntimeResources)
	if !acceptTenantResourceSpec(httptest.NewRecorder(), &proposed, current, "spec") {
		t.Fatal("echoing the current full spec must be allowed")
	}
	spec := cloneAppSpec(proposed)
	spec.Resources.CPULimitMilliCores = 1000
	spec.RightSizing.Mode = model.AppRightSizingModeDisabled
	spec.WorkloadClass = model.WorkloadClassCritical
	spec.Postgres.Resources.MemoryMebibytes = 2048
	spec.Postgres.RuntimeResources = model.CloneResourceSpec(current.Postgres.RuntimeResources)
	spec.Postgres.RuntimeResources.CPUMilliCores = 200
	w := httptest.NewRecorder()
	if acceptTenantResourceSpec(w, &spec, current, "spec") || w.Code != http.StatusForbidden {
		t.Fatalf("tenant override accepted: %+v", spec)
	}
	assertResourceConflictDetails(t, w,
		[]string{
			"spec.resources.cpu_limit_millicores",
			"spec.right_sizing.mode",
			"spec.workload_class",
			"spec.postgres.resources.memory_mebibytes",
			"spec.postgres.runtime_resources.cpu_millicores",
		},
		[]string{"spec.resources", "spec.right_sizing", "spec.workload_class", "spec.postgres.resources", "spec.postgres.runtime_resources"},
	)
}

func TestServiceResourceAuthorityAtAPI(t *testing.T) {
	stateStore, server, tenantKey, app := setupAppConfigTestServer(t, model.AppSpec{
		Image: "example/app:current", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1,
		Resources: &model.ResourceSpec{CPUMilliCores: 50, MemoryMebibytes: 128},
	})
	base := "/v1/apps/" + app.ID
	override := model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 192}
	postgresOverride := map[string]any{"postgres": map[string]any{"resources": override}}
	for _, tc := range []struct {
		method string
		path   string
		body   any
		fields []string
		omit   []string
	}{
		{http.MethodPost, "/v1/apps", map[string]any{"spec": map[string]any{"resources": override}}, []string{"spec.resources"}, []string{"spec.resources"}},
		{http.MethodPost, "/v1/backing-services", map[string]any{"spec": postgresOverride}, nil, nil},
		{http.MethodPost, "/v1/apps/import-image", postgresOverride, nil, nil},
		{http.MethodPost, "/v1/apps/import-github", postgresOverride, nil, nil},
		{http.MethodPost, base + "/deploy", map[string]any{"spec": map[string]any{"resources": override}}, []string{"spec.resources.cpu_millicores", "spec.resources.memory_mebibytes"}, []string{"spec.resources"}},
		{http.MethodPost, base + "/releases", map[string]any{"spec_snapshot": map[string]any{"resources": override}}, []string{"spec_snapshot.resources.cpu_millicores", "spec_snapshot.resources.memory_mebibytes"}, []string{"spec_snapshot.resources"}},
		{http.MethodPost, base + "/resources/apply-recommendation", nil, nil, nil},
		{http.MethodPatch, base, map[string]any{"right_sizing": map[string]any{"mode": "disabled"}}, nil, nil},
	} {
		response := performJSONRequest(t, server, tc.method, tc.path, tenantKey, tc.body)
		if response.Code != http.StatusForbidden {
			t.Fatalf("%s %s: got %d: %s", tc.method, tc.path, response.Code, response.Body.String())
		}
		if tc.fields != nil {
			assertResourceConflictDetails(t, response, tc.fields, tc.omit)
		}
	}
	spec := cloneAppSpec(app.Spec)
	spec.Image = "example/app:next"
	spec.Resources = nil
	spec.RightSizing = nil
	response := performJSONRequest(t, server, http.MethodPost, base+"/deploy", tenantKey, map[string]any{"spec": spec})
	if response.Code != http.StatusAccepted {
		t.Fatalf("ordinary deployment returned %d: %s", response.Code, response.Body.String())
	}
	var payload struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, response, &payload)
	if got := payload.Operation.DesiredSpec; got == nil || got.Image != spec.Image || !resourceSpecsEqual(got.Resources, app.Spec.Resources) {
		t.Fatalf("ordinary deployment did not preserve the allocation: %+v", got)
	}

	spec.Resources = &override
	response = performJSONRequest(t, server, http.MethodPost, base+"/deploy", resourceAdministratorTestKey(t, stateStore), map[string]any{"spec": spec})
	if response.Code != http.StatusAccepted {
		t.Fatalf("platform key deployment returned %d: %s", response.Code, response.Body.String())
	}
	mustDecodeJSON(t, response, &payload)
	if got := payload.Operation.DesiredSpec; got == nil || !resourceSpecsEqual(got.Resources, &override) {
		t.Fatalf("platform key could not override the allocation: %+v", got)
	}
}

func assertResourceConflictDetails(t *testing.T, w *httptest.ResponseRecorder, fields, omit []string) {
	t.Helper()
	var response struct {
		httpx.ErrorResponse
		Details struct {
			Fields []string `json:"conflicting_fields"`
			Omit   []string `json:"omit_fields"`
		} `json:"details"`
	}
	mustDecodeJSON(t, w, &response)
	if response.Code != "permission_denied" ||
		!reflect.DeepEqual(response.Details.Fields, fields) ||
		!reflect.DeepEqual(response.Details.Omit, omit) ||
		!strings.Contains(response.Error, strings.Join(fields, ", ")) ||
		!strings.Contains(response.Error, "omit "+strings.Join(omit, ", ")) {
		t.Fatalf("unexpected resource conflict response: %s", w.Body.String())
	}
}
