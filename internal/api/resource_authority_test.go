package api

import (
	"net/http"
	"net/http/httptest"
	"testing"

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
	if !acceptTenantResourceSpec(httptest.NewRecorder(), &proposed, current) {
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
	if !acceptTenantResourceSpec(httptest.NewRecorder(), &proposed, current) {
		t.Fatal("echoing the current full spec must be allowed")
	}
	for _, edit := range []func(*model.AppSpec){
		func(spec *model.AppSpec) { spec.Resources.CPULimitMilliCores = 1000 },
		func(spec *model.AppSpec) { spec.RightSizing.Mode = model.AppRightSizingModeDisabled },
		func(spec *model.AppSpec) { spec.WorkloadClass = model.WorkloadClassCritical },
		func(spec *model.AppSpec) { spec.Postgres.Resources.MemoryMebibytes = 2048 },
		func(spec *model.AppSpec) { spec.Postgres.RuntimeResources = &model.ResourceSpec{MemoryMebibytes: 2048} },
	} {
		spec := cloneAppSpec(proposed)
		edit(&spec)
		w := httptest.NewRecorder()
		if acceptTenantResourceSpec(w, &spec, current) || w.Code != http.StatusForbidden {
			t.Fatalf("tenant override accepted: %+v", spec)
		}
	}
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
	}{
		{http.MethodPost, "/v1/apps", map[string]any{"spec": map[string]any{"resources": override}}},
		{http.MethodPost, "/v1/backing-services", map[string]any{"spec": postgresOverride}},
		{http.MethodPost, "/v1/apps/import-image", postgresOverride},
		{http.MethodPost, "/v1/apps/import-github", postgresOverride},
		{http.MethodPost, base + "/deploy", map[string]any{"spec": map[string]any{"resources": override}}},
		{http.MethodPost, base + "/releases", map[string]any{"spec_snapshot": map[string]any{"resources": override}}},
		{http.MethodPost, base + "/resources/apply-recommendation", nil},
		{http.MethodPatch, base, map[string]any{"right_sizing": map[string]any{"mode": "disabled"}}},
	} {
		response := performJSONRequest(t, server, tc.method, tc.path, tenantKey, tc.body)
		if response.Code != http.StatusForbidden {
			t.Fatalf("%s %s: got %d: %s", tc.method, tc.path, response.Code, response.Body.String())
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
