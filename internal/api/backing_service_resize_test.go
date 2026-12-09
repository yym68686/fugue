package api

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestResizeBackingServiceQueuesSecretSafeInPlaceOperationWithoutPersistingTargetEarly(t *testing.T) {
	t.Parallel()

	stateStore, server, _, app, service := managedPostgresLifecycleFixture(t, 0)
	apiKey := resourceAdministratorTestKey(t, stateStore)
	target := model.ResourceSpec{
		CPUMilliCores:        1000,
		MemoryMebibytes:      1536,
		CPULimitMilliCores:   1500,
		MemoryLimitMebibytes: 2048,
	}
	response := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resize", apiKey, map[string]any{
		"runtime_resources": target,
	})
	mustStatus(t, response, http.StatusAccepted)
	assertResponseOmitsSecrets(t, response.Body.String(), "lifecycle-secret")

	var payload struct {
		BackingService model.BackingService `json:"backing_service"`
		Operation      model.Operation      `json:"operation"`
	}
	mustDecodeJSON(t, response, &payload)
	testkit.Requiref(t, !(payload.Operation.Type != model.OperationTypeDatabaseResize ||
		payload.Operation.AppID != app.ID || payload.Operation.ServiceID != service.ID), "unexpected resize operation: %+v", payload.Operation)
	if payload.Operation.DesiredSpec == nil || payload.Operation.DesiredSpec.Postgres == nil ||
		payload.Operation.DesiredSpec.Postgres.RuntimeResources == nil ||
		*payload.Operation.DesiredSpec.Postgres.RuntimeResources != target {
		t.Fatalf("unexpected resize target: %+v", payload.Operation.DesiredSpec)
	}
	testkit.Requiref(t, payload.Operation.DesiredSpec.Postgres.Password == apiRedactedSecretValue, "resize operation leaked postgres password: %+v", payload.Operation.DesiredSpec.Postgres)
	if payload.BackingService.Spec.Postgres == nil || payload.BackingService.Spec.Postgres.Password != apiRedactedSecretValue {
		t.Fatalf("resize response leaked backing service password: %+v", payload.BackingService.Spec.Postgres)
	}

	persisted, err := stateStore.GetBackingService(service.ID)
	mustNoErr(t, err)
	if persisted.Spec.Postgres == nil || persisted.Spec.Postgres.RuntimeResources != nil {
		t.Fatalf("runtime target must not persist before controller verification: %+v", persisted.Spec.Postgres)
	}
	if persisted.Spec.Postgres.Resources == nil || persisted.Spec.Postgres.Resources.CPUMilliCores != 750 ||
		persisted.Spec.Postgres.Resources.MemoryMebibytes != 1024 {
		t.Fatalf("resize request changed postgres bootstrap resources: %+v", persisted.Spec.Postgres.Resources)
	}
	assertBackingServiceLifecycleAudit(t, stateStore, app.TenantID, "backing_service.resize", "accepted")
}

func TestResizeBackingServiceRetryReusesExactOperationAndRejectsChangedTarget(t *testing.T) {
	t.Parallel()

	stateStore, server, _, app, service := managedPostgresLifecycleFixture(t, 0)
	apiKey := resourceAdministratorTestKey(t, stateStore)
	target := model.ResourceSpec{
		CPUMilliCores:        1000,
		MemoryMebibytes:      1536,
		CPULimitMilliCores:   1500,
		MemoryLimitMebibytes: 2048,
	}
	request := map[string]any{"runtime_resources": target}
	first := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resize", apiKey, request, http.StatusAccepted)
	var firstPayload struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, first, &firstPayload)

	retry := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resize", apiKey, request, http.StatusAccepted)
	var retryPayload struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, retry, &retryPayload)
	testkit.Requiref(t, !(retryPayload.Operation.ID == "" || retryPayload.Operation.ID != firstPayload.Operation.ID), "expected exact retry to reuse %s, got %s", firstPayload.Operation.ID, retryPayload.Operation.ID)
	assertBackingServiceLifecycleAudit(t, stateStore, app.TenantID, "backing_service.resize", "reused_existing")

	changed := target
	changed.CPUMilliCores++
	conflict := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resize", apiKey, map[string]any{
		"runtime_resources": changed,
	})
	mustStatus(t, conflict, http.StatusConflict)

	operations, err := stateStore.ListOperationsByApp(app.TenantID, false, app.ID)
	mustNoErr(t, err)
	resizeCount := 0
	for _, operation := range operations {
		if operation.Type == model.OperationTypeDatabaseResize {
			resizeCount++
			testkit.Requiref(t, operation.ID == firstPayload.Operation.ID, "unexpected second resize operation: %+v", operation)
		}
	}
	testkit.Requiref(t, resizeCount == 1, "expected one resize operation, got %d operations=%+v", resizeCount, operations)
}

func TestResizeBackingServiceRequiresPlatformAdministrator(t *testing.T) {
	t.Parallel()

	stateStore, server, tenantKey, app, service := managedPostgresLifecycleFixture(t, 0)
	response := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resize", tenantKey, map[string]any{
		"runtime_resources": model.ResourceSpec{
			CPUMilliCores:        1000,
			MemoryMebibytes:      1536,
			CPULimitMilliCores:   1500,
			MemoryLimitMebibytes: 2048,
		},
	})
	mustStatus(t, response, http.StatusForbidden)
	operations, err := stateStore.ListOperationsByApp(app.TenantID, false, app.ID)
	mustNoErr(t, err)
	for _, operation := range operations {
		testkit.Requiref(t, operation.Type != model.OperationTypeDatabaseResize, "tenant credential queued resize operation: %+v", operation)
	}
}

func TestResizeBackingServiceRejectsIncompleteOrInvertedResourceEnvelope(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		resources map[string]any
	}{
		{
			name: "missing cpu limit",
			resources: map[string]any{
				"cpu_millicores": 1000, "memory_mebibytes": 1536, "memory_limit_mebibytes": 2048,
			},
		},
		{
			name: "cpu limit below request",
			resources: map[string]any{
				"cpu_millicores": 1000, "memory_mebibytes": 1536,
				"cpu_limit_millicores": 999, "memory_limit_mebibytes": 2048,
			},
		},
		{
			name: "memory limit below request",
			resources: map[string]any{
				"cpu_millicores": 1000, "memory_mebibytes": 1536,
				"cpu_limit_millicores": 1500, "memory_limit_mebibytes": 1535,
			},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			stateStore, server, _, app, service := managedPostgresLifecycleFixture(t, 0)
			apiKey := resourceAdministratorTestKey(t, stateStore)
			response := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resize", apiKey, map[string]any{
				"runtime_resources": test.resources,
			})
			mustStatus(t, response, http.StatusBadRequest)
			if !strings.Contains(response.Body.String(), "invalid input") {
				t.Fatalf("expected stable invalid-input error, got %s", response.Body.String())
			}
			operations, err := stateStore.ListOperationsByApp(app.TenantID, false, app.ID)
			mustNoErr(t, err)
			for _, operation := range operations {
				testkit.Requiref(t, operation.Type != model.OperationTypeDatabaseResize, "invalid request queued resize operation: %+v", operation)
			}
			assertBackingServiceLifecycleAudit(t, stateStore, app.TenantID, "backing_service.resize", "invalid_resource_envelope")
		})
	}
}

func TestResizeBackingServiceReportsExactDatabaseMutationInterlocks(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		err     error
		message string
	}{
		{
			name:    "backup",
			err:     store.ErrManagedPostgresBackupInProgressConflict,
			message: store.ManagedPostgresBackupInProgressConflictMessage,
		},
		{
			name:    "import",
			err:     store.ErrManagedPostgresImportInProgressConflict,
			message: store.ManagedPostgresImportInProgressConflictMessage,
		},
		{
			name:    "restore",
			err:     store.ErrManagedPostgresRestoreInProgressConflict,
			message: store.ManagedPostgresRestoreInProgressConflictMessage,
		},
	}
	server := &Server{}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			recorder := httptest.NewRecorder()
			server.writeBackingServiceResizeStoreError(recorder, test.err)
			mustStatus(t, recorder, http.StatusConflict)
			if !strings.Contains(recorder.Body.String(), test.message) {
				t.Fatalf("expected exact interlock message %q, got %s", test.message, recorder.Body.String())
			}
		})
	}
}

func TestResizeBackingServiceAcceptsExplicitUnlimitedCPU(t *testing.T) {
	t.Parallel()
	stateStore, server, _, _, service := managedPostgresLifecycleFixture(t, 0)
	apiKey := resourceAdministratorTestKey(t, stateStore)
	response := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resize", apiKey, map[string]any{
		"runtime_resources": map[string]int64{
			"cpu_millicores": 750, "memory_mebibytes": 1536,
			"cpu_limit_millicores": 0, "memory_limit_mebibytes": 2048,
		},
	})
	mustStatus(t, response, http.StatusAccepted)
	var payload struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, response, &payload)
	testkit.Requiref(t, payload.Operation.DesiredSpec.Postgres.RuntimeResources.CPULimitMilliCores == 0, "unlimited CPU changed: %+v", payload.Operation.DesiredSpec.Postgres.RuntimeResources)
}
