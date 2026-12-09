package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestSwitchoverAppDatabaseAllowsOwnedManagedPostgres(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: sourceRuntime.ID, Replicas: 1, Postgres: &model.AppPostgresSpec{Database: "demo"}}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op := testkit.Must(s.GetOperation(response.Operation.ID))(t)
	testkit.Requiref(t, op.Type == model.OperationTypeDatabaseSwitchover, "expected operation type %q, got %q", model.OperationTypeDatabaseSwitchover, op.Type)
	testkit.Requiref(t, op.SourceRuntimeID == sourceRuntime.ID, "expected source runtime %q, got %q", sourceRuntime.ID, op.SourceRuntimeID)
	testkit.Requiref(t, op.TargetRuntimeID == targetRuntime.ID, "expected target runtime %q, got %q", targetRuntime.ID, op.TargetRuntimeID)
}

func TestLocalizeAppDatabaseCreatesSingleInstanceOperationOnAppRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Localize Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	appRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil))(t)
	databaseRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "database-runtime", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: appRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:                "demo",
			RuntimeID:               databaseRuntime.ID,
			FailoverTargetRuntimeID: appRuntime.ID,
			Instances:               2,
			SynchronousReplicas:     1,
		},
	}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/localize", apiKey, map[string]any{"target_node_name": "instance-us-1"})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op := testkit.Must(s.GetOperation(response.Operation.ID))(t)
	testkit.Requiref(t, op.Type == model.OperationTypeDatabaseLocalize, "expected operation type %q, got %q", model.OperationTypeDatabaseLocalize, op.Type)
	testkit.Requiref(t, op.SourceRuntimeID == databaseRuntime.ID, "expected source runtime %q, got %q", databaseRuntime.ID, op.SourceRuntimeID)
	testkit.Requiref(t, op.TargetRuntimeID == appRuntime.ID, "expected target runtime %q, got %q", appRuntime.ID, op.TargetRuntimeID)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	postgres := op.DesiredSpec.Postgres
	testkit.Requiref(t, !(postgres.RuntimeID != appRuntime.ID || postgres.FailoverTargetRuntimeID != "" || postgres.PrimaryNodeName != "instance-us-1"), "unexpected desired postgres placement: %+v", postgres)
	testkit.Requiref(t, !(postgres.Instances != 1 || postgres.SynchronousReplicas != 0), "expected single async desired postgres, got %+v", postgres)
}

func TestDeployAppDefaultsManagedPostgresStorageWhenEnablingDatabase(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Enable Storage Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", Replicas: 1, RuntimeID: "runtime_managed_shared"}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{ManagedPostgresStorageClass: "fugue-postgres-rwo"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", apiKey, map[string]any{
		"spec": map[string]any{
			"image":      "ghcr.io/example/demo:latest",
			"replicas":   1,
			"runtime_id": "runtime_managed_shared",
			"postgres":   map[string]any{"database": "demo", "user": "demo", "password": "secret"},
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)
	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	op := testkit.Must(s.GetOperation(response.Operation.ID))(t)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	testkit.Equal(t, op.DesiredSpec.Postgres.StorageClassName, "fugue-postgres-rwo", "expected default managed postgres storage class, got")
}

func TestDeployAppPreservesExistingManagedPostgresStorageClass(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Preserve Storage Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres:  &model.AppPostgresSpec{Database: "demo", User: "demo", Password: "secret", StorageClassName: "legacy-local"},
	}))(t)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{ManagedPostgresStorageClass: "fugue-postgres-rwo"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", apiKey, map[string]any{
		"spec": map[string]any{
			"image":      "ghcr.io/example/demo:latest",
			"replicas":   1,
			"runtime_id": "runtime_managed_shared",
			"postgres":   map[string]any{"database": "demo", "user": "demo", "password": "secret"},
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)
	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	op := testkit.Must(s.GetOperation(response.Operation.ID))(t)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	testkit.Equal(t, op.DesiredSpec.Postgres.StorageClassName, "legacy-local", "expected existing managed postgres storage class to be preserved, got")
}

func TestLocalizeAppDatabaseCanTargetRuntimeBeforeAppMove(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Localize Target Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	appRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil))(t)
	databaseRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "database-runtime", model.RuntimeTypeManagedOwned, "", nil))(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "target-runtime", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: appRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:                "demo",
			RuntimeID:               databaseRuntime.ID,
			FailoverTargetRuntimeID: appRuntime.ID,
			Instances:               2,
			SynchronousReplicas:     1,
		},
	}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/localize", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op := testkit.Must(s.GetOperation(response.Operation.ID))(t)
	testkit.Requiref(t, op.Type == model.OperationTypeDatabaseLocalize, "expected operation type %q, got %q", model.OperationTypeDatabaseLocalize, op.Type)
	testkit.Requiref(t, op.SourceRuntimeID == databaseRuntime.ID, "expected source runtime %q, got %q", databaseRuntime.ID, op.SourceRuntimeID)
	testkit.Requiref(t, op.TargetRuntimeID == targetRuntime.ID, "expected target runtime %q, got %q", targetRuntime.ID, op.TargetRuntimeID)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	testkit.Requiref(t, op.DesiredSpec.RuntimeID == appRuntime.ID, "expected app runtime to remain %q before app move, got %q", appRuntime.ID, op.DesiredSpec.RuntimeID)
	postgres := op.DesiredSpec.Postgres
	testkit.Requiref(t, !(postgres.RuntimeID != targetRuntime.ID || postgres.FailoverTargetRuntimeID != ""), "unexpected desired postgres target: %+v", postgres)
	testkit.Requiref(t, !(postgres.Instances != 1 || postgres.SynchronousReplicas != 0), "expected single async desired postgres, got %+v", postgres)
}

func TestLocalizeAppDatabaseAcceptsStorageMigrationTarget(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Storage Localize Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	appRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: appRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database:         "demo",
			RuntimeID:        appRuntime.ID,
			StorageSize:      "1Gi",
			StorageClassName: "fugue-local-rwo",
			Instances:        1,
		},
	}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/localize", apiKey, map[string]any{"storage_size": "5Gi", "storage_class_name": "fugue-postgres-rwo"})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op := testkit.Must(s.GetOperation(response.Operation.ID))(t)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	postgres := op.DesiredSpec.Postgres
	testkit.Requiref(t, !(postgres.StorageSize != "5Gi" || postgres.StorageClassName != "fugue-postgres-rwo"), "expected storage migration target in desired postgres, got %+v", postgres)
	persisted := testkit.Must(s.GetApp(app.ID))(t)
	persistedPostgres := store.OwnedManagedPostgresSpec(persisted)
	testkit.Requiref(t, !(persistedPostgres == nil || persistedPostgres.StorageClassName != "fugue-local-rwo"), "expected persisted app to remain on old storage before controller completion, got %+v", persistedPostgres)
}

func TestSwitchoverAppDatabaseRejectsAppWithoutManagedPostgres(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: sourceRuntime.ID, Replicas: 1}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "managed postgres is not configured"), "expected managed postgres error, got %s", recorder.Body.String())
}

func TestSwitchoverAppDatabaseRejectsSameTargetRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: sourceRuntime.ID, Replicas: 1, Postgres: &model.AppPostgresSpec{Database: "demo"}}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{"target_runtime_id": sourceRuntime.ID})
	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "invalid input"), "expected invalid input response body, got %s", recorder.Body.String())
}

func TestSwitchoverAppDatabaseRejectsExternalRuntimeTarget(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil))(t)
	targetRuntime, _ := testkit.Must2(s.CreateRuntime(tenant.ID, "tenant-external-1", model.RuntimeTypeExternalOwned, "", nil))(t)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app := testkit.Must(s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{Image: "ghcr.io/example/demo:latest", RuntimeID: sourceRuntime.ID, Replicas: 1, Postgres: &model.AppPostgresSpec{Database: "demo"}}))(t)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{"target_runtime_id": targetRuntime.ID})
	mustStatus(t, recorder, http.StatusBadRequest)
	testkit.Requiref(t, strings.Contains(recorder.Body.String(), "invalid input"), "expected invalid input response body, got %s", recorder.Body.String())
}
