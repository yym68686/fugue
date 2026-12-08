package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
)

func TestSwitchoverAppDatabaseAllowsOwnedManagedPostgres(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{
		"target_runtime_id": targetRuntime.ID,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.Type != model.OperationTypeDatabaseSwitchover {
		t.Fatalf("expected operation type %q, got %q", model.OperationTypeDatabaseSwitchover, op.Type)
	}
	if op.SourceRuntimeID != sourceRuntime.ID {
		t.Fatalf("expected source runtime %q, got %q", sourceRuntime.ID, op.SourceRuntimeID)
	}
	if op.TargetRuntimeID != targetRuntime.ID {
		t.Fatalf("expected target runtime %q, got %q", targetRuntime.ID, op.TargetRuntimeID)
	}
}

func TestLocalizeAppDatabaseCreatesSingleInstanceOperationOnAppRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Localize Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	appRuntime, _, err := s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	databaseRuntime, _, err := s.CreateRuntime(tenant.ID, "database-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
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
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/localize", apiKey, map[string]any{
		"target_node_name": "instance-us-1",
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.Type != model.OperationTypeDatabaseLocalize {
		t.Fatalf("expected operation type %q, got %q", model.OperationTypeDatabaseLocalize, op.Type)
	}
	if op.SourceRuntimeID != databaseRuntime.ID {
		t.Fatalf("expected source runtime %q, got %q", databaseRuntime.ID, op.SourceRuntimeID)
	}
	if op.TargetRuntimeID != appRuntime.ID {
		t.Fatalf("expected target runtime %q, got %q", appRuntime.ID, op.TargetRuntimeID)
	}
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	postgres := op.DesiredSpec.Postgres
	if postgres.RuntimeID != appRuntime.ID || postgres.FailoverTargetRuntimeID != "" || postgres.PrimaryNodeName != "instance-us-1" {
		t.Fatalf("unexpected desired postgres placement: %+v", postgres)
	}
	if postgres.Instances != 1 || postgres.SynchronousReplicas != 0 {
		t.Fatalf("expected single async desired postgres, got %+v", postgres)
	}
}

func TestDeployAppDefaultsManagedPostgresStorageWhenEnablingDatabase(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Enable Storage Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{ManagedPostgresStorageClass: "fugue-postgres-rwo"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", apiKey, map[string]any{
		"spec": map[string]any{
			"image":      "ghcr.io/example/demo:latest",
			"replicas":   1,
			"runtime_id": "runtime_managed_shared",
			"postgres": map[string]any{
				"database": "demo",
				"user":     "demo",
				"password": "secret",
			},
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)
	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	if got := op.DesiredSpec.Postgres.StorageClassName; got != "fugue-postgres-rwo" {
		t.Fatalf("expected default managed postgres storage class, got %q", got)
	}
}

func TestDeployAppPreservesExistingManagedPostgresStorageClass(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Preserve Storage Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database:         "demo",
			User:             "demo",
			Password:         "secret",
			StorageClassName: "legacy-local",
		},
	})
	mustNoErr(t, err)
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{ManagedPostgresStorageClass: "fugue-postgres-rwo"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/deploy", apiKey, map[string]any{
		"spec": map[string]any{
			"image":      "ghcr.io/example/demo:latest",
			"replicas":   1,
			"runtime_id": "runtime_managed_shared",
			"postgres": map[string]any{
				"database": "demo",
				"user":     "demo",
				"password": "secret",
			},
		},
	})
	mustStatus(t, recorder, http.StatusAccepted)
	var response struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	if got := op.DesiredSpec.Postgres.StorageClassName; got != "legacy-local" {
		t.Fatalf("expected existing managed postgres storage class to be preserved, got %q", got)
	}
}

func TestLocalizeAppDatabaseCanTargetRuntimeBeforeAppMove(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Localize Target Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	appRuntime, _, err := s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	databaseRuntime, _, err := s.CreateRuntime(tenant.ID, "database-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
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
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/localize", apiKey, map[string]any{
		"target_runtime_id": targetRuntime.ID,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.Type != model.OperationTypeDatabaseLocalize {
		t.Fatalf("expected operation type %q, got %q", model.OperationTypeDatabaseLocalize, op.Type)
	}
	if op.SourceRuntimeID != databaseRuntime.ID {
		t.Fatalf("expected source runtime %q, got %q", databaseRuntime.ID, op.SourceRuntimeID)
	}
	if op.TargetRuntimeID != targetRuntime.ID {
		t.Fatalf("expected target runtime %q, got %q", targetRuntime.ID, op.TargetRuntimeID)
	}
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	if op.DesiredSpec.RuntimeID != appRuntime.ID {
		t.Fatalf("expected app runtime to remain %q before app move, got %q", appRuntime.ID, op.DesiredSpec.RuntimeID)
	}
	postgres := op.DesiredSpec.Postgres
	if postgres.RuntimeID != targetRuntime.ID || postgres.FailoverTargetRuntimeID != "" {
		t.Fatalf("unexpected desired postgres target: %+v", postgres)
	}
	if postgres.Instances != 1 || postgres.SynchronousReplicas != 0 {
		t.Fatalf("expected single async desired postgres, got %+v", postgres)
	}
}

func TestLocalizeAppDatabaseAcceptsStorageMigrationTarget(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Storage Localize Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	appRuntime, _, err := s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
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
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/localize", apiKey, map[string]any{
		"storage_size":       "5Gi",
		"storage_class_name": "fugue-postgres-rwo",
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		Operation struct {
			ID string `json:"id"`
		} `json:"operation"`
	}
	mustNoErr(t, json.Unmarshal(recorder.Body.Bytes(), &response))
	op, err := s.GetOperation(response.Operation.ID)
	mustNoErr(t, err)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	postgres := op.DesiredSpec.Postgres
	if postgres.StorageSize != "5Gi" || postgres.StorageClassName != "fugue-postgres-rwo" {
		t.Fatalf("expected storage migration target in desired postgres, got %+v", postgres)
	}
	persisted, err := s.GetApp(app.ID)
	mustNoErr(t, err)
	persistedPostgres := store.OwnedManagedPostgresSpec(persisted)
	if persistedPostgres == nil || persistedPostgres.StorageClassName != "fugue-local-rwo" {
		t.Fatalf("expected persisted app to remain on old storage before controller completion, got %+v", persistedPostgres)
	}
}

func TestSwitchoverAppDatabaseRejectsAppWithoutManagedPostgres(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-2", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{
		"target_runtime_id": targetRuntime.ID,
	})
	mustStatus(t, recorder, http.StatusBadRequest)
	if !strings.Contains(recorder.Body.String(), "managed postgres is not configured") {
		t.Fatalf("expected managed postgres error, got %s", recorder.Body.String())
	}
}

func TestSwitchoverAppDatabaseRejectsSameTargetRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{
		"target_runtime_id": sourceRuntime.ID,
	})
	mustStatus(t, recorder, http.StatusBadRequest)
	if !strings.Contains(recorder.Body.String(), "invalid input") {
		t.Fatalf("expected invalid input response body, got %s", recorder.Body.String())
	}
}

func TestSwitchoverAppDatabaseRejectsExternalRuntimeTarget(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Database Switchover Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-owned-1", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "tenant-external-1", model.RuntimeTypeExternalOwned, "", nil)
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		RuntimeID: sourceRuntime.ID,
		Replicas:  1,
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
		},
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/database/switchover", apiKey, map[string]any{
		"target_runtime_id": targetRuntime.ID,
	})
	mustStatus(t, recorder, http.StatusBadRequest)
	if !strings.Contains(recorder.Body.String(), "invalid input") {
		t.Fatalf("expected invalid input response body, got %s", recorder.Body.String())
	}
}
