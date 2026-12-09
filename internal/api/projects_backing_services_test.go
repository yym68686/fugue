package api

import (
	"errors"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestPatchProjectUpdatesNameAndDescription(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Projects Tenant")
	project := mustCreateProject(t, s, tenant.ID, "web", "legacy description")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "project-admin", []string{"project.write"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/projects/"+project.ID, apiKey, map[string]any{
		"name":        "backend core",
		"description": "core services",
	})
	mustStatus(t, recorder, http.StatusOK)

	var response struct {
		Project model.Project `json:"project"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Project.Name == "backend core", "expected updated name, got %q", response.Project.Name)
	testkit.Requiref(t, response.Project.Description == "core services", "expected updated description, got %q", response.Project.Description)
	testkit.Requiref(t, response.Project.Slug == "backend-core", "expected updated slug backend-core, got %q", response.Project.Slug)
}

func TestPatchProjectDefaultRuntime(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Project Runtime Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	runtimeObj, _, err := s.CreateRuntime(tenant.ID, "primary-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	project := mustCreateProject(t, s, tenant.ID, "web", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "project-admin", []string{"project.write", "app.write"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPatch, "/v1/projects/"+project.ID, apiKey, map[string]any{
		"default_runtime_id": runtimeObj.ID,
	})
	mustStatus(t, recorder, http.StatusOK)
	var response struct {
		Project model.Project `json:"project"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Project.DefaultRuntimeID == runtimeObj.ID, "expected default runtime %q, got %q", runtimeObj.ID, response.Project.DefaultRuntimeID)

	app, err := s.CreateApp(tenant.ID, project.ID, "defaulted", "", model.AppSpec{
		Image:    "nginx:1.27",
		Ports:    []int{80},
		Replicas: 1,
	})
	mustNoErr(t, err)
	testkit.Requiref(t, app.Spec.RuntimeID == runtimeObj.ID, "expected app runtime %q, got %q", runtimeObj.ID, app.Spec.RuntimeID)

	recorder = performJSONRequest(t, server, http.MethodPatch, "/v1/projects/"+project.ID, apiKey, map[string]any{
		"clear_default_runtime_id": true,
	})
	mustStatus(t, recorder, http.StatusOK)
	response = struct {
		Project model.Project `json:"project"`
	}{}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, response.Project.DefaultRuntimeID == "", "expected cleared default runtime, got %q", response.Project.DefaultRuntimeID)
}

func TestDeleteProjectCascadeQueuesDeleteAndFinalizesProject(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Project Cascade Delete Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.deploy", "app.write", "project.write"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services", apiKey, map[string]any{
		"project_id": project.ID,
		"name":       "main-db",
		"spec": model.BackingServiceSpec{
			Postgres: &model.AppPostgresSpec{Database: "demo", User: "demo", Password: "secret"},
		},
	})
	mustStatus(t, recorder, http.StatusCreated)

	var createServiceResponse struct {
		BackingService model.BackingService `json:"backing_service"`
	}
	mustDecodeJSON(t, recorder, &createServiceResponse)

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/bindings", apiKey, map[string]any{
		"service_id": createServiceResponse.BackingService.ID,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	recorder = mustJSONRequest(t, server, http.MethodDelete, "/v1/projects/"+project.ID+"?cascade=true", apiKey, nil, http.StatusAccepted)

	var deleteResponse struct {
		DeleteRequested bool              `json:"delete_requested"`
		Deleted         bool              `json:"deleted"`
		Operations      []model.Operation `json:"operations"`
		Project         model.Project     `json:"project"`
	}
	mustDecodeJSON(t, recorder, &deleteResponse)
	testkit.Require(t, deleteResponse.DeleteRequested, "expected delete_requested=true")
	testkit.Require(t, !deleteResponse.Deleted, "expected project delete to remain in progress")
	testkit.Requiref(t, len(deleteResponse.Operations) == 1, "expected one queued delete operation, got %+v", deleteResponse.Operations)
	if deleteResponse.Operations[0].Type != model.OperationTypeDelete {
		t.Fatalf("expected delete operation, got %q", deleteResponse.Operations[0].Type)
	}

	app, err = s.GetApp(app.ID)
	mustNoErr(t, err)
	if got := strings.TrimSpace(strings.ToLower(app.Status.Phase)); !strings.Contains(got, "deleting") {
		t.Fatalf("expected deleting phase after cascade delete request, got %q", app.Status.Phase)
	}

	completeNextManagedOperation(t, s)
	completeNextManagedOperation(t, s)

	if _, err := s.GetProject(project.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected project to be deleted after delete operation completed, got %v", err)
	}
	if _, err := s.GetBackingService(createServiceResponse.BackingService.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected backing service to be deleted with project cleanup, got %v", err)
	}

	events, err := s.ListAuditEvents(tenant.ID, false, 0)
	mustNoErr(t, err)
	var sawDeleteRequest bool
	var sawFinalDelete bool
	for _, event := range events {
		if event.TargetID != project.ID {
			continue
		}
		switch event.Action {
		case "project.delete_request":
			sawDeleteRequest = true
		case "project.delete":
			if event.ActorType == model.ActorTypeSystem &&
				event.ActorID == "project-delete-finalizer" &&
				event.Metadata["finalized_from_request"] == "true" {
				sawFinalDelete = true
			}
		}
	}
	if !sawDeleteRequest {
		t.Fatalf("expected project.delete_request audit event for %s, got %+v", project.ID, events)
	}
	if !sawFinalDelete {
		t.Fatalf("expected finalizer project.delete audit event for %s, got %+v", project.ID, events)
	}
}

func TestBackingServiceLifecycleAndBindingsQueueDeploy(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Backing Services Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "tenant-admin", []string{"app.write", "app.deploy"})
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
	})
	mustNoErr(t, err)
	if _, err := s.UpdateTenantBilling(tenant.ID, model.BillingResourceSpec{
		CPUMilliCores:    750,
		MemoryMebibytes:  1536,
		StorageGibibytes: 30,
	}); err != nil {
		t.Fatalf("raise billing cap: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services", apiKey, map[string]any{
		"project_id":  project.ID,
		"name":        "main-db",
		"description": "primary database",
		"spec":        model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "demo", User: "demo", Password: "secret"}},
	})
	mustStatus(t, recorder, http.StatusCreated)

	var createServiceResponse struct {
		BackingService model.BackingService `json:"backing_service"`
	}
	mustDecodeJSON(t, recorder, &createServiceResponse)
	service := createServiceResponse.BackingService
	testkit.Require(t, service.ID != "", "expected backing service id")

	recorder = performJSONRequest(t, server, http.MethodPost, "/v1/apps/"+app.ID+"/bindings", apiKey, map[string]any{
		"service_id": service.ID,
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var bindResponse struct {
		Binding   model.ServiceBinding `json:"binding"`
		Operation model.Operation      `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &bindResponse)
	testkit.Require(t, bindResponse.Binding.ID != "", "expected binding id")
	testkit.Requiref(t, bindResponse.Operation.Type == model.OperationTypeDeploy, "expected deploy operation, got %q", bindResponse.Operation.Type)

	completeNextManagedOperation(t, s)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	var envResponse struct {
		Env map[string]string `json:"env"`
	}
	mustDecodeJSON(t, recorder, &envResponse)
	if got := envResponse.Env["DB_HOST"]; got != service.Spec.Postgres.ServiceName {
		t.Fatalf("expected DB_HOST=%q, got %q", service.Spec.Postgres.ServiceName, got)
	}
	if got := envResponse.Env["DB_NAME"]; got != "demo" {
		t.Fatalf("expected DB_NAME=demo, got %q", got)
	}

	recorder = mustJSONRequest(t, server, http.MethodDelete, "/v1/apps/"+app.ID+"/bindings/"+bindResponse.Binding.ID, apiKey, nil, http.StatusAccepted)
	var unbindResponse struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &unbindResponse)
	testkit.Requiref(t, unbindResponse.Operation.Type == model.OperationTypeDeploy, "expected deploy operation for unbind, got %q", unbindResponse.Operation.Type)

	completeNextManagedOperation(t, s)

	recorder = mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID+"/env", apiKey, nil, http.StatusOK)
	envResponse = struct {
		Env map[string]string `json:"env"`
	}{}
	mustDecodeJSON(t, recorder, &envResponse)
	if _, ok := envResponse.Env["DB_HOST"]; ok {
		t.Fatalf("expected DB_HOST to be removed after unbind, got %v", envResponse.Env)
	}

	recorder = mustJSONRequest(t, server, http.MethodDelete, "/v1/backing-services/"+service.ID, apiKey, nil, http.StatusOK)

	if _, err := s.GetBackingService(service.ID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected deleted backing service to be gone, got %v", err)
	}
}

func TestMigrateBackingServiceQueuesManagedPostgresSwitchover(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Backing Service Move Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: sourceRuntime.ID,
	})
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "project-admin", []string{"project.write"})
	service, err := s.CreateBackingService(tenant.ID, project.ID, "main-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			RuntimeID:                        sourceRuntime.ID,
			FailoverTargetRuntimeID:          targetRuntime.ID,
			PrimaryNodeName:                  "old-node",
			PrimaryPlacementPendingRebalance: true,
			Database:                         "demo",
			User:                             "demo",
			Password:                         "secret",
		},
	})
	mustNoErr(t, err)
	if _, err := s.BindBackingService(tenant.ID, app.ID, service.ID, "", nil); err != nil {
		t.Fatalf("bind backing service: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	dryRunRecorder := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/migrate", apiKey, map[string]any{
		"target_runtime_id": targetRuntime.ID,
		"dry_run":           true,
	})
	mustStatus(t, dryRunRecorder, http.StatusOK)
	var dryRunResponse struct {
		DryRun    bool             `json:"dry_run"`
		Operation *model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, dryRunRecorder, &dryRunResponse)
	testkit.Requiref(t, !(!dryRunResponse.DryRun || dryRunResponse.Operation != nil), "expected dry-run response without operation, got %+v", dryRunResponse)
	if operations, listErr := s.ListOperations(tenant.ID, false); listErr != nil {
		t.Fatalf("list operations after dry-run: %v", listErr)
	} else if len(operations) != 0 {
		t.Fatalf("dry-run must not create an operation, got %+v", operations)
	}
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/migrate", apiKey, map[string]any{
		"target_runtime_id": targetRuntime.ID,
	})
	mustStatus(t, recorder, http.StatusAccepted)
	var response struct {
		BackingService model.BackingService `json:"backing_service"`
		Operation      model.Operation      `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	postgres := response.BackingService.Spec.Postgres
	if postgres == nil {
		t.Fatalf("expected postgres spec, got %+v", response.BackingService)
	}
	testkit.Requiref(t, postgres.RuntimeID == sourceRuntime.ID, "expected service response to remain on source runtime %q before switchover, got %q", sourceRuntime.ID, postgres.RuntimeID)
	testkit.Requiref(t, response.Operation.Type == model.OperationTypeDatabaseSwitchover, "expected database switchover operation, got %+v", response.Operation)
	testkit.Requiref(t, !(response.Operation.AppID != app.ID || response.Operation.ServiceID != service.ID), "expected operation scoped to app %s service %s, got app=%s service=%s", app.ID, service.ID, response.Operation.AppID, response.Operation.ServiceID)
	testkit.Requiref(t, !(response.Operation.SourceRuntimeID != sourceRuntime.ID || response.Operation.TargetRuntimeID != targetRuntime.ID), "expected operation runtimes %s -> %s, got %s -> %s", sourceRuntime.ID, targetRuntime.ID, response.Operation.SourceRuntimeID, response.Operation.TargetRuntimeID)
	persisted, err := s.GetBackingService(service.ID)
	mustNoErr(t, err)
	if persisted.Spec.Postgres == nil || persisted.Spec.Postgres.RuntimeID != sourceRuntime.ID {
		t.Fatalf("expected persisted service to stay on source runtime until controller switchover, got %+v", persisted.Spec.Postgres)
	}
}

func TestRetireBackingServiceReplicaQueuesOnlyExactDatabaseIntent(t *testing.T) {
	t.Parallel()
	s := newStoreTestDatabase(t, "")
	tenant, _ := s.CreateTenant("Replica retirement fixture")
	raiseManagedTestCap(t, s, tenant.ID)
	project, _ := s.CreateProject(tenant.ID, "fixture", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "fixture", "", model.AppSpec{
		Image: "example.invalid/app:stable", RuntimeID: model.DefaultManagedRuntimeID, Replicas: 1,
		Postgres: &model.AppPostgresSpec{Instances: 2, SynchronousReplicas: 1, PrimaryNodeName: "primary-node", Database: "fixture", User: "fixture", Password: "fixture-secret"},
	})
	testkit.Requiref(t, !(err != nil || len(app.BackingServices) != 1), "initialize retirement target: %v", err)
	service := app.BackingServices[0]
	_, key, _ := s.CreateAPIKey(tenant.ID, "writer", []string{"project.write"})
	_, reader, _ := s.CreateAPIKey(tenant.ID, "reader", []string{"project.read"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	path := "/v1/backing-services/" + service.ID + "/retire-replica"
	for _, tc := range []struct {
		key  string
		body map[string]any
		code int
	}{
		{reader, map[string]any{"replica_node": "standby-node"}, http.StatusForbidden},
		{key, map[string]any{"expected_replica_pod_uid": "standby-uid"}, http.StatusBadRequest},
		{key, map[string]any{"replica_node": "standby-node", "storage_size": "1Gi"}, http.StatusBadRequest},
		{key, map[string]any{"replica_node": "primary-node"}, http.StatusConflict},
		{key, map[string]any{"replica_node": "standby-node", "expected_replica_pod_uid": "standby-uid"}, http.StatusAccepted},
	} {
		rec := performJSONRequest(t, server, http.MethodPost, path, tc.key, tc.body)
		testkit.Requiref(t, rec.Code == tc.code, "%+v: got HTTP %d want %d: %s", tc.body, rec.Code, tc.code, rec.Body.String())
		if tc.code == http.StatusAccepted {
			var out struct {
				Operation model.Operation `json:"operation"`
			}
			mustDecodeJSON(t, rec, &out)
			op, err := s.GetOperation(out.Operation.ID)
			testkit.Requiref(t, !(err != nil || op.Type != model.OperationTypeDatabaseReplicaRetire || op.ServiceID != service.ID ||
				op.SourceRuntimeID != op.TargetRuntimeID || op.DesiredSpec.Postgres.RetireReplicaNode != "standby-node" ||
				op.DesiredSpec.Postgres.RetireReplicaPodUID != "standby-uid" || op.DesiredSpec.Postgres.Instances != 2), "unexpected operation scope or pending spec: %v", err)
		}
	}
}

func TestLocalizeBackingServiceQueuesManagedPostgresLocalize(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Backing Service Localize Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	sourceRuntime, _, err := s.CreateRuntime(tenant.ID, "source-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := s.CreateRuntime(tenant.ID, "target-vps", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: sourceRuntime.ID,
	})
	mustNoErr(t, err)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "project-admin", []string{"project.write"})
	service, err := s.CreateBackingService(tenant.ID, project.ID, "main-db", "", model.BackingServiceSpec{
		Postgres: &model.AppPostgresSpec{
			RuntimeID:                        sourceRuntime.ID,
			FailoverTargetRuntimeID:          targetRuntime.ID,
			PrimaryNodeName:                  "old-node",
			PrimaryPlacementPendingRebalance: true,
			Instances:                        2,
			SynchronousReplicas:              1,
			Database:                         "demo",
			User:                             "demo",
			Password:                         "secret",
		},
	})
	mustNoErr(t, err)
	if _, err := s.BindBackingService(tenant.ID, app.ID, service.ID, "", nil); err != nil {
		t.Fatalf("bind backing service: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/localize", apiKey, map[string]any{
		"target_runtime_id":  targetRuntime.ID,
		"target_node_name":   "target-node",
		"storage_size":       "5Gi",
		"storage_class_name": "fugue-postgres-rwo",
	})
	mustStatus(t, recorder, http.StatusAccepted)

	var response struct {
		BackingService model.BackingService `json:"backing_service"`
		Operation      model.Operation      `json:"operation"`
	}
	mustDecodeJSON(t, recorder, &response)
	if response.BackingService.Spec.Postgres == nil || response.BackingService.Spec.Postgres.RuntimeID != sourceRuntime.ID {
		t.Fatalf("expected response service to remain on source runtime before controller apply, got %+v", response.BackingService.Spec.Postgres)
	}
	op := response.Operation
	testkit.Requiref(t, op.Type == model.OperationTypeDatabaseLocalize, "expected database localize operation, got %+v", op)
	testkit.Requiref(t, !(op.AppID != app.ID || op.ServiceID != service.ID), "expected operation scoped to app %s service %s, got app=%s service=%s", app.ID, service.ID, op.AppID, op.ServiceID)
	testkit.Requiref(t, !(op.SourceRuntimeID != sourceRuntime.ID || op.TargetRuntimeID != targetRuntime.ID), "expected operation runtimes %s -> %s, got %s -> %s", sourceRuntime.ID, targetRuntime.ID, op.SourceRuntimeID, op.TargetRuntimeID)
	if op.DesiredSpec == nil || op.DesiredSpec.Postgres == nil {
		t.Fatalf("expected desired postgres spec, got %+v", op.DesiredSpec)
	}
	postgres := op.DesiredSpec.Postgres
	testkit.Requiref(t, !(postgres.RuntimeID != targetRuntime.ID || postgres.FailoverTargetRuntimeID != "" || postgres.PrimaryNodeName != "target-node"), "unexpected desired postgres placement: %+v", postgres)
	testkit.Requiref(t, !(postgres.StorageSize != "5Gi" || postgres.StorageClassName != "fugue-postgres-rwo"), "unexpected desired postgres storage migration target: %+v", postgres)
	testkit.Requiref(t, !(postgres.Instances != 1 || postgres.SynchronousReplicas != 0 || postgres.PrimaryPlacementPendingRebalance), "expected single localized postgres spec, got %+v", postgres)

	persisted, err := s.GetBackingService(service.ID)
	mustNoErr(t, err)
	if persisted.Spec.Postgres == nil || persisted.Spec.Postgres.RuntimeID != sourceRuntime.ID {
		t.Fatalf("expected persisted service to stay on source runtime until controller localize, got %+v", persisted.Spec.Postgres)
	}
}

func TestCreateBackingServiceDefaultsManagedPostgresStorageClass(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, s, "Backing Service Storage Tenant")
	raiseManagedTestCap(t, s, tenant.ID)
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "project-admin", []string{"project.write"})
	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{ManagedPostgresStorageClass: "fugue-postgres-rwo"})

	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services", apiKey, map[string]any{
		"tenant_id":  tenant.ID,
		"project_id": project.ID,
		"name":       "main-db",
		"spec": map[string]any{
			"postgres": map[string]any{
				"database": "demo",
				"user":     "demo",
				"password": "secret",
			},
		},
	})
	mustStatus(t, recorder, http.StatusCreated)
	var response struct {
		BackingService model.BackingService `json:"backing_service"`
	}
	mustDecodeJSON(t, recorder, &response)
	if response.BackingService.Spec.Postgres == nil {
		t.Fatalf("expected postgres backing service, got %+v", response.BackingService)
	}
	if got := response.BackingService.Spec.Postgres.StorageClassName; got != "fugue-postgres-rwo" {
		t.Fatalf("expected default managed postgres storage class, got %q", got)
	}
}

func TestGetAppIncludesStructuredTechStack(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Tech Stack Tenant")
	project := mustCreateProject(t, s, tenant.ID, "apps", "")
	raiseManagedTestCap(t, s, tenant.ID)
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"app.write"})
	app, err := s.CreateImportedApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database: "demo",
			User:     "demo",
			Password: "secret",
		},
	}, model.AppSource{
		Type:             model.AppSourceTypeGitHubPublic,
		RepoURL:          "https://github.com/example/demo",
		BuildStrategy:    model.AppBuildStrategyDockerfile,
		DetectedProvider: model.AppBuildStrategyDockerfile,
		DetectedStack:    "nextjs",
	}, model.AppRoute{})
	mustNoErr(t, err)

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	recorder := mustJSONRequest(t, server, http.MethodGet, "/v1/apps/"+app.ID, apiKey, nil, http.StatusOK)

	var response struct {
		App model.App `json:"app"`
	}
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, len(response.App.TechStack) == 1, "expected one tech_stack entry, got %+v", response.App.TechStack)
	if tech := response.App.TechStack[0]; tech.Kind != "stack" || tech.Slug != "nextjs" || tech.Name != "Next.js" {
		t.Fatalf("expected nextjs tech stack entry, got %+v", tech)
	}
	if response.App.TechStack[0].Source != "detected" {
		t.Fatalf("expected nextjs source=detected, got %q", response.App.TechStack[0].Source)
	}
}

func TestImportGitHubInlineProjectRollbackOnSynchronousFailure(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Import Rollback Tenant")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "importer", []string{"app.write", "app.deploy"})

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{
		AppBaseDomain:    "apps.example.com",
		RegistryPushBase: "registry.internal.example",
	})
	recorder := performJSONRequest(t, server, http.MethodPost, "/v1/apps/import-github", apiKey, map[string]any{
		"tenant_id":       tenant.ID,
		"repo_url":        "https://github.com/example/demo",
		"project":         map[string]any{"name": "import-target", "description": "temporary import project"},
		"build_strategy":  model.AppBuildStrategyDockerfile,
		"dockerfile_path": "Dockerfile",
		"runtime_id":      "runtime_missing",
	})
	mustStatus(t, recorder, http.StatusNotFound)

	projects, err := s.ListProjects(tenant.ID)
	mustNoErr(t, err)
	testkit.Requiref(t, len(projects) == 0, "expected no project residue after failed import, got %+v", projects)

	apps, err := s.ListApps(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(apps) == 0, "expected no app residue after failed import, got %+v", apps)

	ops, err := s.ListOperations(tenant.ID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(ops) == 0, "expected no operation residue after failed import, got %+v", ops)
}
