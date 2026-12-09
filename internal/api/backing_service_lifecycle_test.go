package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func TestSuspendBackingServiceQueuesOperationWithoutPersistingDesiredStateEarly(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 0)
	response := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/suspend", apiKey, nil, http.StatusAccepted)
	assertResponseOmitsSecrets(t, response.Body.String(), "lifecycle-secret")

	var payload struct {
		BackingService model.BackingService `json:"backing_service"`
		Operation      model.Operation      `json:"operation"`
		AlreadyCurrent bool                 `json:"already_current"`
	}
	mustDecodeJSON(t, response, &payload)
	testkit.Require(t, !payload.AlreadyCurrent, "expected a newly queued suspend operation")
	testkit.Requiref(t, !(payload.Operation.Type != model.OperationTypeDatabaseSuspend || payload.Operation.AppID != app.ID || payload.Operation.ServiceID != service.ID), "unexpected suspend operation: %+v", payload.Operation)
	if payload.Operation.DesiredSpec == nil || payload.Operation.DesiredSpec.Postgres == nil || !payload.Operation.DesiredSpec.Postgres.Suspended {
		t.Fatalf("expected suspended desired postgres spec, got %+v", payload.Operation.DesiredSpec)
	}
	testkit.Requiref(t, payload.Operation.DesiredSpec.Postgres.Password == apiRedactedSecretValue, "lifecycle operation leaked postgres password: %+v", payload.Operation.DesiredSpec.Postgres)
	if payload.BackingService.Spec.Postgres == nil || !payload.BackingService.Spec.Postgres.Suspended {
		t.Fatalf("accepted response must project desired suspended=true, got %+v", payload.BackingService.Spec.Postgres)
	}
	testkit.Requiref(t, payload.BackingService.Spec.Postgres.Password == apiRedactedSecretValue, "lifecycle service leaked postgres password: %+v", payload.BackingService.Spec.Postgres)
	if payload.BackingService.RuntimeStatus == nil || payload.BackingService.RuntimeStatus.Phase != model.ManagedPostgresRuntimePhaseSuspending {
		t.Fatalf("accepted response must project suspending phase, got %+v", payload.BackingService.RuntimeStatus)
	}

	persisted, err := stateStore.GetBackingService(service.ID)
	mustNoErr(t, err)
	if persisted.Spec.Postgres == nil || persisted.Spec.Postgres.Suspended {
		t.Fatalf("desired state must not persist before controller verification, got %+v", persisted.Spec.Postgres)
	}
	assertBackingServiceLifecycleAudit(t, stateStore, app.TenantID, "backing_service.suspend", "accepted")
}

func TestResumeBackingServiceQueuesOperationAndProjectsResumingState(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 0)
	suspend, err := stateStore.CreateOperation(model.Operation{
		TenantID:  app.TenantID,
		Type:      model.OperationTypeDatabaseSuspend,
		AppID:     app.ID,
		ServiceID: service.ID,
	})
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperation(suspend.ID, "", "suspended for resume test"); err != nil {
		t.Fatalf("complete setup suspend operation: %v", err)
	}
	service, err = stateStore.GetBackingService(service.ID)
	mustNoErr(t, err)

	response := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resume", apiKey, nil, http.StatusAccepted)
	var payload struct {
		BackingService model.BackingService `json:"backing_service"`
		Operation      model.Operation      `json:"operation"`
	}
	mustDecodeJSON(t, response, &payload)
	testkit.Requiref(t, !(payload.Operation.Type != model.OperationTypeDatabaseResume || payload.Operation.AppID != app.ID), "unexpected resume operation: %+v", payload.Operation)
	if payload.BackingService.Spec.Postgres == nil || payload.BackingService.Spec.Postgres.Suspended {
		t.Fatalf("accepted response must project desired suspended=false, got %+v", payload.BackingService.Spec.Postgres)
	}
	if payload.BackingService.RuntimeStatus == nil || payload.BackingService.RuntimeStatus.Phase != model.ManagedPostgresRuntimePhaseResuming {
		t.Fatalf("accepted response must project resuming phase, got %+v", payload.BackingService.RuntimeStatus)
	}
	persisted, err := stateStore.GetBackingService(service.ID)
	mustNoErr(t, err)
	if persisted.Spec.Postgres == nil || !persisted.Spec.Postgres.Suspended {
		t.Fatalf("resume must not persist before controller verification, got %+v", persisted.Spec.Postgres)
	}
}

func TestSuspendBackingServiceRejectsRunningOwnerWithoutBinding(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 1)
	for _, binding := range app.Bindings {
		if binding.ServiceID != service.ID {
			continue
		}
		if _, err := stateStore.UnbindBackingService(binding.ID); err != nil {
			t.Fatalf("remove owner binding: %v", err)
		}
	}
	app, err := stateStore.GetApp(app.ID)
	mustNoErr(t, err)
	testkit.Require(t, !app.HasServiceBinding(service.ID), "test setup still has a service binding")

	response := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/suspend", apiKey, nil, http.StatusConflict)
	if !strings.Contains(response.Body.String(), "stop every app") {
		t.Fatalf("expected actionable running-app rejection, got %s", response.Body.String())
	}
	operations, err := stateStore.ListOperations(app.TenantID, false)
	mustNoErr(t, err)
	testkit.Requiref(t, len(operations) == 0, "unsafe suspend must not queue an operation, got %+v", operations)
	assertBackingServiceLifecycleAudit(t, stateStore, app.TenantID, "backing_service.suspend", "rejected_bound_app_running")
}

func TestSuspendBackingServiceFailsClosedWithoutFreshRuntimeProof(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 0)
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		return nil, errors.New("kubernetes API unavailable")
	}
	mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/suspend", apiKey, nil, http.StatusServiceUnavailable)
	assertNoLifecycleOperation(t, stateStore, app.TenantID)
	assertBackingServiceLifecycleAudit(t, stateStore, app.TenantID, "backing_service.suspend", "observation_unavailable")
}

func TestSuspendBackingServiceFailsClosedWhenManagedAppStatusIsMissing(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 0)
	installManagedAppInventoryServer(t, server, nil)
	mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/suspend", apiKey, nil, http.StatusServiceUnavailable)
	assertNoLifecycleOperation(t, stateStore, app.TenantID)
}

func TestBackingServiceLifecycleRetryReusesSameOperationAndOppositeConflicts(t *testing.T) {
	t.Parallel()

	stateStore, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 0)
	first := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/suspend", apiKey, nil, http.StatusAccepted)
	var firstPayload struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, first, &firstPayload)
	testkit.Require(t, firstPayload.Operation.ID != "", "expected first lifecycle operation id")
	auditsBefore := countAuditAction(t, stateStore, app.TenantID, "backing_service.suspend")
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		return nil, errors.New("runtime inventory unavailable during network retry")
	}

	retry := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/suspend", apiKey, nil, http.StatusAccepted)
	var retryPayload struct {
		Operation model.Operation `json:"operation"`
	}
	mustDecodeJSON(t, retry, &retryPayload)
	testkit.Requiref(t, retryPayload.Operation.ID == firstPayload.Operation.ID, "expected retry to reuse operation %s, got %s", firstPayload.Operation.ID, retryPayload.Operation.ID)
	operations, err := stateStore.ListOperations(app.TenantID, false)
	mustNoErr(t, err)
	activeLifecycleCount := 0
	for _, operation := range operations {
		if operation.ServiceID == service.ID && operation.Type == model.OperationTypeDatabaseSuspend &&
			(operation.Status == model.OperationStatusPending || operation.Status == model.OperationStatusRunning || operation.Status == model.OperationStatusWaitingAgent) {
			activeLifecycleCount++
		}
	}
	testkit.Requiref(t, activeLifecycleCount == 1, "expected one active lifecycle operation, got %d from %+v", activeLifecycleCount, operations)
	if auditsAfter := countAuditAction(t, stateStore, app.TenantID, "backing_service.suspend"); auditsAfter != auditsBefore {
		t.Fatalf("idempotent retry duplicated accepted audit: before=%d after=%d", auditsBefore, auditsAfter)
	}

	mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+"/resume", apiKey, nil, http.StatusConflict)
}

func TestBackingServiceLifecycleConvergenceMatchesControllerReadiness(t *testing.T) {
	t.Parallel()

	service := model.BackingService{
		Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Instances: 3}},
		RuntimeStatus: &model.BackingServiceRuntimeStatus{
			Phase:            model.ManagedPostgresRuntimePhaseActive,
			ReadyInstances:   1,
			DesiredInstances: 3,
		},
	}
	testkit.Require(t, backingServiceLifecycleConverged(service, false), "primary-ready active service must be considered converged while replicas recover")
	service.Spec.Postgres.Suspended = true
	service.RuntimeStatus.Phase = model.ManagedPostgresRuntimePhaseSuspended
	service.RuntimeStatus.ReadyInstances = 0
	testkit.Require(t, backingServiceLifecycleConverged(service, true), "hibernated service with zero ready instances must be considered converged")
}

func TestBackingServiceGetOverlaysObservedRuntimeStatus(t *testing.T) {
	t.Parallel()

	_, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 0)
	cacheManagedPostgresStatus(server, app.ID, runtime.ManagedBackingServiceStatus{
		ServiceID:        service.ID,
		Phase:            model.ManagedPostgresRuntimePhaseSuspended,
		Message:          "hibernated",
		ReadyInstances:   0,
		DesiredInstances: 1,
	})
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		return nil, errors.New("runtime status refresh unavailable")
	}
	response := mustJSONRequest(t, server, http.MethodGet, "/v1/backing-services/"+service.ID, apiKey, nil, http.StatusOK)
	var payload struct {
		BackingService model.BackingService `json:"backing_service"`
	}
	mustDecodeJSON(t, response, &payload)
	if payload.BackingService.RuntimeStatus == nil || payload.BackingService.RuntimeStatus.Phase != model.ManagedPostgresRuntimePhaseSuspended {
		t.Fatalf("expected observed suspended runtime status, got %+v", payload.BackingService.RuntimeStatus)
	}
	persisted, err := server.store.GetBackingService(service.ID)
	mustNoErr(t, err)
	if persisted.RuntimeStatus != nil {
		t.Fatalf("observed runtime status must not be persisted, got %+v", persisted.RuntimeStatus)
	}
}

func TestBackingServiceLifecycleRefreshesStaleTransitionToTerminal(t *testing.T) {
	for _, test := range []struct {
		name              string
		suspended         bool
		transitionalPhase string
		terminalPhase     string
		terminalReady     int
		endpoint          string
	}{
		{
			name:              "suspend",
			suspended:         true,
			transitionalPhase: model.ManagedPostgresRuntimePhaseSuspending,
			terminalPhase:     model.ManagedPostgresRuntimePhaseSuspended,
			terminalReady:     0,
			endpoint:          "/suspend",
		},
		{
			name:              "resume",
			suspended:         false,
			transitionalPhase: model.ManagedPostgresRuntimePhaseResuming,
			terminalPhase:     model.ManagedPostgresRuntimePhaseActive,
			terminalReady:     1,
			endpoint:          "/resume",
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			stateStore, server, apiKey, app, service := managedPostgresLifecycleFixture(t, 0)
			completeManagedPostgresLifecycleForTest(t, stateStore, app, service, model.OperationTypeDatabaseSuspend)
			if !test.suspended {
				completeManagedPostgresLifecycleForTest(t, stateStore, app, service, model.OperationTypeDatabaseResume)
			}
			service, err := stateStore.GetBackingService(service.ID)
			mustNoErr(t, err)
			cacheManagedPostgresStatus(server, app.ID, runtime.ManagedBackingServiceStatus{
				ServiceID:        service.ID,
				Phase:            test.transitionalPhase,
				ReadyInstances:   0,
				DesiredInstances: 1,
			})
			installManagedAppInventoryServer(t, server, []runtime.ManagedAppObject{{
				APIVersion: runtime.ManagedAppAPIVersion,
				Kind:       runtime.ManagedAppKind,
				Spec: runtime.ManagedAppSpec{
					AppID:     app.ID,
					TenantID:  app.TenantID,
					ProjectID: app.ProjectID,
					Name:      app.Name,
				},
				Status: runtime.ManagedAppStatus{
					Phase:           runtime.ManagedAppPhaseDisabled,
					DesiredReplicas: 0,
					ReadyReplicas:   0,
					BackingServices: []runtime.ManagedBackingServiceStatus{{
						ServiceID:        service.ID,
						Phase:            test.terminalPhase,
						ReadyInstances:   test.terminalReady,
						DesiredInstances: 1,
					}},
				},
			}})

			getResponse := mustJSONRequest(t, server, http.MethodGet, "/v1/backing-services/"+service.ID, apiKey, nil, http.StatusOK)
			var getPayload struct {
				BackingService model.BackingService `json:"backing_service"`
			}
			mustDecodeJSON(t, getResponse, &getPayload)
			if getPayload.BackingService.RuntimeStatus == nil || getPayload.BackingService.RuntimeStatus.Phase != test.terminalPhase {
				t.Fatalf("expected fresh terminal phase %q, got %+v", test.terminalPhase, getPayload.BackingService.RuntimeStatus)
			}

			before, err := stateStore.ListOperations(app.TenantID, false)
			mustNoErr(t, err)
			repeat := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/"+service.ID+test.endpoint, apiKey, nil, http.StatusOK)
			var repeatPayload struct {
				AlreadyCurrent bool `json:"already_current"`
			}
			mustDecodeJSON(t, repeat, &repeatPayload)
			testkit.Require(t, repeatPayload.AlreadyCurrent, "expected already_current=true after fresh terminal observation")
			after, err := stateStore.ListOperations(app.TenantID, false)
			mustNoErr(t, err)
			testkit.Requiref(t, len(after) == len(before), "terminal repeat queued a duplicate operation: before=%d after=%d", len(before), len(after))
		})
	}
}

func TestBackingServiceLifecycleEnforcesProjectScopedPrincipal(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Project Scoped Postgres")
	raiseManagedTestCap(t, stateStore, tenant.ID)
	projectA := mustCreateProject(t, stateStore, tenant.ID, "project-a", "")
	projectB := mustCreateProject(t, stateStore, tenant.ID, "project-b", "")
	createDisabled := func(project model.Project, name string) (model.App, model.BackingService) {
		app, err := stateStore.CreateApp(tenant.ID, project.ID, name, "", model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: model.DefaultManagedRuntimeID,
			Postgres: &model.AppPostgresSpec{
				Database:    name,
				User:        name,
				Password:    name + "-secret",
				StorageSize: "1Gi",
				Resources: &model.ResourceSpec{
					CPUMilliCores:   500,
					MemoryMebibytes: 512,
				},
			},
		})
		mustNoErr(t, err)
		zero := 0
		scale, err := stateStore.CreateOperation(model.Operation{TenantID: tenant.ID, Type: model.OperationTypeScale, AppID: app.ID, DesiredReplicas: &zero})
		mustNoErr(t, err)
		if _, err := stateStore.CompleteManagedOperation(scale.ID, "", "disabled"); err != nil {
			t.Fatalf("complete disable for %s: %v", name, err)
		}
		app, err = stateStore.GetApp(app.ID)
		mustNoErr(t, err)
		return app, app.BackingServices[0]
	}
	appA, serviceA := createDisabled(projectA, "postgres-a")
	_, serviceB := createDisabled(projectB, "postgres-b")
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	principal := model.Principal{
		ActorType: model.ActorTypeWorkload,
		ActorID:   "project-scoped-test",
		TenantID:  tenant.ID,
		ProjectID: projectA.ID,
		AppID:     appA.ID,
		Scopes:    map[string]struct{}{"app.write": {}},
	}

	otherRequest := httptest.NewRequest(http.MethodPost, "/v1/backing-services/"+serviceB.ID+"/suspend", nil)
	otherRequest.SetPathValue("id", serviceB.ID)
	otherRecorder := httptest.NewRecorder()
	if _, allowed := server.loadAuthorizedBackingService(otherRecorder, otherRequest, principal); allowed {
		t.Fatal("project-scoped principal unexpectedly authorized for another project")
	}
	mustStatus(t, otherRecorder, http.StatusForbidden)

	sameRequest := httptest.NewRequest(http.MethodPost, "/v1/backing-services/"+serviceA.ID+"/suspend", nil)
	sameRequest.SetPathValue("id", serviceA.ID)
	sameRecorder := httptest.NewRecorder()
	loaded, allowed := server.loadAuthorizedBackingService(sameRecorder, sameRequest, principal)
	if !allowed || loaded.ID != serviceA.ID {
		t.Fatalf("same-project backing service should be authorized, allowed=%v service=%+v body=%s", allowed, loaded, sameRecorder.Body.String())
	}
	filtered := filterBackingServicesForPrincipal(principal, []model.BackingService{serviceA, serviceB})
	testkit.Requiref(t, !(len(filtered) != 1 || filtered[0].ID != serviceA.ID), "expected project-scoped list filter to retain only service A, got %+v", filtered)
}

func completeManagedPostgresLifecycleForTest(t *testing.T, stateStore *store.Store, app model.App, service model.BackingService, operationType string) {
	t.Helper()
	operation, err := stateStore.CreateOperation(model.Operation{
		TenantID:  app.TenantID,
		Type:      operationType,
		AppID:     app.ID,
		ServiceID: service.ID,
	})
	mustNoErr(t, err)
	if _, err := stateStore.CompleteManagedOperation(operation.ID, "", "terminal lifecycle test setup"); err != nil {
		t.Fatalf("complete %s setup operation: %v", operationType, err)
	}
}

func managedPostgresLifecycleFixture(t *testing.T, replicas int) (*store.Store, *Server, string, model.App, model.BackingService) {
	t.Helper()
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Lifecycle Tenant")
	raiseManagedTestCap(t, stateStore, tenant.ID)
	project := mustCreateProject(t, stateStore, tenant.ID, "database", "")
	app, err := stateStore.CreateApp(tenant.ID, project.ID, "postgres-owner", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: "runtime_managed_shared",
		Postgres: &model.AppPostgresSpec{
			Database:    "demo",
			User:        "demo",
			Password:    "lifecycle-secret",
			StorageSize: "1Gi",
			Resources: &model.ResourceSpec{
				CPUMilliCores:   750,
				MemoryMebibytes: 1024,
			},
		},
	})
	mustNoErr(t, err)
	testkit.Requiref(t, len(app.BackingServices) == 1, "expected one owned backing service, got %+v", app.BackingServices)
	if replicas == 0 {
		zero := 0
		op, err := stateStore.CreateOperation(model.Operation{
			TenantID:        tenant.ID,
			Type:            model.OperationTypeScale,
			AppID:           app.ID,
			DesiredReplicas: &zero,
		})
		mustNoErr(t, err)
		if _, err := stateStore.CompleteManagedOperation(op.ID, "", "disabled for database lifecycle test"); err != nil {
			t.Fatalf("complete app disable: %v", err)
		}
		app, err = stateStore.GetApp(app.ID)
		mustNoErr(t, err)
	}
	_, apiKey := mustCreateAPIKey(t, stateStore, tenant.ID, "database-operator", []string{"app.write"})
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	phase := runtime.ManagedAppPhaseReady
	if replicas == 0 {
		phase = runtime.ManagedAppPhaseDisabled
	}
	installManagedAppInventoryServer(t, server, []runtime.ManagedAppObject{{
		APIVersion: runtime.ManagedAppAPIVersion,
		Kind:       runtime.ManagedAppKind,
		Metadata: runtime.ManagedAppMeta{
			Name:      runtime.ManagedAppResourceName(app),
			Namespace: runtime.NamespaceForTenant(app.TenantID),
		},
		Spec: runtime.ManagedAppSpec{AppID: app.ID, TenantID: app.TenantID, ProjectID: app.ProjectID, Name: app.Name},
		Status: runtime.ManagedAppStatus{
			Phase:           phase,
			DesiredReplicas: replicas,
			ReadyReplicas:   replicas,
			BackingServices: []runtime.ManagedBackingServiceStatus{{
				ServiceID:        app.BackingServices[0].ID,
				Phase:            model.ManagedPostgresRuntimePhaseActive,
				ReadyInstances:   1,
				DesiredInstances: 1,
			}},
		},
	}})
	return stateStore, server, apiKey, app, app.BackingServices[0]
}

func installManagedAppInventoryServer(t *testing.T, server *Server, items []runtime.ManagedAppObject) {
	t.Helper()
	kubeAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string]any{"items": items}); err != nil {
			t.Errorf("encode managed app inventory: %v", err)
		}
	}))
	t.Cleanup(kubeAPI.Close)
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		return &managedAppStatusClient{client: kubeAPI.Client(), baseURL: kubeAPI.URL, bearerToken: "test"}, nil
	}
}

func cacheManagedPostgresStatus(server *Server, appID string, status runtime.ManagedBackingServiceStatus) {
	now := time.Now()
	server.managedAppStatusCache.SetList(managedAppStatusListData{
		Items: map[string]runtime.ManagedAppObject{
			appID: {
				Spec: runtime.ManagedAppSpec{AppID: appID},
				Status: runtime.ManagedAppStatus{
					BackingServices: []runtime.ManagedBackingServiceStatus{status},
				},
			},
		},
		OK:          true,
		RefreshedAt: now,
		ExpiresAt:   now.Add(time.Minute),
	})
}

func assertBackingServiceLifecycleAudit(t *testing.T, stateStore *store.Store, tenantID, action, result string) {
	t.Helper()
	events, err := stateStore.ListAuditEvents(tenantID, false, 100)
	mustNoErr(t, err)
	for _, event := range events {
		if event.Action == action && event.Metadata["result"] == result {
			return
		}
	}
	t.Fatalf("expected audit action=%q result=%q, got %+v", action, result, events)
}

func countAuditAction(t *testing.T, stateStore *store.Store, tenantID, action string) int {
	t.Helper()
	events, err := stateStore.ListAuditEvents(tenantID, false, 100)
	mustNoErr(t, err)
	count := 0
	for _, event := range events {
		if event.Action == action {
			count++
		}
	}
	return count
}

func assertNoLifecycleOperation(t *testing.T, stateStore *store.Store, tenantID string) {
	t.Helper()
	operations, err := stateStore.ListOperations(tenantID, false)
	mustNoErr(t, err)
	for _, operation := range operations {
		testkit.Requiref(t, !(operation.Type == model.OperationTypeDatabaseSuspend || operation.Type == model.OperationTypeDatabaseResume), "unexpected lifecycle operation: %+v", operation)
	}
}

func TestManagedPostgresOrphanListAndAdoptAreAdminOnlyAndSecretSafe(t *testing.T) {
	t.Parallel()

	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Orphan Tenant")
	raiseManagedTestCap(t, stateStore, tenant.ID)
	project := mustCreateProject(t, stateStore, tenant.ID, "retained", "")
	_, tenantKey := mustCreateAPIKey(t, stateStore, tenant.ID, "tenant-operator", []string{"app.write"})

	const bootstrapKey = "orphan-bootstrap-test-key"
	const databasePassword = "orphan-database-password-must-not-leak"
	const databaseURL = "postgres://orphan:orphan-dsn-secret@database:5432/orphan"
	const repositoryToken = "orphan-repository-token-must-not-leak"
	managed := retainedManagedPostgresOrphan(tenant.ID, project.ID, databasePassword, databaseURL, repositoryToken)
	managed.Spec.BackingServices[0].OwnerAppID = ""
	storageMode := "ready"
	var lifecyclePatches [][]map[string]any
	kubeAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		exactManagedAppPath := "/apis/" + runtime.ManagedAppAPIGroup + "/v1alpha1/namespaces/" + managed.Metadata.Namespace + "/" + runtime.ManagedAppPlural + "/" + managed.Metadata.Name
		if r.URL.Path == exactManagedAppPath {
			if r.Method == http.MethodPatch {
				var patch []map[string]any
				if err := json.NewDecoder(r.Body).Decode(&patch); err != nil {
					t.Errorf("decode managed app lifecycle patch: %v", err)
				}
				lifecyclePatches = append(lifecyclePatches, patch)
				_ = json.NewEncoder(w).Encode(managed)
				return
			}
			if err := json.NewEncoder(w).Encode(managed); err != nil {
				t.Errorf("encode exact managed app: %v", err)
			}
			return
		}
		if r.URL.Path == "/apis/"+runtime.ManagedAppAPIGroup+"/v1alpha1/"+runtime.ManagedAppPlural {
			if err := json.NewEncoder(w).Encode(map[string]any{"items": []runtime.ManagedAppObject{managed}}); err != nil {
				t.Errorf("encode managed app list: %v", err)
			}
			return
		}
		deployments := runtime.ManagedBackingServiceDeployments(runtime.AppFromManagedApp(managed), managed.Spec.Scheduling)
		if len(deployments) != 1 {
			t.Errorf("expected one managed postgres deployment, got %+v", deployments)
			http.Error(w, "invalid test deployment", http.StatusInternalServerError)
			return
		}
		clusterName := deployments[0].ResourceName
		if strings.Contains(r.URL.Path, "/deployments/") {
			if storageMode == "forbidden" {
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			}
			replicas := 0
			if storageMode == "deployment-nonzero" {
				replicas = 1
			}
			deletionTimestamp := ""
			if storageMode == "deployment-deleting" {
				deletionTimestamp = time.Now().UTC().Format(time.RFC3339)
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name":              runtime.RuntimeAppResourceName(runtime.AppFromManagedApp(managed)),
					"uid":               "app-deployment-orphan-api-test-uid",
					"generation":        9,
					"deletionTimestamp": deletionTimestamp,
					"ownerReferences":   []map[string]any{{"uid": managed.Metadata.UID}},
				},
				"spec": map[string]any{"replicas": replicas},
				"status": map[string]any{
					"observedGeneration":  9,
					"replicas":            replicas,
					"updatedReplicas":     replicas,
					"readyReplicas":       replicas,
					"availableReplicas":   replicas,
					"unavailableReplicas": 0,
				},
			})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/pods") {
			items := []map[string]any{}
			if storageMode == "terminating-pod" {
				items = append(items, map[string]any{"metadata": map[string]any{
					"name":              "terminating-orphan-app-pod",
					"deletionTimestamp": time.Now().UTC().Format(time.RFC3339),
					"labels":            map[string]string{runtime.FugueLabelAppID: managed.Spec.AppID},
				}})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}
		if strings.Contains(r.URL.Path, "/clusters/") {
			switch storageMode {
			case "forbidden":
				http.Error(w, "forbidden", http.StatusForbidden)
				return
			case "missing":
				http.Error(w, "not found", http.StatusNotFound)
				return
			}
			deletionTimestamp := ""
			if storageMode == "deleting" {
				deletionTimestamp = time.Now().UTC().Format(time.RFC3339)
			}
			ownerUID := managed.Metadata.UID
			if storageMode == "foreign-owner" {
				ownerUID = "different-managed-app-uid"
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"metadata": map[string]any{
					"name":              clusterName,
					"uid":               "cnpg-cluster-orphan-api-test-uid",
					"deletionTimestamp": deletionTimestamp,
					"annotations":       map[string]string{runtime.CloudNativePGHibernationAnno: runtime.CloudNativePGHibernationOff},
					"ownerReferences":   []map[string]any{{"uid": ownerUID}},
				},
				"spec": map[string]any{"instances": 1},
				"status": map[string]any{
					"readyInstances": 1,
					"currentPrimary": "orphan-postgres-1",
				},
			})
			return
		}
		if strings.HasSuffix(r.URL.Path, "/persistentvolumeclaims") {
			items := []map[string]any{}
			if storageMode != "zero-pvc" {
				deletionTimestamp := ""
				if storageMode == "deleting-pvc" {
					deletionTimestamp = time.Now().UTC().Format(time.RFC3339)
				}
				items = append(items, map[string]any{
					"metadata": map[string]any{
						"name":              clusterName + "-1",
						"deletionTimestamp": deletionTimestamp,
						"labels":            map[string]string{"cnpg.io/cluster": clusterName},
					},
					"status": map[string]any{"phase": "Bound"},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
			return
		}
		http.Error(w, "not found", http.StatusNotFound)
	}))
	t.Cleanup(kubeAPI.Close)

	server := NewServer(stateStore, auth.New(stateStore, bootstrapKey), nil, ServerConfig{})
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		return &managedAppStatusClient{client: kubeAPI.Client(), baseURL: kubeAPI.URL, bearerToken: "test"}, nil
	}
	cacheManagedAppObject(server, managed)

	mustJSONRequest(t, server, http.MethodGet, "/v1/backing-services/orphans", tenantKey, nil, http.StatusForbidden)
	list := mustJSONRequest(t, server, http.MethodGet, "/v1/backing-services/orphans", bootstrapKey, nil, http.StatusOK)
	assertResponseOmitsSecrets(t, list.Body.String(), databasePassword, databaseURL, repositoryToken)
	var listPayload struct {
		Orphans []managedPostgresOrphanSummary `json:"orphans"`
	}
	mustDecodeJSON(t, list, &listPayload)
	testkit.Requiref(t, !(len(listPayload.Orphans) != 1 || listPayload.Orphans[0].AppID != managed.Spec.AppID || len(listPayload.Orphans[0].BackingServices) != 1), "unexpected orphan summary: %+v", listPayload.Orphans)
	if !listPayload.Orphans[0].Actionable || listPayload.Orphans[0].ValidationStatus != managedPostgresOrphanValidationReady {
		t.Fatalf("expected storage-verified actionable orphan, got %+v", listPayload.Orphans[0])
	}
	if service := listPayload.Orphans[0].BackingServices[0]; service.RuntimePhase != model.ManagedPostgresRuntimePhaseActive || service.ReadyInstances == nil || *service.ReadyInstances != 1 {
		t.Fatalf("expected live CNPG runtime observation, got %+v", service)
	}
	storageMode = "foreign-owner"
	conflictList := mustJSONRequest(t, server, http.MethodGet, "/v1/backing-services/orphans", bootstrapKey, nil, http.StatusOK)
	var conflictPayload struct {
		Orphans []managedPostgresOrphanSummary `json:"orphans"`
	}
	mustDecodeJSON(t, conflictList, &conflictPayload)
	testkit.Requiref(t, !(len(conflictPayload.Orphans) != 1 || conflictPayload.Orphans[0].Actionable || conflictPayload.Orphans[0].ValidationStatus != managedPostgresOrphanValidationConflict || !strings.Contains(conflictPayload.Orphans[0].ValidationMessage, "not owned")), "expected visible non-actionable ownership conflict, got %+v", conflictPayload.Orphans)
	storageMode = "ready"
	mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/suspend", tenantKey, nil, http.StatusForbidden)
	mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/resume", bootstrapKey, nil, http.StatusOK)
	testkit.Requiref(t, !(len(lifecyclePatches) != 1 || len(lifecyclePatches[0]) != 3 || lifecyclePatches[0][0]["path"] != "/metadata/uid" || lifecyclePatches[0][0]["value"] != managed.Metadata.UID || lifecyclePatches[0][1]["value"] != managed.Metadata.ResourceVersion), "already-resumed request must persist explicit intent with UID/version fencing: %+v", lifecyclePatches)
	annotations := lifecyclePatches[0][2]["value"].(map[string]any)
	testkit.Requiref(t, annotations[runtime.FugueAnnotationOrphanPostgresLifecycle] == runtime.OrphanPostgresLifecycleExplicit, "already-resumed request must override automatic hibernation: %+v", annotations)
	lifecyclePatches = nil
	suspend := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/suspend", bootstrapKey, nil, http.StatusAccepted)
	assertResponseOmitsSecrets(t, suspend.Body.String(), databasePassword, databaseURL, repositoryToken)
	testkit.Requiref(t, !(len(lifecyclePatches) != 1 || len(lifecyclePatches[0]) != 4 || lifecyclePatches[0][0]["path"] != "/metadata/uid" || lifecyclePatches[0][0]["value"] != managed.Metadata.UID || lifecyclePatches[0][1]["value"] != managed.Metadata.ResourceVersion), "expected one resource-version-fenced lifecycle patch, got %+v", lifecyclePatches)
	if lifecyclePatches[0][2]["path"] != "/spec/backingServices/0/spec/postgres/suspended" || lifecyclePatches[0][2]["value"] != true || lifecyclePatches[0][3]["path"] != "/metadata/annotations" {
		t.Fatalf("expected lifecycle patch to contain only suspended field and explicit intent annotation, got %+v", lifecyclePatches[0])
	}
	for _, test := range []struct {
		mode       string
		statusCode int
	}{
		{mode: "missing", statusCode: http.StatusConflict},
		{mode: "deleting", statusCode: http.StatusConflict},
		{mode: "zero-pvc", statusCode: http.StatusConflict},
		{mode: "deleting-pvc", statusCode: http.StatusConflict},
		{mode: "deployment-nonzero", statusCode: http.StatusConflict},
		{mode: "deployment-deleting", statusCode: http.StatusConflict},
		{mode: "terminating-pod", statusCode: http.StatusConflict},
		{mode: "forbidden", statusCode: http.StatusServiceUnavailable},
	} {
		storageMode = test.mode
		blocked := performJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/adopt", bootstrapKey, nil)
		if blocked.Code != test.statusCode {
			t.Fatalf("expected storage mode %s status %d, got %d body=%s", test.mode, test.statusCode, blocked.Code, blocked.Body.String())
		}
		if _, err := stateStore.GetApp(managed.Spec.AppID); !errors.Is(err, store.ErrNotFound) {
			t.Fatalf("storage mode %s must not create an app, got %v", test.mode, err)
		}
	}
	storageMode = "ready"

	orphanMessage := managed.Status.Message
	managed.Status.Message = "managed app disabled without orphan evidence"
	mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/adopt", bootstrapKey, nil, http.StatusConflict)
	if _, err := stateStore.GetApp(managed.Spec.AppID); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("non-orphan snapshot must not create an app, got %v", err)
	}
	managed.Status.Message = orphanMessage

	adopt := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/adopt", bootstrapKey, nil, http.StatusCreated)
	assertResponseOmitsSecrets(t, adopt.Body.String(), databasePassword, databaseURL, repositoryToken)
	var adoptPayload struct {
		App             model.App              `json:"app"`
		BackingServices []model.BackingService `json:"backing_services"`
		AlreadyAdopted  bool                   `json:"already_adopted"`
	}
	mustDecodeJSON(t, adopt, &adoptPayload)
	testkit.Requiref(t, !(adoptPayload.AlreadyAdopted || adoptPayload.App.Spec.Replicas != 0 || adoptPayload.App.Status.CurrentReplicas != 0), "adopted app must remain disabled: %+v", adoptPayload.App)
	testkit.Requiref(t, !(len(adoptPayload.BackingServices) != 1 || adoptPayload.BackingServices[0].Spec.Postgres == nil || adoptPayload.BackingServices[0].Spec.Postgres.Password != apiRedactedSecretValue), "expected one redacted adopted service, got %+v", adoptPayload.BackingServices)
	if adoptPayload.BackingServices[0].OwnerAppID != managed.Spec.AppID {
		t.Fatalf("expected exclusive bound service ownership to transfer to restored app, got %+v", adoptPayload.BackingServices[0])
	}

	managed.Status.Message = "managed app disabled after ownership was restored"
	managed.Metadata.ResourceVersion = "4243"
	again := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/adopt", bootstrapKey, nil, http.StatusOK)
	var againPayload struct {
		AlreadyAdopted bool `json:"already_adopted"`
	}
	mustDecodeJSON(t, again, &againPayload)
	testkit.Require(t, againPayload.AlreadyAdopted, "expected already_adopted=true on repeat adoption")
	managed.Spec.BackingServices[0].Spec.Postgres.Password = "changed-retained-password-must-not-leak"
	managed.Metadata.Generation++
	managed.Metadata.ResourceVersion = "4244"
	changed := mustJSONRequest(t, server, http.MethodPost, "/v1/backing-services/orphans/"+managed.Spec.AppID+"/adopt", bootstrapKey, nil, http.StatusConflict)
	assertResponseOmitsSecrets(t, changed.Body.String(), "changed-retained-password-must-not-leak")
	persisted, err := stateStore.GetBackingService("service_orphan_api_test")
	mustNoErr(t, err)
	if persisted.Spec.Postgres == nil || persisted.Spec.Postgres.Password != databasePassword {
		t.Fatalf("conflicting retry mutated retained service: %+v", persisted.Spec.Postgres)
	}
	events, err := stateStore.ListAuditEvents("", true, 100)
	mustNoErr(t, err)
	var foundVersionedAudit bool
	for _, event := range events {
		if event.Action == "backing_service.orphan.adopt" &&
			event.TargetID == managed.Spec.AppID &&
			event.Metadata["managed_app_uid"] == managed.Metadata.UID &&
			event.Metadata["managed_app_resource_version"] == managed.Metadata.ResourceVersion {
			foundVersionedAudit = true
			break
		}
	}
	testkit.Requiref(t, foundVersionedAudit, "expected adoption audit to identify exact managed app revision, got %+v", events)
}

func TestManagedAppInventoryRejectsDuplicateAppID(t *testing.T) {
	t.Parallel()

	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: "app-duplicate", Namespace: "tenant-demo"},
		Spec:     runtime.ManagedAppSpec{AppID: "app_duplicate", TenantID: "tenant-demo"},
	}
	kubeAPI := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"items": []runtime.ManagedAppObject{managed, managed}})
	}))
	t.Cleanup(kubeAPI.Close)
	client := &managedAppStatusClient{client: kubeAPI.Client(), baseURL: kubeAPI.URL, bearerToken: "test"}
	if _, err := client.listManagedAppsByAppID(context.Background()); err == nil || !strings.Contains(err.Error(), "duplicate appID") {
		t.Fatalf("expected duplicate appID inventory rejection, got %v", err)
	}
}

func TestManagedPostgresOrphanCandidateRequiresCanonicalResourceIdentity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		mutate func(*runtime.ManagedAppObject)
	}{
		{name: "wrong namespace", mutate: func(managed *runtime.ManagedAppObject) { managed.Metadata.Namespace = "unexpected-namespace" }},
		{name: "missing uid", mutate: func(managed *runtime.ManagedAppObject) { managed.Metadata.UID = "" }},
		{name: "missing resource version", mutate: func(managed *runtime.ManagedAppObject) { managed.Metadata.ResourceVersion = "" }},
		{name: "deleting", mutate: func(managed *runtime.ManagedAppObject) {
			managed.Metadata.DeletionTimestamp = time.Now().UTC().Format(time.RFC3339)
		}},
		{name: "stale orphan generation", mutate: func(managed *runtime.ManagedAppObject) { managed.Metadata.Generation++ }},
		{name: "workload zero unverified", mutate: func(managed *runtime.ManagedAppObject) { managed.Status.Conditions[0].Status = "False" }},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			managed := retainedManagedPostgresOrphan("tenant_identity", "project_identity", "password", "dsn", "token")
			test.mutate(&managed)
			if _, _, eligible := managedPostgresOrphanCandidate(managed); eligible {
				t.Fatalf("unsafe managed app must not be adoptable: %+v", managed.Metadata)
			}
		})
	}
}

func TestManagedPostgresOrphanListCandidatePreservesReconciliationTransitions(t *testing.T) {
	t.Parallel()

	managed := retainedManagedPostgresOrphan("tenant_reconciling", "project_reconciling", "password", "dsn", "token")
	managed.Metadata.Generation++
	if summary, _, exact, listed := managedPostgresOrphanListCandidate(managed); !listed || exact || summary.AppID != managed.Spec.AppID {
		t.Fatalf("stale observed generation must remain listed but non-actionable: listed=%t exact=%t summary=%+v", listed, exact, summary)
	}
	managed.Status.Phase = runtime.ManagedAppPhaseProgressing
	managed.Status.Message = "orphaned managed app shutdown in progress; store app is missing"
	managed.Status.Conditions[0].Status = "False"
	managed.Status.Conditions[0].Reason = "ShuttingDown"
	if summary, _, exact, listed := managedPostgresOrphanListCandidate(managed); !listed || exact || summary.AppID != managed.Spec.AppID {
		t.Fatalf("orphan shutdown transition must remain listed but non-actionable: listed=%t exact=%t summary=%+v", listed, exact, summary)
	}
}

func TestManagedPostgresOrphanCandidateAcceptsExclusiveBoundServiceWithoutOwnerID(t *testing.T) {
	t.Parallel()

	managed := retainedManagedPostgresOrphan("tenant_bound", "project_bound", "password", "dsn", "token")
	managed.Spec.BackingServices[0].OwnerAppID = ""
	if _, _, eligible := managedPostgresOrphanCandidate(managed); !eligible {
		t.Fatal("exclusive managed postgres binding must remain adoptable when legacy owner_app_id is empty")
	}
}

func TestManagedPostgresOrphanCandidateRejectsSnapshotThatStorePreflightWouldReject(t *testing.T) {
	t.Parallel()

	managed := retainedManagedPostgresOrphan("tenant_preflight", "project_preflight", "password", "dsn", "token")
	managed.Spec.BackingServices[0].Spec.Postgres.Password = ""
	if _, _, eligible := managedPostgresOrphanCandidate(managed); eligible {
		t.Fatal("orphan missing retained database password must not be listed as adoptable")
	}
}

func retainedManagedPostgresOrphan(tenantID, projectID, password, databaseURL, repositoryToken string) runtime.ManagedAppObject {
	appID := "app_orphan_api_test"
	now := time.Now().UTC()
	return runtime.ManagedAppObject{
		APIVersion: runtime.ManagedAppAPIVersion,
		Kind:       runtime.ManagedAppKind,
		Metadata: runtime.ManagedAppMeta{
			Name:            "app-orphan-api-test",
			Namespace:       runtime.NamespaceForTenant(tenantID),
			UID:             "managed-app-orphan-api-test-uid",
			ResourceVersion: "4242",
			Generation:      7,
		},
		Spec: runtime.ManagedAppSpec{
			AppID:     appID,
			TenantID:  tenantID,
			ProjectID: projectID,
			Name:      "orphan-api-test",
			Source:    &model.AppSource{RepoURL: "https://github.com/example/private", RepoAuthToken: repositoryToken},
			AppSpec: model.AppSpec{
				Image:     "ghcr.io/example/demo:latest",
				Ports:     []int{8080},
				Replicas:  3,
				RuntimeID: "runtime_managed_shared",
			},
			Bindings: []model.ServiceBinding{{
				ID:        "binding_orphan_api_test",
				TenantID:  tenantID,
				AppID:     appID,
				ServiceID: "service_orphan_api_test",
				Alias:     "postgres",
				Env:       map[string]string{"DATABASE_URL": databaseURL, "DB_PASSWORD": password},
				CreatedAt: now,
				UpdatedAt: now,
			}},
			BackingServices: []model.BackingService{{
				ID:          "service_orphan_api_test",
				TenantID:    tenantID,
				ProjectID:   projectID,
				OwnerAppID:  appID,
				Name:        "orphan-postgres",
				Type:        model.BackingServiceTypePostgres,
				Provisioner: model.BackingServiceProvisionerManaged,
				Status:      model.BackingServiceStatusActive,
				Spec: model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{
					RuntimeID:   "runtime_managed_shared",
					Database:    "orphan",
					User:        "orphan",
					Password:    password,
					ServiceName: "orphan-postgres",
					StorageSize: "20Gi",
					Instances:   1,
				}},
				CreatedAt: now,
				UpdatedAt: now,
			}},
		},
		Status: runtime.ManagedAppStatus{
			Phase:              runtime.ManagedAppPhaseDisabled,
			Message:            "orphaned managed app: app not found in store; disabled workload and retained storage for audit",
			ObservedGeneration: 7,
			Conditions: []runtime.ManagedAppCondition{{
				Type:   "OrphanWorkloadZero",
				Status: "True",
				Reason: "Verified",
			}},
		},
	}
}

func cacheManagedAppObject(server *Server, managed runtime.ManagedAppObject) {
	now := time.Now()
	server.managedAppStatusCache.SetList(managedAppStatusListData{
		Items:       map[string]runtime.ManagedAppObject{managed.Spec.AppID: managed},
		OK:          true,
		RefreshedAt: now,
		ExpiresAt:   now.Add(time.Minute),
	})
}

func assertResponseOmitsSecrets(t *testing.T, body string, secrets ...string) {
	t.Helper()
	for _, secret := range secrets {
		testkit.Requiref(t, !(secret != "" && strings.Contains(body, secret)), "response leaked secret %q: %s", secret, body)
	}
}
