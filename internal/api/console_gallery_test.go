package api

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestConsoleGalleryDistinguishesObservationUnknownFromConfirmedUnavailable(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	one, yes := 1, true
	app := model.App{
		ID: "app_demo", ProjectID: "project_demo",
		Spec:   model.AppSpec{Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: one},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: one},
	}
	ready := runtime.AppRuntimeObservation{
		Complete: true, Fresh: true, Found: true, ObservedAt: now, ClusterID: "cluster-a",
		NamespacePresent: &yes, ServicePresent: &yes, EndpointPresent: &yes, EndpointReady: &yes, ImagePresent: &yes,
		PhysicalReplicas: &one, PhysicalDesiredReplicas: &one,
	}
	ready.ManagedApp.Metadata.Generation = 2
	ready.ManagedApp.Status.ObservedGeneration = 2
	ready.ManagedApp.Status.Phase = runtime.ManagedAppPhaseReady
	ready.ManagedApp.Status.ReadyReplicas = one
	notFound := ready
	notFound.Found = false
	notReady := ready
	no := false
	notReady.EndpointReady = &no
	timeout := runtime.AppRuntimeObservation{ObservedAt: now, ErrorMessage: context.DeadlineExceeded.Error()}
	stale := notFound
	stale.ObservedAt = now.Add(-time.Hour)
	incomplete := ready
	incomplete.EndpointReady = nil
	for _, step := range []struct {
		name     string
		evidence runtime.AppRuntimeObservation
		phase    string
		want     consoleProjectLifecycle
	}{
		{"serving", ready, "deployed", consoleProjectLifecycle{Label: "Running", SyncMode: "idle", Tone: "positive"}},
		{"timed out", timeout, "unknown", consoleProjectLifecycle{Label: "Unknown", SyncMode: "passive", Tone: "warning"}},
		{"missing readiness evidence", incomplete, "deployed", consoleProjectLifecycle{Label: "Unknown", SyncMode: "passive", Tone: "warning"}},
		{"expired negative evidence", stale, "unavailable", consoleProjectLifecycle{Label: "Unknown", SyncMode: "passive", Tone: "warning"}},
		{"confirmed missing app", notFound, "unavailable", consoleProjectLifecycle{Label: "Unavailable", SyncMode: "passive", Tone: "warning"}},
		{"confirmed unready endpoint", notReady, "unavailable", consoleProjectLifecycle{Label: "Unavailable", SyncMode: "passive", Tone: "warning"}},
		{"recovered", ready, "deployed", consoleProjectLifecycle{Label: "Running", SyncMode: "idle", Tone: "positive"}},
	} {
		t.Run(step.name, func(t *testing.T) {
			observed := runtime.CalculateAppObservedStatus(app, step.evidence)
			testkit.Requiref(t, observed.Phase == step.phase, "fixture produced phase %q, want %q", observed.Phase, step.phase)
			app = runtime.ApplyAppObservedStatus(app, observed)
			response := buildConsoleGalleryResponseFromInputs(nil, []model.App{app}, nil)
			testkit.Requiref(t, len(response.Projects) == 1, "got %d projects, want 1", len(response.Projects))
			if got := response.Projects[0]; got.Lifecycle != step.want || got.AppCount != 1 || got.ServiceCount != 1 {
				t.Fatalf("unexpected summary: %+v; want lifecycle %+v and one service", got, step.want)
			}
		})
	}
}

func TestConsoleLifecycleDoesNotCallLegacyDeployedStateRunning(t *testing.T) {
	t.Parallel()

	app := model.App{
		Spec:   model.AppSpec{Replicas: 1},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}
	if got := consoleLifecyclePhase(app); got != "unknown" {
		t.Fatalf("legacy deployed state without observed evidence must be unknown, got %q", got)
	}
	testkit.Require(t, !hasConsoleLiveRelease(app), "legacy deployed state without observed evidence must not be a live Console release")
}

func TestConsoleHandoffWarningRequiresFreshEvidenceForTheSameOperation(t *testing.T) {
	now := time.Now().UTC()
	op := model.Operation{ID: "deploy-a", Type: model.OperationTypeDeploy, Status: model.OperationStatusRunning}
	app := model.App{ObservedStatus: &model.AppObservedStatus{
		Fresh: true, ObservedAt: now, Phase: "failed",
		VerifiedHandoffDestinationReleaseID: "release-b", VerifiedHandoffDestinationOperationID: op.ID,
	}}
	testkit.Require(t, consoleHandoffDestinationVerified(app, &op), "fresh destination confirmation for the active deploy was ignored")
	if got := buildConsoleProjectLifecycle([]string{consoleHandoffPendingPhase}, 1, 1, false, true, true); got.Label != "Handoff pending" || got.Tone != "warning" {
		t.Fatal(got)
	}
	if got := buildConsoleProjectLifecycle([]string{consoleHandoffPendingPhase, "failed"}, 2, 2, false, true, true); got.Label != "Error" {
		t.Fatal("unrelated service error was hidden", got)
	}
	op.ID = "another-deploy"
	testkit.Require(t, !consoleHandoffDestinationVerified(app, &op), "observed proof was transferred to another deploy")
	op.ID = "deploy-a"
	app.ObservedStatus.ObservedAt = now.Add(-time.Hour)
	testkit.Require(t, !consoleHandoffDestinationVerified(app, &op), "expired proof turned failure into progress")
}

func TestBuildConsoleProjectLifecycleObservationPrecedence(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		statuses []string
		label    string
	}{
		{[]string{"deployed", "unknown"}, "Unknown"},
		{[]string{"unknown", "unavailable"}, "Unavailable"},
		{[]string{"unknown", "deploying"}, "Deploying"},
		{[]string{"unknown", "failed"}, "Error"},
		{[]string{"unknown", consoleHandoffPendingPhase}, "Unknown"},
		{[]string{"unknown", "unavailable", consoleHandoffPendingPhase}, "Unavailable"},
	} {
		if got := buildConsoleProjectLifecycle(tc.statuses, 2, len(tc.statuses), false, false, false); got.Label != tc.label {
			t.Errorf("statuses %v: got %q, want %q", tc.statuses, got.Label, tc.label)
		}
	}
}

func TestBuildConsoleProjectLifecycleUsesUpdatingForMixedLiveAndPending(t *testing.T) {
	t.Parallel()

	lifecycle := buildConsoleProjectLifecycle(
		[]string{"importing", "building"},
		1,
		2,
		true,
		true,
		true,
	)

	testkit.Requiref(t, lifecycle.Label == "Updating", "expected mixed live/pending lifecycle to be Updating, got %q", lifecycle.Label)
	testkit.Require(t, lifecycle.Live, "expected updating lifecycle to stay live")
	testkit.Requiref(t, lifecycle.SyncMode == "active", "expected active sync mode, got %q", lifecycle.SyncMode)
	testkit.Requiref(t, lifecycle.Tone == "info", "expected info tone, got %q", lifecycle.Tone)
}

func TestBuildConsoleProjectLifecycleKeepsBuildingForPendingOnly(t *testing.T) {
	t.Parallel()

	lifecycle := buildConsoleProjectLifecycle(
		[]string{"building"},
		1,
		1,
		true,
		false,
		true,
	)

	testkit.Requiref(t, lifecycle.Label == "Building", "expected pending-only lifecycle to stay Building, got %q", lifecycle.Label)
}

func TestReadConsoleActiveReleaseOperationIgnoresPendingDeployForFailedApp(t *testing.T) {
	t.Parallel()

	operation := &model.Operation{
		ID:     "op_demo",
		Type:   model.OperationTypeDeploy,
		Status: model.OperationStatusRunning,
	}
	app := model.App{
		Status: model.AppStatus{
			Phase: "failed",
		},
	}

	if got := readConsoleActiveReleaseOperation(operation, app); got != nil {
		t.Fatalf("expected failed app to ignore active deploy operation, got %+v", got)
	}
}

func TestScopeConsoleActiveOperationsKeepsTenantOwnedOperations(t *testing.T) {
	t.Parallel()

	principal := model.Principal{
		TenantID: "tenant_a",
		Scopes:   map[string]struct{}{},
	}
	operations := []model.Operation{
		{ID: "op_owned", TenantID: "tenant_a", AppID: "app_a"},
		{ID: "op_other", TenantID: "tenant_b", AppID: "app_b"},
	}

	filtered := scopeConsoleActiveOperations(principal, operations)
	testkit.Requiref(t, len(filtered) == 1, "expected 1 tenant-scoped operation, got %d", len(filtered))
	if filtered[0].ID != "op_owned" {
		t.Fatalf("expected owned operation to remain, got %q", filtered[0].ID)
	}
}

func TestScopeConsoleActiveOperationsKeepsPlatformAdminView(t *testing.T) {
	t.Parallel()

	principal := model.Principal{
		TenantID: "tenant_a",
		Scopes: map[string]struct{}{
			"platform.admin": {},
		},
	}
	operations := []model.Operation{
		{ID: "op_owned", TenantID: "tenant_a", AppID: "app_a"},
		{ID: "op_other", TenantID: "tenant_b", AppID: "app_b"},
	}

	filtered := scopeConsoleActiveOperations(principal, operations)
	testkit.Requiref(t, len(filtered) == 2, "expected platform admin to keep all active operations, got %d", len(filtered))
}

func TestConsoleGallerySkipsLiveStatusOverlayByDefault(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Console Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})
	if _, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: tenantSharedRuntimeID,
	}); err != nil {
		t.Fatalf("create app: %v", err)
	}

	managedStatusCalls := 0

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newManagedAppStatusClient = func() (*managedAppStatusClient, error) {
		managedStatusCalls++
		return nil, errors.New("unexpected managed status lookup")
	}

	recorder := performJSONRequest(
		t,
		server,
		http.MethodGet,
		"/v1/console/gallery",
		apiKey,
		nil,
	)
	mustStatus(t, recorder, http.StatusOK)

	testkit.Requiref(t, managedStatusCalls == 0, "expected console gallery to skip live status overlay by default, got %d calls", managedStatusCalls)
}

func TestConsoleGallerySkipsResourceOverlayByDefault(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Console Cache Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	_, apiKey := mustCreateAPIKey(t, s, tenant.ID, "viewer", []string{"project.write"})
	if _, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: tenantSharedRuntimeID,
	}); err != nil {
		t.Fatalf("create app: %v", err)
	}

	clusterInventoryCalls := 0

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.newClusterNodeClient = func() (*clusterNodeClient, error) {
		clusterInventoryCalls++
		return nil, errors.New("unexpected cluster inventory lookup")
	}

	first := performJSONRequest(
		t,
		server,
		http.MethodGet,
		"/v1/console/gallery",
		apiKey,
		nil,
	)
	mustStatus(t, first, http.StatusOK)

	second := performJSONRequest(
		t,
		server,
		http.MethodGet,
		"/v1/console/gallery",
		apiKey,
		nil,
	)
	mustStatus(t, second, http.StatusOK)

	testkit.Requiref(t, clusterInventoryCalls == 0, "expected console gallery summary to skip resource overlay by default, got %d lookups", clusterInventoryCalls)
}

func TestConsoleProjectsSnapshotReturnsCompleteProjectCardData(t *testing.T) {
	t.Parallel()
	_, server, key, app := setupSearchTestServer(t)

	recorder := performJSONRequest(
		t,
		server,
		http.MethodGet,
		"/v1/console/projects/snapshot",
		key,
		nil,
	)
	mustStatus(t, recorder, http.StatusOK)

	var response consoleProjectsSnapshotResponse
	mustDecodeJSON(t, recorder, &response)
	testkit.Requiref(t, !(len(response.Projects) != 1 || response.Projects[0].ID != app.ProjectID), "snapshot did not return the visible project: %+v", response.Projects)
	testkit.Require(t, response.ImageUsage.Projects != nil, "snapshot omitted the complete image usage collection")
	testkit.Require(t, response.ImageUsage.MeasurementStatus != "", "snapshot omitted image measurement status")
}

func TestConsoleGalleryHashIgnoresInactiveDatabaseSwitchoverOperations(t *testing.T) {
	t.Parallel()

	s := newStoreTestDatabase(t, "")

	tenant := mustCreateTenant(t, s, "Console Hash Tenant")
	project := mustCreateProject(t, s, tenant.ID, "demo", "")
	appRuntime, _, err := s.CreateRuntime(tenant.ID, "app-runtime", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	databaseSource, _, err := s.CreateRuntime(tenant.ID, "db-source", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	databaseTarget, _, err := s.CreateRuntime(tenant.ID, "db-target", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := s.CreateApp(tenant.ID, project.ID, "demo", "", model.AppSpec{
		Image:     "ghcr.io/example/demo:latest",
		Ports:     []int{8080},
		Replicas:  1,
		RuntimeID: appRuntime.ID,
		Postgres: &model.AppPostgresSpec{
			Database:  "demo",
			RuntimeID: databaseSource.ID,
		},
	})
	mustNoErr(t, err)
	deploySpec := app.Spec
	deployOp, err := s.CreateOperation(model.Operation{
		TenantID:    tenant.ID,
		Type:        model.OperationTypeDeploy,
		AppID:       app.ID,
		DesiredSpec: &deploySpec,
	})
	mustNoErr(t, err)
	if _, err := s.CompleteManagedOperation(deployOp.ID, "/tmp/demo.yaml", "deployed"); err != nil {
		t.Fatalf("complete deploy operation: %v", err)
	}

	server := NewServer(s, auth.New(s, ""), nil, ServerConfig{})
	server.consoleGalleryCache = newExpiringResponseCache[consoleGalleryResponse](0)
	principal := model.Principal{TenantID: tenant.ID}

	initialHash, err := server.buildConsoleGalleryHash(context.Background(), principal, false)
	mustNoErr(t, err)

	op, err := s.CreateOperation(model.Operation{
		TenantID:        tenant.ID,
		Type:            model.OperationTypeDatabaseSwitchover,
		AppID:           app.ID,
		TargetRuntimeID: databaseTarget.ID,
	})
	mustNoErr(t, err)
	if _, err := s.FailOperation(op.ID, "database switchover unavailable"); err != nil {
		t.Fatalf("fail database switchover operation: %v", err)
	}

	nextHash, err := server.buildConsoleGalleryHash(context.Background(), principal, false)
	mustNoErr(t, err)

	testkit.Requiref(t, initialHash == nextHash, "expected hash to ignore inactive database switchover operations, got %q then %q", initialHash, nextHash)
}
