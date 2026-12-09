package viewmodel

import (
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestViewModelsNormalStateAndFieldMapping(t *testing.T) {
	t.Parallel()

	created := time.Date(2026, 6, 13, 1, 0, 0, 0, time.UTC)
	replicas := 2
	app := model.App{
		ID:        "app_123",
		TenantID:  "tenant_123",
		ProjectID: "project_123",
		Name:      "web",
		Route: &model.AppRoute{
			Hostname:    "web",
			PathPrefix:  "/",
			BaseDomain:  "example.com",
			PublicURL:   "https://web.example.com",
			ServicePort: 8080,
		},
		Spec: model.AppSpec{RuntimeID: "runtime_a", Replicas: replicas},
		Status: model.AppStatus{
			Phase:            "ready",
			CurrentRuntimeID: "runtime_a",
			CurrentReplicas:  2,
			LastOperationID:  "op_deploy",
		},
	}
	readyEvidence := 2
	presentEvidence := true
	app.ObservedStatus = &model.AppObservedStatus{
		Phase:                "deployed",
		DesiredReplicas:      replicas,
		ReadyReplicas:        &readyEvidence,
		RuntimeObjectPresent: &presentEvidence,
		NamespacePresent:     &presentEvidence,
		ServicePresent:       &presentEvidence,
		EndpointPresent:      &presentEvidence,
		EndpointReady:        &presentEvidence,
		PhysicalReplicas:     &readyEvidence,
		ImagePresent:         &presentEvidence,
		Fresh:                true,
		ObservedAt:           time.Now().UTC(),
		ClusterID:            "cluster-123",
		Generation:           3,
		ObservedGeneration:   3,
		EvidenceSource:       "kubernetes_api",
		Reason:               "managed_app_ready",
	}
	operations := []model.Operation{
		{ID: "op_import", AppID: app.ID, Type: "import", Status: "completed", CreatedAt: created, UpdatedAt: created},
		{ID: "op_deploy", AppID: app.ID, Type: "deploy", Status: "running", CreatedAt: created.Add(time.Minute), UpdatedAt: created.Add(time.Minute)},
	}
	service := model.BackingService{
		ID:         "svc_123",
		ProjectID:  "project_123",
		OwnerAppID: app.ID,
		Name:       "web-db",
		Type:       "postgres",
		Status:     "ready",
		Spec:       model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{RuntimeID: "runtime_a"}},
	}

	route := NewRoutePathFromApp(app)
	testkit.Requiref(t, !(route.State.Kind != StateReady || route.PublicURL != "https://web.example.com" || route.Tone != TonePositive), "unexpected route view %+v", route)

	timeline := NewOperationTimeline(operations)
	testkit.Requiref(t, !(timeline.State.Kind != StateReady || timeline.ActiveCount != 1 || timeline.LatestID != "op_deploy" || len(timeline.Steps) != 2), "unexpected timeline %+v", timeline)
	testkit.Requiref(t, !(timeline.Steps[0].ID != "op_import" || timeline.Steps[1].ID != "op_deploy" || !timeline.Steps[1].Active), "unexpected timeline steps %+v", timeline.Steps)

	health := NewAppHealth(app, operations)
	testkit.Requiref(t, !(health.State.Kind != StateReady || health.Name != "web" || health.Phase != "deployed" || health.Tone != TonePositive || health.Operations.ActiveCount != 1), "unexpected app health %+v", health)

	project := model.Project{ID: "project_123", TenantID: "tenant_123", Name: "production", Description: "prod"}
	workbench := NewProjectWorkbench(project, []model.App{app}, []model.BackingService{service}, operations)
	testkit.Requiref(t, !(workbench.State.Kind != StateReady || workbench.AppCount != 1 || workbench.ServiceCount != 1 || workbench.OperationCount != 2), "unexpected project workbench %+v", workbench)

	runtime := NewRuntimeCapacity(model.Runtime{ID: "runtime_a", Name: "runtime-a", Type: "external", Status: "active", ClusterNodeName: "node-a"})
	testkit.Requiref(t, !(runtime.State.Kind != StateReady || runtime.Tone != TonePositive || runtime.ClusterNodeName != "node-a"), "unexpected runtime capacity %+v", runtime)

	diagnosis := NewOperationDiagnosisEvidence(model.OperationDiagnosis{Category: "deploy-runtime-failed", Summary: "deploy failed", Hint: "inspect logs", Evidence: []string{"pod failed"}})
	testkit.Requiref(t, !(diagnosis.State.Kind != StateReady || diagnosis.Tone != ToneDanger || diagnosis.Category != "deploy-runtime-failed" || len(diagnosis.Evidence) != 1), "unexpected diagnosis evidence %+v", diagnosis)

	action := NewActionPlan("restart", "web", "project production", "POST /v1/apps/app_123/restart", "restart", false)
	testkit.Requiref(t, !(action.State.Kind != StateReady || action.Action != "restart" || action.Target != "web" || action.APICall == ""), "unexpected action plan %+v", action)
}

func TestAppHealthGreenRequiresCompleteFreshRuntimeEvidence(t *testing.T) {
	t.Parallel()

	ready := 1
	present := true
	app := model.App{
		ID:     "app_green_guard",
		Name:   "green-guard",
		Spec:   model.AppSpec{Image: "nginx:1.27", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
		ObservedStatus: &model.AppObservedStatus{
			Phase:                "deployed",
			DesiredReplicas:      1,
			ReadyReplicas:        &ready,
			RuntimeObjectPresent: &present,
			NamespacePresent:     &present,
			ServicePresent:       &present,
			EndpointPresent:      &present,
			EndpointReady:        &present,
			PhysicalReplicas:     &ready,
			ImagePresent:         &present,
			Fresh:                true,
			ObservedAt:           time.Now().UTC(),
			ClusterID:            "cluster-uid",
			Generation:           3,
			ObservedGeneration:   3,
			EvidenceSource:       "kubernetes_api",
			Reason:               "managed_app_ready",
		},
	}
	if health := NewAppHealth(app, nil); health.Tone != TonePositive {
		t.Fatalf("complete fresh evidence should be green, got %+v", health)
	}

	missing := false
	app.ObservedStatus.EndpointPresent = &missing
	if health := NewAppHealth(app, nil); health.Tone == TonePositive {
		t.Fatalf("missing endpoint must not be green, got %+v", health)
	}
	app.ObservedStatus.EndpointPresent = &present
	app.ObservedStatus.Fresh = false
	if health := NewAppHealth(app, nil); health.Tone == TonePositive {
		t.Fatalf("stale evidence must not be green, got %+v", health)
	}
	app.ObservedStatus.Fresh = true
	app.ObservedStatus.DesiredReplicas = 0
	if health := NewAppHealth(app, nil); health.Tone == TonePositive {
		t.Fatalf("desired replica contract mismatch must not be green, got %+v", health)
	}
}

func TestStoredDeployedWithoutObservationIsNotGreen(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:     "app_no_observation",
		Name:   "no-observation",
		Route:  &model.AppRoute{Hostname: "demo.example.com", PublicURL: "https://demo.example.com"},
		Spec:   model.AppSpec{Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID},
		Status: model.AppStatus{Phase: "deployed", CurrentReplicas: 1},
	}
	health := NewAppHealth(app, nil)
	testkit.Requiref(t, !(health.Tone == TonePositive || health.Route.Tone == TonePositive), "stored deployed state without runtime evidence must not be green: %+v", health)
}

func TestViewModelsEmptyErrorAndPermissionStates(t *testing.T) {
	t.Parallel()

	err := errors.New("api unavailable")
	cases := []struct {
		name       string
		empty      State
		errorState State
		permission State
	}{
		{name: "app health", empty: EmptyAppHealth("no app").State, errorState: ErrorAppHealth(err).State, permission: PermissionAppHealth("forbidden").State},
		{name: "project workbench", empty: EmptyProjectWorkbench("no project").State, errorState: ErrorProjectWorkbench(err).State, permission: PermissionProjectWorkbench("forbidden").State},
		{name: "route path", empty: EmptyRoutePath("no route").State, errorState: ErrorRoutePath(err).State, permission: PermissionRoutePath("forbidden").State},
		{name: "operation timeline", empty: EmptyOperationTimeline("no ops").State, errorState: ErrorOperationTimeline(err).State, permission: PermissionOperationTimeline("forbidden").State},
		{name: "runtime capacity", empty: EmptyRuntimeCapacity("no runtime").State, errorState: ErrorRuntimeCapacity(err).State, permission: PermissionRuntimeCapacity("forbidden").State},
		{name: "diagnosis evidence", empty: EmptyDiagnosisEvidence("no diagnosis").State, errorState: ErrorDiagnosisEvidence(err).State, permission: PermissionDiagnosisEvidence("forbidden").State},
		{name: "action plan", empty: EmptyActionPlan("no action").State, errorState: ErrorActionPlan(err).State, permission: PermissionActionPlan("forbidden").State},
	}
	for _, tc := range cases {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testkit.Requiref(t, !(tc.empty.Kind != StateEmpty || tc.empty.Message == ""), "expected empty state with message, got %+v", tc.empty)
			testkit.Requiref(t, !(tc.errorState.Kind != StateError || tc.errorState.Message != "api unavailable"), "expected error state, got %+v", tc.errorState)
			testkit.Requiref(t, !(tc.permission.Kind != StatePermission || tc.permission.Message != "forbidden"), "expected permission state, got %+v", tc.permission)
		})
	}
}

func TestNewOperationTimelineEmpty(t *testing.T) {
	t.Parallel()

	timeline := NewOperationTimeline(nil)
	testkit.Requiref(t, !(timeline.State.Kind != StateEmpty || len(timeline.Steps) != 0 || timeline.ActiveCount != 0), "unexpected empty timeline %+v", timeline)
}

func TestPermissionErrorClassification(t *testing.T) {
	t.Parallel()

	testkit.Require(t, IsPermissionError(PermissionDeniedError("workspace")), "expected wrapped permission error to classify")
	testkit.Require(t, IsPermissionError(errors.New("request failed: 403 forbidden")), "expected forbidden text to classify")
	testkit.Require(t, !IsPermissionError(errors.New("network unavailable")), "did not expect generic error to classify as permission")
}
