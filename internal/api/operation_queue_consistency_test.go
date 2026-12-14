package api

import (
	"fugue/internal/operationqueue/queuetest"
	"net/http"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/operationqueue"
	"fugue/internal/testkit"
)

func TestOperationDiagnosisMatchesWorkerForInteractiveAndBackgroundRequests(t *testing.T) {
	t.Parallel()
	db, server, key, target := setupSearchTestServer(t)
	cases := []struct {
		name, kind, actor, requester string
		worker                       operationqueue.Lane
		id                           string
	}{
		{name: "user-build", kind: model.OperationTypeImport, actor: model.ActorTypeAPIKey, requester: "user", worker: operationqueue.ForegroundImport},
		{name: "background-build", kind: model.OperationTypeImport, actor: model.ActorTypeSystem, requester: model.OperationRequestedByGitHubSyncController, worker: operationqueue.GitHubSyncImport},
		{name: "background-activation", kind: model.OperationTypeDeploy, actor: model.ActorTypeSystem, requester: model.OperationRequestedByGitHubSyncController, worker: operationqueue.GitHubSyncActivate},
		{name: "user-activation", kind: model.OperationTypeDeploy, actor: model.ActorTypeAPIKey, requester: "user", worker: operationqueue.ForegroundActivate},
	}
	for i, tc := range cases {
		app := testkit.Must(db.CreateApp(target.TenantID, target.ProjectID, tc.name, "", model.AppSpec{Image: "test.invalid/service", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}))(t)
		op := model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: tc.kind, RequestedByType: tc.actor, RequestedByID: tc.requester, DesiredSpec: &app.Spec}
		if tc.kind == model.OperationTypeImport {
			op.DesiredSource = &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: app.Spec.Image}
		}
		cases[i].id = testkit.Must(db.CreateOperation(op))(t).ID
	}
	var q operationqueue.Queue
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			lane := readControllerLane(t, server, key, tc.id)
			if lane.Lane != tc.worker.String() || lane.QueuePosition != 1 || len(lane.Active) != 0 {
				t.Fatalf("pending operation %s should be first in %s, got %+v", tc.id, tc.worker, lane)
			}
			claimed, found, err := q.Claim(db.OperationQueue(), tc.worker, nil, nil)
			mustNoErr(t, err)
			if !found || claimed.ID != tc.id {
				t.Fatalf("%s claimed %q, diagnosis predicted %q", tc.worker, claimed.ID, tc.id)
			}
			running := readControllerLane(t, server, key, tc.id)
			if len(running.Active) != 1 || running.Active[0].OperationID != claimed.ID {
				t.Fatalf("%s occupants after claim = %+v", tc.worker, running.Active)
			}
		})
	}
}

func readControllerLane(t *testing.T, server *Server, key, id string) *model.OperationControllerLane {
	t.Helper()
	res := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+id+"/diagnosis", key, nil, http.StatusOK)
	var body struct {
		Diagnosis model.OperationDiagnosis `json:"diagnosis"`
	}
	mustDecodeJSON(t, res, &body)
	if body.Diagnosis.ControllerLane == nil {
		t.Fatalf("missing lane for %s in category %s", id, body.Diagnosis.Category)
	}
	return body.Diagnosis.ControllerLane
}

func TestOperationDiagnosisAndClaimIsolateSystemRestore(t *testing.T) {
	t.Parallel()
	db, server, key, target := setupSearchTestServer(t)
	app := testkit.Must(db.CreateApp(target.TenantID, target.ProjectID, "peer", "", model.AppSpec{
		Image: "test.invalid/peer", Replicas: 1, RuntimeID: "runtime_managed_shared",
		Resources: &model.ResourceSpec{CPUMilliCores: 100, MemoryMebibytes: 128, MemoryLimitMebibytes: 256},
	}))(t)
	now := time.Now().UTC()
	mustNoErr(t, db.SyncManagedAppObservedStatus(app.ID, "ready", 1, "serving", &now, &now, nil))
	app = testkit.Must(db.GetApp(app.ID))(t)
	spec := app.Spec
	spec.Resources = model.CloneResourceSpec(spec.Resources)
	spec.Resources.CPUMilliCores = 75
	resize := testkit.Must(db.CreateAppRequestResizeOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeAppCPUResize, DesiredSpec: &spec}, app.Spec))(t)
	resize, claimed, err := queuetest.Start(db.OperationQueue(), resize)
	mustNoErr(t, err)
	if !claimed {
		t.Fatal("initial resize was not claimed")
	}
	_, err = db.CompleteManagedOperationGuarded(resize, &app, "", "verified", nil, nil, nil)
	mustNoErr(t, err)
	app = testkit.Must(db.GetApp(app.ID))(t)
	restore := testkit.Must(db.CreateAppRequestResizeOperation(model.Operation{
		TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeAppCPUResize,
		RequestedByType: model.ActorTypeSystem, RequestedByID: "app-cpu-resize-reconcile", DesiredSpec: &app.Spec,
	}, app.Spec))(t)
	var q operationqueue.Queue
	restoring, found, err := q.Claim(db.OperationQueue(), operationqueue.CPURequestRestore, nil, nil)
	mustNoErr(t, err)
	if !found || restoring.ID != restore.ID {
		t.Fatalf("restore worker claimed %q, want %q", restoring.ID, restore.ID)
	}
	deploy := testkit.Must(db.CreateOperation(model.Operation{TenantID: target.TenantID, AppID: target.ID, Type: model.OperationTypeDeploy, DesiredSpec: &target.Spec}))(t)
	foreground := readControllerLane(t, server, key, deploy.ID)
	background := readControllerLane(t, server, key, restore.ID)
	deployed, found, err := q.Claim(db.OperationQueue(), operationqueue.ForegroundActivate, nil, nil)
	mustNoErr(t, err)
	if !found || deployed.ID != deploy.ID {
		t.Fatalf("foreground worker claimed %q, want %q", deployed.ID, deploy.ID)
	}
	if foreground.Lane != "foreground-activate" || len(foreground.Active) != 0 || foreground.QueuePosition != 1 {
		t.Errorf("foreground deploy was claimable but diagnosis said %+v", foreground)
	}
	if background.Lane != "cpu-request-restore" || len(background.Active) != 1 || background.Active[0].OperationID != restore.ID {
		t.Errorf("restore worker diagnosis = %+v", background)
	}
}

func TestLaneDiagnosisDoesNotExposeAnotherProjectInSameTenant(t *testing.T) {
	t.Parallel()
	db, server, key, visible := setupSearchTestServer(t)
	otherProject := mustCreateProject(t, db, visible.TenantID, "other-project", "")
	other := testkit.Must(db.CreateApp(visible.TenantID, otherProject.ID, "other-service", "", model.AppSpec{Image: "test.invalid/other", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}))(t)
	create := func(app model.App) model.Operation {
		t.Helper()
		return testkit.Must(db.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec}))(t)
	}
	otherOp := create(other)
	_, claimed, err := queuetest.Start(db.OperationQueue(), otherOp)
	mustNoErr(t, err)
	if !claimed {
		t.Fatal("other project's worker should be active")
	}
	op := create(visible)
	tenantLane := readControllerLane(t, server, key, op.ID)
	if len(tenantLane.Active) != 1 || tenantLane.Active[0].OperationID != otherOp.ID {
		t.Fatalf("tenant view did not see the active worker: %+v", tenantLane.Active)
	}
	principal := model.Principal{TenantID: visible.TenantID, ProjectID: visible.ProjectID, ActorType: model.ActorTypeWorkload, AppID: visible.ID}
	// A newly admitted operation can retain sub-microsecond precision that
	// PostgreSQL does not store. Simulate it even on microsecond-only clocks.
	op.UpdatedAt = op.UpdatedAt.Truncate(time.Microsecond).Add(987 * time.Nanosecond)
	diagnosis := testkit.Must(server.diagnoseOperation(t.Context(), principal, op))(t)
	if lane := diagnosis.ControllerLane; lane == nil || len(lane.Active) != 0 || lane.QueuePosition != 1 {
		t.Fatalf("expected only this project’s ready deploy in position one, got %q and %+v", diagnosis.QueueDecision, lane)
	}
	op.UpdatedAt = op.UpdatedAt.Add(time.Microsecond)
	stale := testkit.Must(server.diagnoseOperation(t.Context(), principal, op))(t)
	if stale.QueueDecision != "unknown" || stale.ControllerLane == nil || stale.ControllerLane.QueuePosition != 0 {
		t.Fatalf("a different persisted version must not get a ready position: %+v", stale)
	}
}

func TestReadyPositionSkipsBlockedDependencyConsumer(t *testing.T) {
	t.Parallel()
	db, server, key, app := setupSearchTestServer(t)
	create := func(name string, dependencies ...string) model.Operation {
		t.Helper()
		spec := model.AppSpec{Image: "test.invalid/service", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}
		source := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: spec.Image, ComposeService: name, ComposeDependsOn: dependencies}
		target := testkit.Must(db.CreateImportedAppWithoutRoute(app.TenantID, app.ProjectID, name, "", spec, source))(t)
		return testkit.Must(db.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: target.ID, Type: model.OperationTypeDeploy, DesiredSpec: &spec, DesiredSource: &source}))(t)
	}
	consumer := create("consumer", "provider")
	provider := create("provider")
	blocked := readControllerLane(t, server, key, consumer.ID)
	if blocked.QueuePosition != 0 || blocked.EstimatedSecondsRemaining != nil {
		t.Fatalf("blocked operation has a rank or ETA: %+v", blocked)
	}
	if lane := readControllerLane(t, server, key, provider.ID); lane.QueuePosition != 1 {
		t.Fatalf("provider must be first, got %+v", lane)
	}
	op, ok, err := queuetest.Claim(db.OperationQueue(), operationqueue.ForegroundActivate)
	if err != nil || !ok || op.ID != provider.ID {
		t.Fatalf("worker disagrees with diagnosis: %q %t %v", op.ID, ok, err)
	}
}
