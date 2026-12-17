package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func recoveryFixture(t *testing.T) (*Service, model.App, model.Operation) {
	t.Helper()
	state := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, state, "Recovery Tenant")
	project := mustCreateProject(t, state, tenant.ID, "recovery", "")
	app, err := state.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "service", "", model.AppSpec{Image: "registry.example/service:old", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID, Ports: []int{8080}}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/service:old"})
	mustNoErr(t, err)
	desired := app.Spec
	desired.Image = "registry.example/service:next"
	source := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: desired.Image}
	op, err := state.CreateOperation(model.Operation{TenantID: tenant.ID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &desired, DesiredSource: &source, DesiredOriginSource: &source, RequestedByID: model.OperationRequestedByGitHubSyncController})
	mustNoErr(t, err)
	op, ok, err := queuetest.Start(state.OperationQueue(), op)
	testkit.Require(t, !(err != nil || !ok), err)
	app = testkit.Must(state.GetApp(app.ID))(t)
	svc := &Service{Store: state, Config: config.ControllerConfig{KubectlApply: true}, Logger: log.New(io.Discard, "", 0)}
	return svc, app, op
}
func TestRecoverReadyDeployWithoutWorkloadWritesOrReplay(t *testing.T) {
	for _, scenario := range []string{"ready", "wrong-image", "unready", "changed-spec", "live-worker", "changed-object"} {
		t.Run(scenario, func(t *testing.T) {
			s, app, op := recoveryFixture(t)
			expected := app
			expected.Spec = *op.DesiredSpec
			model.SetAppSourceState(&expected, op.DesiredOriginSource, op.DesiredSource)
			expected.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, app, expected)
			expected = s.Renderer.PrepareApp(expected)
			scheduling := testkit.Must(s.managedSchedulingConstraints(expected.Spec.RuntimeID))(t)
			managed := testkit.Must(runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(expected, scheduling)))(t)
			managed.Metadata.UID = "original-object"
			managed.Metadata.Generation = 1
			managed.Status.Phase = runtime.ManagedAppPhaseError
			managed.Status.Message = "prior control store outage"
			deployment, found := s.expectedManagedAppDeployment(expected, scheduling)
			testkit.Require(t, found, "missing deployment")
			deployment.Metadata.Generation = 1
			deployment.Status.ObservedGeneration = 1
			deployment.Status.Replicas = 1
			deployment.Status.UpdatedReplicas = 1
			deployment.Status.ReadyReplicas = 1
			deployment.Status.AvailableReplicas = 1
			switch scenario {
			case "wrong-image":
				deployment.Spec.Template.Spec.Containers[0].Image = "registry.example/service:other"
			case "unready":
				deployment.Status.ReadyReplicas = 0
			case "changed-spec":
				managed.Spec.AppSpec.Replicas = 2
			case "live-worker":
				testkit.Require(t, s.operationQueue.ReserveAttempt(op), "unable to register live worker")
				t.Cleanup(func() { s.operationQueue.FinishAttempt(op) })
			}
			pod := readyTemplatePod("ready", deployment, kubeResourceRequirements{})
			reads, managedReads := 0, 0
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" {
					t.Errorf("recovery mutated runtime: %s %s", r.Method, r.URL.Path)
					http.Error(w, "read only", 405)
					return
				}
				reads++
				w.Header().Set("Content-Type", "application/json")
				namespace := runtime.NamespaceForTenant(app.TenantID)
				switch r.URL.Path {
				case managedAppAPIPath(namespace, runtime.ManagedAppResourceName(app)):
					managedReads++
					snapshot := managed
					if scenario == "changed-object" && managedReads >= 3 {
						snapshot.Metadata.UID = "replacement-object"
					}
					json.NewEncoder(w).Encode(snapshot)
				case deploymentAPIPath(namespace, runtime.RuntimeAppResourceName(app)):
					json.NewEncoder(w).Encode(deployment)
				case "/api/v1/pods", "/api/v1/namespaces/" + namespace + "/pods":
					json.NewEncoder(w).Encode(map[string]any{"items": []kubePod{pod}})
				default:
					t.Errorf("unexpected GET %s", r.URL.Path)
					http.NotFound(w, r)
				}
			}))
			defer server.Close()
			s.newKubeClient = func(namespace string) (*kubeClient, error) {
				return &kubeClient{client: server.Client(), baseURL: server.URL, namespace: namespace}, nil
			}
			testkit.NoErr(t, s.recoverManagedAttempts(context.Background()))
			current := testkit.Must(s.Store.GetOperation(op.ID))(t)
			actual := testkit.Must(s.Store.GetApp(app.ID))(t)
			if scenario == "ready" {
				testkit.Requiref(t, !(current.Status != model.OperationStatusCompleted || actual.Spec.Image != expected.Spec.Image || model.AppOriginSource(actual).ImageRef != expected.Spec.Image), "not recovered: status=%s image=%s", current.Status, actual.Spec.Image)
				testkit.Require(t, actual.Spec.Env["FUGUE_APP_ID"] == "", "runtime-only injected env persisted as configuration")
				testkit.NoErr(t, s.recoverManagedAttempts(context.Background()))
			} else if current.Status != model.OperationStatusRunning || actual.Spec.Image != app.Spec.Image {
				t.Fatalf("unproven recovery accepted: %s %s", current.Status, actual.Spec.Image)
			}
			testkit.Require(t, !(scenario == "live-worker" && reads != 0), "active worker also reconciled", reads)
		})
	}
}

func TestManagedAttemptOutcomes(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name, kind string
		err        error
		want       operationexecution.Recovery
	}{
		{"known complete", model.OperationTypeDatabaseResize, nil, operationexecution.Complete},
		{"confirmed rejection", model.OperationTypeDatabaseResize, errors.New("rejected"), operationexecution.Fail},
		{"same wording without typed evidence", model.OperationTypeDatabaseResize, errors.New(errManagedPostgresResizeUnsettled.Error()), operationexecution.Fail},
		{"new typed settlement", model.OperationTypeDatabaseResize, operationexecution.ErrUnsettled, operationexecution.Observe},
		{"lost unmount reply", model.OperationTypeAppStorageUnmount, errStorageUnmountUnsettled, operationexecution.Observe},
		{"lost image reply", model.OperationTypeDatabaseResize, errPostgresImageMigrationUnsettled, operationexecution.Observe},
		{"lost resize response", model.OperationTypeDatabaseResize, errManagedPostgresResizeUnsettled, operationexecution.Observe},
		{"timed out after intent", model.OperationTypeAppStorageUnmount, context.DeadlineExceeded, operationexecution.Observe},
		{"unreadable application", model.OperationTypeDatabaseSourceRetire, errOperationObservationUnavailable, operationexecution.Observe},
		{"ownership lost", model.OperationTypeDeploy, errOperationNoLongerActive, operationexecution.Blocked},
		{"interrupted resize", model.OperationTypeAppCPUResize, context.Canceled, operationexecution.Resume},
		{"interrupted import", model.OperationTypeImport, context.Canceled, operationexecution.Requeue},
		{"unclassified mutation", "new-operation", context.Canceled, operationexecution.Blocked},
	} {
		t.Run(tc.name, func(t *testing.T) {
			op := model.Operation{ID: "operation", Type: tc.kind, AppID: "app", TenantID: "tenant", Status: model.OperationStatusRunning, ExecutionMode: model.ExecutionModeManaged, StartedAt: &now}
			if got := managedAttemptOutcome(op, tc.err); got != tc.want {
				t.Fatalf("decision = %s, expected %s", got, tc.want)
			}
		})
	}
}
