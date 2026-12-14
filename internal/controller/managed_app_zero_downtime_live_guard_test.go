package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	jsonpatch "gopkg.in/evanphx/json-patch.v4"
)

func TestManagedAppLiveGuardAllowsInitialDeploymentOnlyWhenDeploymentIsAbsent(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	client := managedAppLiveGuardClient(t, managed, kubeDeployment{}, false, false, nil)
	prepared := testkit.Must((&Service{Renderer: runtime.Renderer{}}).prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, prepared.ID == app.ID, "unexpected prepared app: %+v", prepared)
	managed.Status.CurrentReleaseReadyAt = "2026-07-28T00:00:00Z"
	testkit.ErrContains(t, testkit.Err((&Service{Renderer: runtime.Renderer{}}).prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, runtime.SchedulingConstraints{})), "live deployment is missing", "historical serving evidence must make a missing deployment fail closed")
}

func TestManagedAppLiveGuardAllowsReadyStrategyOnlyUpgradeFromRecreate(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected rendered deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	live.Spec.Strategy.Type = "Recreate"
	live.Spec.Strategy.RollingUpdate.MaxUnavailable = nil
	live.Spec.Strategy.RollingUpdate.MaxSurge = nil
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	deployment := svc.zeroDowntimeManagedAppDeployment(prepared, runtime.SchedulingConstraints{})
	testkit.Requiref(t, zeroDowntimeDeploymentStrategyIsSafe(deployment), "expected safe RollingUpdate after preparation: %#v", deployment)
}

func TestManagedAppLiveGuardMatchesServiceRequirementForStrategyRepair(t *testing.T) {
	for _, test := range []struct {
		name          string
		ports         []int
		ssh           *model.AppSSHSpec
		unready       bool
		readyEndpoint bool
		removePorts   bool
		wantError     string
	}{
		{name: "ready worker without a Service"},
		{name: "worker still needs a ready deployment", unready: true, wantError: "live deployment is not fully ready"},
		{name: "unexpected live endpoint cannot be removed", readyEndpoint: true, wantError: "would remove a live cluster service"},
		{name: "SSH must not mask application port removal", ports: []int{8080}, ssh: &model.AppSSHSpec{Enabled: true, TargetPort: 2222}, removePorts: true, readyEndpoint: true, wantError: "would remove a live cluster service"},
		{name: "HTTP service without a ready endpoint", ports: []int{8080}, wantError: "live service has no ready endpoint"},
		{name: "SSH only service with a ready endpoint", ssh: &model.AppSSHSpec{Enabled: true, TargetPort: 2222}, readyEndpoint: true},
		{name: "SSH only service without a ready endpoint", ssh: &model.AppSSHSpec{Enabled: true, TargetPort: 2222}, wantError: "live service has no ready endpoint"},
	} {
		t.Run(test.name, func(t *testing.T) {
			app := managedAppLiveGuardTestApp(nil)
			app.Spec.Ports = test.ports
			app.Spec.SSH = test.ssh
			scheduling := runtime.SchedulingConstraints{}
			managed := managedAppLiveGuardObject(t, app, scheduling)
			managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
			svc := &Service{Renderer: runtime.Renderer{}}
			live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), scheduling)
			testkit.Require(t, found, "expected rendered deployment")
			managedAppLiveGuardMarkReady(&live, 1)
			if test.unready {
				live.Status.AvailableReplicas = 0
			}
			live.Spec.Strategy.Type = "Recreate"
			live.Spec.Strategy.RollingUpdate.MaxUnavailable = nil
			live.Spec.Strategy.RollingUpdate.MaxSurge = nil
			if test.removePorts {
				app.Spec.Ports = nil
			}
			writes := 0
			client := managedAppLiveGuardClient(t, managed, live, true, test.readyEndpoint, &writes)
			prepared, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, scheduling)
			if writes != 0 {
				t.Fatalf("preflight wrote to the cluster %d times", writes)
			}
			if test.wantError != "" {
				testkit.ErrContains(t, err, test.wantError)
				return
			}
			testkit.NoErr(t, err)
			if prepared.Spec.Replicas != app.Spec.Replicas || prepared.Spec.Image != app.Spec.Image || len(prepared.Spec.Ports) != 0 {
				t.Fatalf("strategy repair changed worker intent: %+v", prepared.Spec)
			}
		})
	}
}

func TestManagedAppLiveGuardAllowsTerminalUnavailableStatelessRecovery(t *testing.T) {
	current := managedAppLiveGuardTestApp(nil)
	desired := current
	desired.Spec.Image = "registry.example/live-guard:v2"
	managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ReadyReplicas: 0, Conditions: []runtime.ManagedAppCondition{{Type: "ZeroDowntimeBlocked", Status: "True"}}}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(current), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected rendered deployment")
	managedAppLiveGuardMarkTerminalUnavailable(&live)
	client := managedAppLiveGuardClient(t, managed, live, true, false, nil)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, prepared.Spec.Image == desired.Spec.Image, "expected repaired image %q, got %q", desired.Spec.Image, prepared.Spec.Image)
	testkit.Requiref(t, prepared.Spec.RolloutIntent == model.AppRolloutIntentOnlineImageUpdate, "expected a validated image rollout, got intent %q", prepared.Spec.RolloutIntent)
}

func TestManagedAppLiveGuardRecoversCrashLoopAfterSuccessfulRelease(t *testing.T) {
	for _, tc := range []struct {
		name                      string
		endpoint, readyPod, stale bool
		wantError                 bool
	}{{name: "crash loop"}, {name: "serving endpoint", endpoint: true, wantError: true}, {name: "ready replica", readyPod: true, wantError: true}, {name: "unobserved generation", stale: true, wantError: true}} {
		t.Run(tc.name, func(t *testing.T) {
			current := managedAppLiveGuardTestApp(nil)
			desired := current
			desired.Spec.Image = "registry.example/live-guard:v2"
			managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
			svc := &Service{Renderer: runtime.Renderer{}}
			live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(current), runtime.SchedulingConstraints{})
			testkit.Require(t, found, "missing deployment")
			managedAppLiveGuardMarkTerminalUnavailable(&live)
			live.Status.Conditions = []runtime.ManagedAppCondition{{Type: "Progressing", Status: "True", Reason: "NewReplicaSetAvailable"}, {Type: "Available", Status: "False", Reason: "MinimumReplicasUnavailable"}}
			if tc.readyPod {
				live.Status.ReadyReplicas = 1
			}
			if tc.stale {
				live.Metadata.Generation++
			}
			var pod kubePod
			pod.Metadata.Name = "live-guard-crashing"
			pod.Status.ContainerStatuses = []kubeContainerStatus{{Name: "app", State: kubeRuntimeState{Waiting: &kubeStateDetail{Reason: "CrashLoopBackOff"}}}}
			client := managedAppLiveGuardClientWithPods(t, managed, live, true, tc.endpoint, []kubePod{pod}, nil)
			prepared, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{})
			testkit.Requiref(t, (err != nil) == tc.wantError, "prepared=%+v error=%v wantError=%t", prepared, err, tc.wantError)
		})
	}
}

func TestManagedAppLiveGuardAllowsTerminalUnavailableAuxiliaryTemplateRecoveryWithoutOnlineIntent(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ReadyReplicas: 0, Conditions: []runtime.ManagedAppCondition{{Type: "ZeroDowntimeBlocked", Status: "True"}}}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected rendered deployment")
	managedAppLiveGuardMarkTerminalUnavailable(&live)
	for index := range live.Spec.Template.Spec.InitContainers {
		if live.Spec.Template.Spec.InitContainers[index].Name == "fugue-drain-agent" {
			live.Spec.Template.Spec.InitContainers[index].Image = "ghcr.io/acme/fugue-drain-agent:previous"
		}
	}
	client := managedAppLiveGuardClient(t, managed, live, true, false, nil)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, prepared.Spec.RolloutIntent == "", "unavailable recovery must not invent an online rollout intent, got %q", prepared.Spec.RolloutIntent)
}

func TestManagedAppLiveGuardUnavailableRecoveryRemainsFailClosedWithoutProof(t *testing.T) {
	localStorage := &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLocalRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}
	tests := []struct {
		name          string
		storage       *model.AppPersistentStorageSpec
		readyEndpoint bool
		mutate        func(*kubeDeployment)
	}{
		{
			name:   "rollout has not reached a terminal failure",
			mutate: func(deployment *kubeDeployment) { deployment.Status.Conditions = nil },
		},
		{
			name:   "deployment generation has not been observed",
			mutate: func(deployment *kubeDeployment) { deployment.Metadata.Generation++ },
		},
		{
			name:   "deployment still has a ready replica",
			mutate: func(deployment *kubeDeployment) { deployment.Status.ReadyReplicas = 1 },
		},
		{name: "service still has a ready endpoint", readyEndpoint: true},
		{name: "workload has local single-writer storage", storage: localStorage},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			current := managedAppLiveGuardTestApp(tt.storage)
			desired := current
			desired.Spec.Image = "registry.example/live-guard:v2"
			managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
			managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError}
			svc := &Service{Renderer: runtime.Renderer{}}
			live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(current), runtime.SchedulingConstraints{})
			testkit.Require(t, found, "expected rendered deployment")
			managedAppLiveGuardMarkTerminalUnavailable(&live)
			if tt.mutate != nil {
				tt.mutate(&live)
			}
			client := managedAppLiveGuardClient(t, managed, live, true, tt.readyEndpoint, nil)
			_, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{})
			testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "live deployment is not fully ready")), "unproven or unsafe unavailable replacement must fail closed, got %v", err)
		})
	}
}

func TestManagedAppLiveGuardRestoresProvenReadyPreviousCohort(t *testing.T) {
	t.Parallel()
	previous := managedAppLiveGuardTestApp(nil)
	previous.Spec.RuntimeID = "runtime-source"
	sourceScheduling := runtime.SchedulingConstraints{NodeSelector: map[string]string{runtime.RuntimeIDLabelKey: "runtime-source"}}
	targetScheduling := runtime.SchedulingConstraints{NodeSelector: map[string]string{runtime.RuntimeIDLabelKey: "runtime-target"}}
	attempted := previous
	attempted.Spec.RuntimeID = "runtime-target"
	managed := managedAppLiveGuardObject(t, attempted, targetScheduling)
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(attempted), targetScheduling)
	testkit.Require(t, found, "expected attempted deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	live.Status.Replicas = 2
	live.Status.UpdatedReplicas = 1
	live.Status.UnavailableReplicas = 1
	previousDeployment, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(previous), sourceScheduling)
	testkit.Require(t, found, "expected previous deployment")
	previousPod := readyTemplatePod("previous-ready", previousDeployment, kubeResourceRequirements{})
	client := managedAppLiveGuardClientWithPods(t, managed, live, true, true, []kubePod{previousPod}, nil)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, previous, model.OperationTypeMigrate, sourceScheduling))(t)
	testkit.Requiref(t, prepared.Spec.RuntimeID == previous.Spec.RuntimeID, "expected previous runtime %q, got %q", previous.Spec.RuntimeID, prepared.Spec.RuntimeID)
}

func TestManagedAppLiveGuardRefusesUnknownReleaseIdentity(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Metadata.Generation = 2
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1, ObservedGeneration: 2, PendingReleaseKey: "unknown-live-release", PendingReleaseStartedAt: time.Now().UTC().Format(time.RFC3339Nano)}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, _ := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	managedAppLiveGuardMarkReady(&live, 1)
	live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = "unknown-live-release"
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	_, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, runtime.SchedulingConstraints{})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "matches neither current snapshot")), "a pending identity without operation-history proof must fail closed, got %v", err)
	// The same unproven identity must remain fail-closed when an older status
	// writer promoted it to CurrentReleaseKey and cleared the pending fields.
	managed.Status.PendingReleaseKey = ""
	managed.Status.PendingReleaseStartedAt = ""
	managed.Status.CurrentReleaseKey = "unknown-live-release"
	managed.Status.CurrentReleaseStartedAt = time.Now().UTC().Add(-time.Minute).Format(time.RFC3339Nano)
	managed.Status.CurrentReleaseReadyAt = time.Now().UTC().Format(time.RFC3339Nano)
	_, err = svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, runtime.SchedulingConstraints{})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "matches neither current snapshot")), "a current identity without operation-history proof must fail closed, got %v", err)
}

func TestManagedAppLiveGuardRecoversControllerAuthoredPendingDeploySnapshot(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "Pending release recovery")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	source := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:latest", ResolvedImageRef: "registry.example/live-guard:v1"}
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "live-guard", "", model.AppSpec{Image: "registry.example/live-guard:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"MODE": "old"}}, source)
	mustNoErr(t, err)
	failedSpec := *cloneControllerAppSpec(&app.Spec)
	failedSpec.Image = "registry.example/live-guard:v2"
	failedSpec.RestartToken = "restart_failed_attempt"
	failedSource := source
	failedSource.ResolvedImageRef = "registry.example/live-guard:v2"
	failedDeploy, err := stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &failedSpec, DesiredSource: &failedSource, DesiredOriginSource: &failedSource})
	mustNoErr(t, err)
	failedDeploy, claimed, err := queuetest.Start(stateStore.OperationQueue(), failedDeploy)
	testkit.Requiref(t, !(err != nil || !claimed), "claim failed deploy: claimed=%v err=%v", claimed, err)
	testkit.NoErr(t, testkit.Err(queuetest.FailCurrent(stateStore, failedDeploy.ID, "status publish failed after rollout became ready")), "fail prior deploy")
	failedDeploy, err = stateStore.GetOperation(failedDeploy.ID)
	testkit.Require(t, !(err != nil || failedDeploy.CompletedAt == nil), "failed deploy must have a durable completion timestamp", err)
	svc := &Service{Store: stateStore, Renderer: runtime.Renderer{}}
	pendingApp := app
	pendingApp.Spec = failedSpec
	model.SetAppSourceState(&pendingApp, &failedSource, &failedSource)
	pendingApp.Spec.RolloutIntent = rolloutIntentForManagedOperation(failedDeploy, app, pendingApp)
	pendingApp = svc.Renderer.PrepareApp(pendingApp)
	pendingKey := svc.Renderer.ManagedAppReleaseKey(pendingApp, runtime.SchedulingConstraints{})
	testkit.Require(t, strings.TrimSpace(pendingKey) != "", "expected pending release key")
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Metadata.Generation = 2
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ReadyReplicas: 1, ObservedGeneration: 2, PendingReleaseKey: pendingKey, PendingReleaseStartedAt: failedDeploy.CompletedAt.UTC().Format(time.RFC3339Nano)}
	live, found := svc.expectedManagedAppDeployment(pendingApp, runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected pending deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	nextSpec := *cloneControllerAppSpec(&failedSpec)
	nextSpec.RestartToken = "restart_next_attempt"
	activeDeploy, err := stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &nextSpec, DesiredSource: &failedSource, DesiredOriginSource: &failedSource})
	mustNoErr(t, err)
	activeDeploy, claimed, err = queuetest.Start(stateStore.OperationQueue(), activeDeploy)
	testkit.Requiref(t, !(err != nil || !claimed), "claim active deploy: claimed=%v err=%v", claimed, err)
	desired := app
	desired.Spec = nextSpec
	model.SetAppSourceState(&desired, &failedSource, &failedSource)
	ctx := withManagedAppApplySource(context.Background(), managedAppApplySourceOperation, activeDeploy.ID)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(ctx, client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, !(prepared.Spec.Image != nextSpec.Image || prepared.Spec.RestartToken != nextSpec.RestartToken), "unexpected prepared desired spec: %+v", prepared.Spec)
	testkit.Requiref(t, prepared.Spec.RolloutIntent == model.AppRolloutIntentOnlineRestart, "expected pending image to become the current baseline for a restart-only retry, got %q", prepared.Spec.RolloutIntent)
	// Older failed status publication could promote the serving key directly to
	// CurrentReleaseKey and clear PendingReleaseKey. The exact failed operation
	// proof must make that representation recoverable as well.
	releaseStartedAt := failedDeploy.CreatedAt
	if failedDeploy.StartedAt != nil {
		releaseStartedAt = *failedDeploy.StartedAt
	}
	managed.Status.PendingReleaseKey = ""
	managed.Status.PendingReleaseStartedAt = ""
	managed.Status.CurrentReleaseKey = pendingKey
	managed.Status.CurrentReleaseStartedAt = releaseStartedAt.UTC().Format(time.RFC3339Nano)
	managed.Status.CurrentReleaseReadyAt = failedDeploy.CompletedAt.UTC().Format(time.RFC3339Nano)
	prepared = testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(ctx, client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, prepared.Spec.RolloutIntent == model.AppRolloutIntentOnlineRestart, "expected current release fallback to preserve restart intent, got %q", prepared.Spec.RolloutIntent)
}

func TestManagedAppLiveGuardRecoversPromotedServingSnapshotDuringBackgroundReconcile(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "background release recovery")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "live-guard", "", model.AppSpec{Image: "registry.example/live-guard:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:v1", ResolvedImageRef: "registry.example/live-guard:v1"})
	mustNoErr(t, err)
	servingSpec := *cloneControllerAppSpec(&app.Spec)
	servingSpec.Image = "registry.example/live-guard:v2"
	servingSource := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:v2", ResolvedImageRef: "registry.example/live-guard:v2"}
	failed, err := stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDeploy, AppID: app.ID, DesiredSpec: &servingSpec, DesiredSource: &servingSource, DesiredOriginSource: &servingSource})
	mustNoErr(t, err)
	failed, claimed, err := queuetest.Start(stateStore.OperationQueue(), failed)
	testkit.Requiref(t, !(err != nil || !claimed), "claim deploy: claimed=%v err=%v", claimed, err)
	failed, err = queuetest.FailCurrent(stateStore, failed.ID, "status commit interrupted after workload became ready")
	testkit.Requiref(t, !(err != nil || failed.CompletedAt == nil), "fail deploy: %+v err=%v", failed, err)
	svc := &Service{Store: stateStore, Renderer: runtime.Renderer{}}
	serving := app
	serving.Spec = servingSpec
	model.SetAppSourceState(&serving, &servingSource, &servingSource)
	serving.Spec.RolloutIntent = rolloutIntentForManagedOperation(failed, app, serving)
	serving = svc.Renderer.PrepareApp(serving)
	servingKey := svc.Renderer.ManagedAppReleaseKey(serving, runtime.SchedulingConstraints{})
	desired := app
	desired.Spec.Image = "registry.example/live-guard:v3"
	desiredSource := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:v3", ResolvedImageRef: "registry.example/live-guard:v3"}
	model.SetAppSourceState(&desired, &desiredSource, &desiredSource)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Metadata.Generation = 2
	servingStartedAt := failed.CreatedAt
	if failed.StartedAt != nil {
		servingStartedAt = *failed.StartedAt
	}
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1, ObservedGeneration: 2, CurrentReleaseKey: servingKey, CurrentReleaseStartedAt: servingStartedAt.UTC().Format(time.RFC3339Nano), CurrentReleaseReadyAt: failed.CompletedAt.UTC().Format(time.RFC3339Nano)}
	live, found := svc.expectedManagedAppDeployment(serving, runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected serving deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	currentSnapshot := runtime.AppFromManagedApp(managed)
	backfillManagedAppSource(&currentSnapshot, desired)
	recovered, ok, recoverErr := svc.recoverManagedAppPendingDeploySnapshot(context.Background(), managed, currentSnapshot, servingKey)
	if recoverErr != nil || !ok {
		t.Fatalf("expected promoted serving snapshot recovery before reconcile: ok=%v err=%v key=%s current=%s", ok, recoverErr, servingKey, svc.Renderer.ManagedAppReleaseKey(recovered.App, runtime.SchedulingConstraints{}))
	}
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, "", runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, !(prepared.Spec.Image != desired.Spec.Image || prepared.Spec.RolloutIntent != model.AppRolloutIntentOnlineImageUpdate), "expected recovered serving baseline to prepare desired image rollout, got image=%q intent=%q", prepared.Spec.Image, prepared.Spec.RolloutIntent)
	// A rollout may be marked failed while its unschedulable candidate remains
	// pending, then become Ready after capacity changes. The status still carries
	// the failed attempt in PendingReleaseKey and Phase=Error. The exact failed
	// operation proof must make that late-serving snapshot recoverable so the
	// durable desired release can replace it without downtime.
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ObservedGeneration: 2, PendingReleaseKey: servingKey, PendingReleaseStartedAt: servingStartedAt.UTC().Format(time.RFC3339Nano)}
	recovered, ok, recoverErr = svc.recoverManagedAppPendingDeploySnapshot(context.Background(), managed, currentSnapshot, servingKey)
	testkit.Requiref(t, !(recoverErr != nil || !ok), "expected failed pending serving snapshot recovery: ok=%v err=%v", ok, recoverErr)
	prepared = testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, "", runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, !(prepared.Spec.Image != desired.Spec.Image || prepared.Spec.RolloutIntent != model.AppRolloutIntentOnlineImageUpdate), "expected failed pending baseline to prepare desired image rollout, got image=%q intent=%q", prepared.Spec.Image, prepared.Spec.RolloutIntent)
	// A blocked status may retain the serving release without a pending key.
	// Preserve that proven serving baseline after a controller restart too.
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ReadyReplicas: 1, ObservedGeneration: 2, CurrentReleaseKey: servingKey, CurrentReleaseStartedAt: servingStartedAt.UTC().Format(time.RFC3339Nano), CurrentReleaseReadyAt: failed.CompletedAt.UTC().Format(time.RFC3339Nano)}
	recovered, ok, recoverErr = svc.recoverManagedAppPendingDeploySnapshot(context.Background(), managed, currentSnapshot, servingKey)
	testkit.Requiref(t, !(recoverErr != nil || !ok), "expected serving Error status without pending key to recover: ok=%v err=%v", ok, recoverErr)
}

func TestManagedAppLiveGuardReplacesFailedCandidateWhileExactLKGServes(t *testing.T) {
	for _, managedSpecIsCandidate := range []bool{false, true} {
		t.Run(fmt.Sprintf("managed-spec-is-candidate=%t", managedSpecIsCandidate), func(t *testing.T) { testManagedAppFailedCandidateRecovery(t, managedSpecIsCandidate) })
	}
}

func testManagedAppFailedCandidateRecovery(t *testing.T, managedSpecIsCandidate bool) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "failed candidate recovery")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	oldSource := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/candidate:v1", ResolvedImageRef: "registry.example/candidate:v1"}
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "candidate", "", model.AppSpec{Image: "registry.example/candidate:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID}, oldSource)
	mustNoErr(t, err)
	failedSpec := *cloneControllerAppSpec(&app.Spec)
	failedSpec.Image = "registry.example/candidate:v2-broken"
	failedSource := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: failedSpec.Image, ResolvedImageRef: failedSpec.Image}
	failed, err := stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDeploy, AppID: app.ID, RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByImageRebuild, DesiredSpec: &failedSpec, DesiredSource: &failedSource, DesiredOriginSource: &failedSource})
	mustNoErr(t, err)
	failed, claimed, err := queuetest.Start(stateStore.OperationQueue(), failed)
	testkit.Requiref(t, !(err != nil || !claimed), "claim failed deploy: claimed=%v err=%v", claimed, err)
	failed, err = queuetest.FailCurrent(stateStore, failed.ID, "candidate runtime dependency was unavailable")
	testkit.Requiref(t, !(err != nil || failed.CompletedAt == nil), "fail deploy: %+v err=%v", failed, err)
	svc := &Service{Store: stateStore, Renderer: runtime.Renderer{}}
	attempted := app
	attempted.Spec = failedSpec
	model.SetAppSourceState(&attempted, &failedSource, &failedSource)
	attempted.Spec.RolloutIntent = rolloutIntentForManagedOperation(failed, app, attempted)
	attempted = svc.Renderer.PrepareApp(attempted)
	attemptedKey := svc.Renderer.ManagedAppReleaseKey(attempted, runtime.SchedulingConstraints{})
	servingKey := svc.Renderer.ManagedAppReleaseKey(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	desired := app
	desired.Spec.Image = "registry.example/candidate:v3-fixed"
	fixedSource := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: desired.Spec.Image, ResolvedImageRef: desired.Spec.Image}
	model.SetAppSourceState(&desired, &fixedSource, &fixedSource)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	if managedSpecIsCandidate {
		managed = managedAppLiveGuardObject(t, attempted, runtime.SchedulingConstraints{})
	}
	managed.Metadata.Generation = 2
	attemptStartedAt := failed.CreatedAt
	if failed.StartedAt != nil {
		attemptStartedAt = *failed.StartedAt
	}
	managed.Status = runtime.ManagedAppStatus{
		Phase: runtime.ManagedAppPhaseError, ReadyReplicas: 0, ObservedGeneration: 2,
		PendingReleaseKey: attemptedKey, PendingReleaseStartedAt: attemptStartedAt.UTC().Format(time.RFC3339Nano),
		CurrentReleaseKey: servingKey, CurrentReleaseStartedAt: attemptStartedAt.Add(-time.Minute).UTC().Format(time.RFC3339Nano),
		CurrentReleaseReadyAt: attemptStartedAt.Add(-30 * time.Second).UTC().Format(time.RFC3339Nano),
	}
	live, found := svc.expectedManagedAppDeployment(attempted, runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected failed candidate deployment")
	live.Metadata.Generation = 2
	live.Status.ObservedGeneration = 2
	live.Status.Replicas = 2
	live.Status.UpdatedReplicas = 1
	live.Status.ReadyReplicas = 1
	live.Status.AvailableReplicas = 1
	live.Status.UnavailableReplicas = 1
	live.Status.Conditions = []runtime.ManagedAppCondition{{Type: "Progressing", Status: "False", Reason: "ProgressDeadlineExceeded", Message: "candidate failed to become ready"}}
	servingDeployment, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected serving LKG deployment")
	servingPod := readyTemplatePod("serving-lkg", servingDeployment, kubeResourceRequirements{})
	client := managedAppLiveGuardClientWithPods(t, managed, live, true, true, []kubePod{servingPod}, nil)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, "", runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, !(prepared.Spec.Image != desired.Spec.Image || prepared.Spec.RolloutIntent != model.AppRolloutIntentOnlineImageUpdate), "unexpected failed candidate recovery: image=%q intent=%q", prepared.Spec.Image, prepared.Spec.RolloutIntent)
}

func TestManagedAppFailedCandidateReplacementRemainsFailClosed(t *testing.T) {
	base := kubeDeployment{}
	base.Metadata.Generation = 2
	base.Status.ObservedGeneration = 2
	base.Status.Replicas = 2
	base.Status.UpdatedReplicas = 1
	base.Status.ReadyReplicas = 1
	base.Status.AvailableReplicas = 1
	base.Status.UnavailableReplicas = 1
	base.Status.Conditions = []runtime.ManagedAppCondition{{Type: "Progressing", Status: "False", Reason: "ProgressDeadlineExceeded"}}
	stateless := model.AppSpec{}
	tests := []struct {
		name          string
		readyEndpoint bool
		readyLKG      bool
		mutate        func(*kubeDeployment, *model.AppSpec)
	}{
		{name: "no ready endpoint", readyLKG: true},
		{name: "no exact LKG cohort", readyEndpoint: true},
		{name: "failure is not terminal", readyEndpoint: true, readyLKG: true, mutate: func(value *kubeDeployment, _ *model.AppSpec) { value.Status.Conditions = nil }},
		{name: "generation is unobserved", readyEndpoint: true, readyLKG: true, mutate: func(value *kubeDeployment, _ *model.AppSpec) { value.Metadata.Generation++ }},
		{name: "no failed surge candidate", readyEndpoint: true, readyLKG: true, mutate: func(value *kubeDeployment, _ *model.AppSpec) {
			value.Status.Replicas = 1
			value.Status.UnavailableReplicas = 0
		}},
		{name: "single writer storage", readyEndpoint: true, readyLKG: true, mutate: func(_ *kubeDeployment, spec *model.AppSpec) {
			spec.PersistentStorage = &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLocalRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			deployment := base
			current := stateless
			if test.mutate != nil {
				test.mutate(&deployment, &current)
			}
			testkit.Require(t, !managedAppAllowsFailedCandidateReplacement(deployment, current, stateless, test.readyEndpoint, test.readyLKG, 1), "unsafe failed candidate replacement was allowed")
		})
	}
}

func TestManagedAppLiveGuardRecoversFailedRuntimeMoveUsingTargetScheduling(t *testing.T) {
	stateStore := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, stateStore, "runtime move release recovery")
	project := mustCreateProject(t, stateStore, tenant.ID, "apps", "")
	sourceRuntime, _, err := stateStore.CreateRuntime(tenant.ID, "source", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	targetRuntime, _, err := stateStore.CreateRuntime(tenant.ID, "target", model.RuntimeTypeManagedOwned, "", nil)
	mustNoErr(t, err)
	app, err := stateStore.CreateImportedAppWithoutRoute(tenant.ID, project.ID, "runtime-move", "", model.AppSpec{Image: "registry.example/runtime-move:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: sourceRuntime.ID}, model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/runtime-move:v1", ResolvedImageRef: "registry.example/runtime-move:v1"})
	mustNoErr(t, err)
	failedSpec := *cloneControllerAppSpec(&app.Spec)
	failedSpec.Image = "registry.example/runtime-move:v2"
	failedSpec.RuntimeID = targetRuntime.ID
	failedSource := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: failedSpec.Image, ResolvedImageRef: failedSpec.Image}
	failed, err := stateStore.CreateOperation(model.Operation{TenantID: app.TenantID, Type: model.OperationTypeDeploy, AppID: app.ID, RequestedByType: model.ActorTypeSystem, RequestedByID: model.OperationRequestedByImageRebuild, DesiredSpec: &failedSpec, DesiredSource: &failedSource, DesiredOriginSource: &failedSource})
	mustNoErr(t, err)
	failed, claimed, err := queuetest.Start(stateStore.OperationQueue(), failed)
	testkit.Requiref(t, !(err != nil || !claimed), "claim failed deploy: claimed=%v err=%v", claimed, err)
	failed, err = queuetest.FailCurrent(stateStore, failed.ID, "status publish interrupted after runtime move became ready")
	testkit.Requiref(t, !(err != nil || failed.CompletedAt == nil), "fail deploy: %+v err=%v", failed, err)
	svc := &Service{Store: stateStore, Renderer: runtime.Renderer{}}
	serving := app
	serving.Spec = failedSpec
	model.SetAppSourceState(&serving, &failedSource, &failedSource)
	serving.Spec.RolloutIntent = rolloutIntentForManagedOperation(failed, app, serving)
	serving = svc.Renderer.PrepareApp(serving)
	targetScheduling := runtime.SchedulingForRuntime(targetRuntime)
	servingKey := svc.Renderer.ManagedAppReleaseKey(serving, targetScheduling)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingForRuntime(sourceRuntime))
	managed.Metadata.Generation = 2
	startedAt := failed.CreatedAt
	if failed.StartedAt != nil {
		startedAt = *failed.StartedAt
	}
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, ObservedGeneration: 2, PendingReleaseKey: servingKey, PendingReleaseStartedAt: startedAt.UTC().Format(time.RFC3339Nano)}
	recovered, ok, recoverErr := svc.recoverManagedAppPendingDeploySnapshot(context.Background(), managed, app, servingKey)
	testkit.Requiref(t, !(recoverErr != nil || !ok), "failed runtime-move release must recover with target scheduling: ok=%v err=%v", ok, recoverErr)
	testkit.Requiref(t, !(recovered.App.Spec.RuntimeID != targetRuntime.ID || recovered.App.Spec.Image != failedSpec.Image), "unexpected recovered target snapshot: runtime=%q image=%q", recovered.App.Spec.RuntimeID, recovered.App.Spec.Image)
	live, found := svc.expectedManagedAppDeployment(serving, targetScheduling)
	testkit.Require(t, found, "expected failed runtime-move deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, "", runtime.SchedulingForRuntime(sourceRuntime)))(t)
	testkit.Requiref(t, !(prepared.Spec.RuntimeID != sourceRuntime.ID || prepared.Spec.Image != app.Spec.Image), "unexpected durable desired snapshot: runtime=%q image=%q", prepared.Spec.RuntimeID, prepared.Spec.Image)
}

func TestManagedAppLiveGuardRefusesLocalRWOReplacementWithoutExactNodeProof(t *testing.T) {
	storage := &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLocalRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}
	current := managedAppLiveGuardTestApp(storage)
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}
	managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, _ := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(current), runtime.SchedulingConstraints{})
	managedAppLiveGuardMarkReady(&live, 1)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	_, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "no validated current-node placement")), "local RWO replacement without an exact live-node pin must fail closed, got %v", err)
}

func TestManagedAppLiveGuardPreservesIntentAndRefusesIgnoredDrainTemplateDriftWithoutNodeProof(t *testing.T) {
	storage := &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLocalRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}
	app := managedAppLiveGuardTestApp(storage)
	app.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected rendered deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	for _, key := range []string{"fugue.io/drain-mode", "fugue.io/drain-timeout-seconds", "fugue.io/drain-quiet-period-seconds", "fugue.io/drain-agent-port", "fugue.io/termination-grace-min-seconds"} {
		delete(live.Spec.Template.Metadata.Annotations, key)
	}
	initContainers := make([]kubeContainerSpec, 0, len(live.Spec.Template.Spec.InitContainers))
	for _, container := range live.Spec.Template.Spec.InitContainers {
		if container.Name != "fugue-drain-agent" {
			initContainers = append(initContainers, container)
		}
	}
	live.Spec.Template.Spec.InitContainers = initContainers
	for index := range live.Spec.Template.Spec.Containers {
		live.Spec.Template.Spec.Containers[index].Lifecycle = nil
	}
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	_, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, app, model.OperationTypeDeploy, runtime.SchedulingConstraints{})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "no validated current-node placement")), "release-key-ignored drain drift must be treated as a pod-template change, got %v", err)
}

func TestManagedRolloutIntentPreservationRequiresUnchangedDesiredStateAndScheduling(t *testing.T) {
	current := managedAppLiveGuardTestApp(nil)
	current.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart
	desired := current
	desired.Spec.RolloutIntent = ""
	testkit.Equal(t, managedRolloutIntentForDesiredState(current, desired, runtime.SchedulingConstraints{}, runtime.SchedulingConstraints{}), current.Spec.RolloutIntent)
	changedSpec := desired
	changedSpec.Spec.Ports = []int{9090}
	testkit.Equal(t, managedRolloutIntentForDesiredState(current, changedSpec, runtime.SchedulingConstraints{}, runtime.SchedulingConstraints{}), "", "an unclassified desired-state change must not reuse stale rollout intent, got")
	changedScheduling := runtime.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: "node-b"}}
	testkit.Equal(t, managedRolloutIntentForDesiredState(current, desired, runtime.SchedulingConstraints{}, changedScheduling), "", "a scheduling change must not reuse stale rollout intent, got")
}

func TestManagedRolloutIntentAllowsCanonicalPostgresServiceNameRepair(t *testing.T) {
	current, desired := managedPostgresCanonicalizationRolloutApps()
	svc := &Service{Renderer: runtime.Renderer{}}
	intent := svc.managedRolloutIntentForDesiredState(current, desired, runtime.SchedulingConstraints{}, runtime.SchedulingConstraints{})
	testkit.Requiref(t, intent == model.AppRolloutIntentOnlineEnvironmentUpdate, "expected MecGod -> mecgod to use an online environment rollout, got %q", intent)
	desired.Spec.RolloutIntent = intent
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	decision := svc.zeroDowntimeRolloutGuardDecision(op, current, desired, runtime.SchedulingConstraints{})
	testkit.Requiref(t, !decision.Refused, "canonical managed postgres hostname repair must pass the zero-downtime guard: %+v", decision)
}

func TestManagedAppLiveGuardAllowsDatabaseLocalizeToRepairCanonicalPostgresName(t *testing.T) {
	current, desired := managedPostgresCanonicalizationRolloutApps()
	managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(current), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected a live deployment fixture")
	managedAppLiveGuardMarkReady(&live, 1)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDatabaseLocalize, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, prepared.Spec.RolloutIntent == model.AppRolloutIntentOnlineEnvironmentUpdate, "expected online environment rollout intent, got %q", prepared.Spec.RolloutIntent)
}

func TestManagedRolloutIntentPreservesValidatedIntentAcrossPostgresPlacementOnlyState(t *testing.T) {
	_, current := managedPostgresCanonicalizationRolloutApps()
	current.Spec.RolloutIntent = model.AppRolloutIntentOnlineEnvironmentUpdate
	desired := current
	desired.Spec = *cloneControllerAppSpec(&current.Spec)
	desired.Spec.RolloutIntent = ""
	desired.BackingServices = cloneControllerBackingServices(current.BackingServices)
	desired.Bindings = cloneControllerServiceBindings(current.Bindings)
	desiredPostgres := desired.BackingServices[0].Spec.Postgres
	desiredPostgres.Instances = 1
	desiredPostgres.PrimaryPlacementPendingRebalance = false
	desiredPostgres.SynchronousReplicas = 0
	intent := (&Service{Renderer: runtime.Renderer{}}).managedRolloutIntentForDesiredState(current, desired, runtime.SchedulingConstraints{}, runtime.SchedulingConstraints{})
	testkit.Requiref(t, intent == current.Spec.RolloutIntent, "expected placement-only finalization to preserve %q, got %q", current.Spec.RolloutIntent, intent)
}

func TestManagedRolloutIntentDoesNotHidePostgresCredentialChangeBehindCanonicalization(t *testing.T) {
	current, desired := managedPostgresCanonicalizationRolloutApps()
	desired.BackingServices[0].Spec.Postgres.Password = "rotated-secret"
	desired.Bindings[0].Env["DB_PASSWORD"] = "rotated-secret"
	intent := (&Service{Renderer: runtime.Renderer{}}).managedRolloutIntentForDesiredState(current, desired, runtime.SchedulingConstraints{}, runtime.SchedulingConstraints{})
	testkit.Requiref(t, intent == "", "a credential change must remain fail-closed, got rollout intent %q", intent)
}

func managedPostgresCanonicalizationRolloutApps() (model.App, model.App) {
	current := managedAppLiveGuardTestApp(nil)
	current.Spec.RolloutIntent = model.AppRolloutIntentOnlineImageUpdate
	current.BackingServices = []model.BackingService{{
		ID:          "service-postgres",
		TenantID:    current.TenantID,
		ProjectID:   current.ProjectID,
		OwnerAppID:  current.ID,
		Name:        "mecgod",
		Type:        model.BackingServiceTypePostgres,
		Provisioner: model.BackingServiceProvisionerManaged,
		Status:      model.BackingServiceStatusActive,
		Spec:        model.BackingServiceSpec{Postgres: &model.AppPostgresSpec{Database: "mecgod", User: "mecgod", Password: "stable-secret", ServiceName: "MecGod", RuntimeID: "runtime_managed_shared", StorageSize: "1Gi", Instances: 1}},
	}}
	current.Bindings = []model.ServiceBinding{{ID: "binding-postgres", TenantID: current.TenantID, AppID: current.ID, ServiceID: "service-postgres", Env: map[string]string{"DB_HOST": "MecGod-rw", "DB_NAME": "mecgod", "DB_USER": "mecgod", "DB_PASSWORD": "stable-secret", "DB_PORT": "5432", "DB_TYPE": "postgres"}}}
	desired := current
	desired.Spec = *cloneControllerAppSpec(&current.Spec)
	desired.Spec.RolloutIntent = ""
	desired.BackingServices = cloneControllerBackingServices(current.BackingServices)
	desired.Bindings = cloneControllerServiceBindings(current.Bindings)
	desiredPostgres := desired.BackingServices[0].Spec.Postgres
	desiredPostgres.ServiceName = "mecgod"
	desiredPostgres.PrimaryNodeName = "v2202605354515455529"
	desiredPostgres.PrimaryPlacementPendingRebalance = true
	desiredPostgres.Instances = 2
	desired.Bindings[0].Env["DB_HOST"] = "mecgod-rw"
	return current, desired
}

func TestManagedAppLiveGuardReturnsRefinedRolloutIdentity(t *testing.T) {
	current := managedAppLiveGuardTestApp(nil)
	current.Spec.Image = "registry.example/live-guard:v2"
	current.Spec.RestartToken = "restart_previous_attempt"
	current.Spec.RolloutIntent = model.AppRolloutIntentOnlineImageUpdate
	managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(current), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected rendered deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	desired := current
	desired.Spec.RestartToken = "restart_current_attempt"
	// The operation classified this from its older durable-store baseline. The
	// live guard sees that the image is already serving and correctly refines
	// the actual transition to a restart.
	desired.Spec.RolloutIntent = model.AppRolloutIntentOnlineImageUpdate
	applied := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, applied.Spec.RolloutIntent == model.AppRolloutIntentOnlineRestart, "expected live guard rollout intent %q, got %q", model.AppRolloutIntentOnlineRestart, applied.Spec.RolloutIntent)
	staleWaiterHash := expectedManagedAppSpecHash(desired, runtime.SchedulingConstraints{})
	appliedWaiterHash := expectedManagedAppSpecHash(applied, runtime.SchedulingConstraints{})
	testkit.Requiref(t, staleWaiterHash != appliedWaiterHash, "expected live guard refinement to change rollout identity, both were %q", staleWaiterHash)
	managedApplied := testkit.Must(runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(applied, runtime.SchedulingConstraints{})))(t)
	testkit.Equal(t, runtime.ManagedAppSpecHash(managedApplied.Spec), appliedWaiterHash)
}

func TestManagedAppLiveGuardHydratesOriginSourceForResourceRestore(t *testing.T) {
	current := managedAppLiveGuardTestApp(nil)
	current.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 145, MemoryMebibytes: 512}
	current.Spec.RightSizing = &model.AppRightSizingSpec{Mode: model.AppRightSizingModeAuto, WindowHours: 168, MinSamples: 12}
	current.Spec.RolloutIntent = model.AppRolloutIntentOnlineResourceUpdate
	origin := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:origin", ResolvedImageRef: "registry.example/live-guard:v1"}
	build := model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "registry.example/live-guard:build", ResolvedImageRef: current.Spec.Image}
	model.SetAppSourceState(&current, &origin, &build)
	managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, found := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(current), runtime.SchedulingConstraints{})
	testkit.Require(t, found, "expected rendered deployment")
	managedAppLiveGuardMarkReady(&live, 1)
	client := managedAppLiveGuardClient(t, managed, live, true, true, nil)
	desired := current
	desired.Spec = *cloneControllerAppSpec(&current.Spec)
	desired.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 190, MemoryMebibytes: 512}
	desired.Spec.RightSizing = &model.AppRightSizingSpec{Mode: model.AppRightSizingModeRecommend, WindowHours: 168, MinSamples: 12}
	desired.Spec.RolloutIntent = ""
	prepared := testkit.Must(svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{}))(t)
	testkit.Requiref(t, prepared.Spec.RolloutIntent == model.AppRolloutIntentOnlineResourceUpdate, "expected online resource restore, got rollout intent %q", prepared.Spec.RolloutIntent)
}

func TestApplyManagedAppDesiredStateDoesNotWriteBeforeLiveIdentityProof(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1}
	svc := &Service{Renderer: runtime.Renderer{}}
	live, _ := svc.expectedManagedAppDeployment(svc.Renderer.PrepareApp(app), runtime.SchedulingConstraints{})
	managedAppLiveGuardMarkReady(&live, 1)
	live.Metadata.Annotations[runtime.FugueAnnotationReleaseKey] = "unproven-live-release"
	writes := 0
	client := managedAppLiveGuardClient(t, managed, live, true, true, &writes)
	svc.newKubeClient = func(string) (*kubeClient, error) { return client, nil }
	err := svc.applyManagedAppDesiredState(context.Background(), app, runtime.SchedulingConstraints{})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "matches neither current snapshot")), "expected live identity refusal, got %v", err)
	testkit.Requiref(t, writes == 0, "zero-downtime refusal must happen before every Kubernetes write, got %d writes", writes)
}

func TestManagedAppZeroDowntimeBlockedConditionIsDurableServingEvidence(t *testing.T) {
	status := runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, Conditions: []runtime.ManagedAppCondition{{Type: "ZeroDowntimeBlocked", Status: "True"}}}
	testkit.Require(t, managedAppStatusShowsServing(status), "a prior zero-downtime block must remain durable protection evidence on the next reconcile")
}

func TestPatchManagedAppZeroDowntimeBlockedStatusPreservesServingStateAndIsDetectablyCurrent(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1, CurrentReleaseKey: "release-current", CurrentReleaseStartedAt: "2026-07-28T00:00:00Z", CurrentReleaseReadyAt: "2026-07-28T00:00:05Z", BackingServices: []runtime.ManagedBackingServiceStatus{{ServiceID: "service-db", ReadyInstances: 1}}}
	cause := errors.New("zero-downtime deploy refused: unproven live identity")
	var patched runtime.ManagedAppStatus
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		testkit.Requiref(t, !(req.Method != http.MethodPatch || !strings.HasSuffix(req.URL.Path, "/status")), "unexpected request %s %s", req.Method, req.URL.Path)
		var body struct {
			Status runtime.ManagedAppStatus `json:"status"`
		}
		mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
		patched = body.Status
		return okJSONResponse(`{}`), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", namespace: managed.Metadata.Namespace}
	testkit.ErrIs(t, patchManagedAppZeroDowntimeBlockedStatus(context.Background(), client, managed.Metadata.Namespace, managed, app, cause), cause, "expected original refusal error")
	testkit.Requiref(t, !(patched.ReadyReplicas != 1 || patched.CurrentReleaseKey != managed.Status.CurrentReleaseKey || len(patched.BackingServices) != 1), "blocked status must preserve the last serving state, got %+v", patched)
	testkit.Requiref(t, managedAppZeroDowntimeBlockedStatusCurrent(patched), "the next reconcile must recognize the structured block: %+v", patched)

	patched.Message = "zero-downtime deployment refused because the live release identity is unproven"
	testkit.Requiref(t, managedAppZeroDowntimeBlockedStatusCurrent(patched), "rewriting human-readable text must preserve the structured block: %+v", patched)
	patched.Conditions[0].Reason = ""
	testkit.Require(t, !managedAppZeroDowntimeBlockedStatusCurrent(patched), "a missing machine-readable reason must not be treated as the current block")
}

func TestPatchManagedAppErrorStatusPreservesServingReplicaEvidence(t *testing.T) {
	app := managedAppLiveGuardTestApp(nil)
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseReady, ReadyReplicas: 1, CurrentReleaseKey: "release-current", CurrentReleaseReadyAt: "2026-07-28T00:00:05Z"}
	cause := errors.New("post-apply bookkeeping failed")
	var patched runtime.ManagedAppStatus
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		testkit.Requiref(t, !(req.Method != http.MethodPatch || !strings.HasSuffix(req.URL.Path, "/status")), "unexpected request %s %s", req.Method, req.URL.Path)
		var body struct {
			Status runtime.ManagedAppStatus `json:"status"`
		}
		mustNoErr(t, json.NewDecoder(req.Body).Decode(&body))
		patched = body.Status
		return okJSONResponse(`{}`), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", namespace: managed.Metadata.Namespace}
	testkit.ErrIs(t, patchManagedAppErrorStatus(context.Background(), client, managed.Metadata.Namespace, managed, app, cause), cause, "expected original error")
	testkit.Requiref(t, !(patched.Phase != runtime.ManagedAppPhaseError || patched.ReadyReplicas != 1 || patched.CurrentReleaseKey != managed.Status.CurrentReleaseKey), "error status must preserve serving evidence while exposing failure: %+v", patched)
}

func TestPreserveManagedAppServingDeploymentTemplateForSameReleaseAuxiliaryDrift(t *testing.T) {
	t.Parallel()
	storage := &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}
	app := managedAppLiveGuardTestApp(storage)
	svc := &Service{Renderer: runtime.Renderer{}}
	desiredObjects := svc.Renderer.BuildManagedAppChildObjects(app, runtime.SchedulingConstraints{}, nil)
	desired := firstManagedAppDeploymentObject(desiredObjects, runtime.RuntimeAppResourceName(app))
	testkit.Require(t, desired != nil, "expected desired deployment")
	live := cloneKubeMap(desired)
	liveSpec := nestedObjectMap(live, "spec")
	liveSpec["strategy"] = map[string]any{"type": "Recreate", "rollingUpdate": map[string]any{"maxUnavailable": 0, "maxSurge": 1}}
	liveTemplate := nestedObjectMap(live, "spec", "template")
	liveTemplateMetadata := nestedObjectMap(liveTemplate, "metadata")
	desiredAnnotations := objectStringMapValue(nestedObjectValue(desired, "metadata", "annotations"))
	liveTemplateMetadata["annotations"] = map[string]any{runtime.FugueAnnotationReleaseKey: desiredAnnotations[runtime.FugueAnnotationReleaseKey], "fugue.io/drain-mode": "connection-aware"}
	liveTemplateSpec := nestedObjectMap(liveTemplate, "spec")
	liveTemplateSpec["terminationGracePeriodSeconds"] = 120
	live["status"] = map[string]any{"replicas": 1, "updatedReplicas": 1, "readyReplicas": 1, "availableReplicas": 1, "observedGeneration": 1}
	liveMetadata := nestedObjectMap(live, "metadata")
	liveMetadata["generation"] = 1
	liveData := testkit.Must(json.Marshal(live))(t)
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		testkit.Requiref(t, !(req.Method != http.MethodGet || req.URL.Path != deploymentAPIPath(runtime.NamespaceForTenant(app.TenantID), runtime.RuntimeAppResourceName(app))), "unexpected request %s %s", req.Method, req.URL.Path)
		return okJSONResponse(string(liveData)), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", namespace: runtime.NamespaceForTenant(app.TenantID)}
	objects := svc.preserveManagedAppServingDeploymentTemplate(context.Background(), client, runtime.NamespaceForTenant(app.TenantID), app, desiredObjects)
	prepared := firstManagedAppDeploymentObject(objects, runtime.RuntimeAppResourceName(app))
	testkit.Require(t, prepared != nil, "expected prepared deployment")
	testkit.Equal(t, deploymentStrategyTypeFromObject(prepared), "RollingUpdate", "desired deployment strategy must remain authoritative, got")
	testkit.Requiref(t, normalizedKubeValueEqual(nestedObjectValue(prepared, "spec", "template"), nestedObjectValue(live, "spec", "template")), "same-release auxiliary drift must preserve the serving pod template\nprepared=%#v\nlive=%#v", nestedObjectValue(prepared, "spec", "template"), nestedObjectValue(live, "spec", "template"))
}

func managedAppLiveGuardTestApp(storage *model.AppPersistentStorageSpec) model.App {
	return model.App{ID: "app_live_guard", TenantID: "tenant_live_guard", ProjectID: "project_live_guard", Name: "live-guard", Spec: model.AppSpec{Image: "registry.example/live-guard:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_managed_shared", Env: map[string]string{"MODE": "old"}, PersistentStorage: storage}}
}

func managedAppLiveGuardObject(t *testing.T, app model.App, scheduling runtime.SchedulingConstraints) runtime.ManagedAppObject {
	t.Helper()
	managed := testkit.Must(runtime.ManagedAppObjectFromMap(runtime.BuildManagedAppObject(app, scheduling)))(t)
	return managed
}

func managedAppLiveGuardMarkReady(deployment *kubeDeployment, replicas int) {
	deployment.Metadata.Generation = 1
	deployment.Status.ObservedGeneration = 1
	deployment.Status.Replicas = replicas
	deployment.Status.UpdatedReplicas = replicas
	deployment.Status.ReadyReplicas = replicas
	deployment.Status.AvailableReplicas = replicas
}

func managedAppLiveGuardMarkTerminalUnavailable(deployment *kubeDeployment) {
	deployment.Metadata.Generation = 2
	deployment.Status.ObservedGeneration = 2
	deployment.Status.Replicas = 2
	deployment.Status.UpdatedReplicas = 1
	deployment.Status.ReadyReplicas = 0
	deployment.Status.AvailableReplicas = 0
	deployment.Status.UnavailableReplicas = 2
	deployment.Status.Conditions = []runtime.ManagedAppCondition{{Type: "Progressing", Status: "False", Reason: "ProgressDeadlineExceeded", Message: "ReplicaSet has timed out progressing"}}
}

func managedAppLiveGuardClient(
	t *testing.T,
	managed runtime.ManagedAppObject,
	deployment kubeDeployment,
	deploymentFound bool,
	readyEndpoint bool,
	writes *int,
) *kubeClient {
	return managedAppLiveGuardClientWithPods(t, managed, deployment, deploymentFound, readyEndpoint, nil, writes)
}

func managedAppLiveGuardClientWithPods(
	t *testing.T,
	managed runtime.ManagedAppObject,
	deployment kubeDeployment,
	deploymentFound bool,
	readyEndpoint bool,
	pods []kubePod,
	writes *int,
) *kubeClient {
	t.Helper()
	namespace := managed.Metadata.Namespace
	managedName := managed.Metadata.Name
	deploymentName := deployment.Metadata.Name
	if deploymentName == "" {
		deploymentName = runtime.RuntimeAppResourceName(runtime.AppFromManagedApp(managed))
	}
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != http.MethodGet {
			if writes != nil {
				*writes++
			}
			return okJSONResponse(`{}`), nil
		}
		switch {
		case req.URL.Path == managedAppAPIPath(namespace, managedName):
			data, err := json.Marshal(managed)
			mustNoErr(t, err)
			return okJSONResponse(string(data)), nil
		case req.URL.Path == deploymentAPIPath(namespace, deploymentName):
			if !deploymentFound {
				return notFoundJSONResponse(), nil
			}
			data, err := json.Marshal(deployment)
			mustNoErr(t, err)
			return okJSONResponse(string(data)), nil
		case req.URL.Path == "/api/v1/namespaces/"+namespace+"/pods":
			data, err := json.Marshal(kubePodList{Items: pods})
			mustNoErr(t, err)
			return okJSONResponse(string(data)), nil
		case strings.Contains(req.URL.Path, "/endpointslices"):
			return okJSONResponse(`{"items":[]}`), nil
		case strings.Contains(req.URL.Path, "/endpoints/"):
			if !readyEndpoint {
				return okJSONResponse(`{"subsets":[]}`), nil
			}
			return okJSONResponse(`{"subsets":[{"addresses":[{"ip":"10.0.0.1"}]}]}`), nil
		default:
			return &http.Response{StatusCode: http.StatusNotFound, Body: io.NopCloser(strings.NewReader(`{"kind":"Status","reason":"NotFound","code":404}`)), Header: make(http.Header)}, nil
		}
	})
	return &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test", bearerToken: "token", namespace: namespace}
}

func TestManagedAppLiveGuardStartRequiresLiveStoppedEvidence(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mutate    func(*kubeDeployment)
		pods      []kubePod
		endpoint  bool
		wantError bool
	}{
		{name: "observed empty deployment"},
		{name: "live replica despite stopped intent", mutate: func(d *kubeDeployment) { n := 1; d.Spec.Replicas = &n; d.Status.Replicas = 1 }, wantError: true},
		{name: "ready replica remains", mutate: func(d *kubeDeployment) { d.Status.ReadyReplicas = 1 }, wantError: true},
		{name: "unobserved stop", mutate: func(d *kubeDeployment) { d.Status.ObservedGeneration = 0 }, wantError: true},
		{name: "pod remains", pods: []kubePod{{}}, wantError: true},
		{name: "endpoint remains", endpoint: true, wantError: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := managedAppLiveGuardTestApp(&model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeDedicatedPVC, StorageClassName: "fugue-workspace-rwo", StorageSize: "1Gi", Mounts: []model.AppPersistentStorageMount{{Path: "/data"}}})
			current.Spec.Replicas = 0
			desired := current
			desired.Spec.Replicas = 1
			desired.Spec.Image = "registry.example/live-guard:v2"
			managed := managedAppLiveGuardObject(t, current, runtime.SchedulingConstraints{})
			managed.Status.CurrentReleaseReadyAt = "2026-07-28T00:00:00Z"
			svc := &Service{Renderer: runtime.Renderer{}}
			live, found := svc.expectedManagedAppDeployment(current, runtime.SchedulingConstraints{})
			testkit.Require(t, found, "expected rendered deployment")
			live.Metadata.Generation = 1
			live.Status.ObservedGeneration = 1
			if tc.mutate != nil {
				tc.mutate(&live)
			}
			client := managedAppLiveGuardClientWithPods(t, managed, live, true, tc.endpoint, tc.pods, nil)
			got, err := svc.prepareManagedAppRolloutFromLiveState(context.Background(), client, managed.Metadata.Namespace, managed, current, desired, model.OperationTypeDeploy, runtime.SchedulingConstraints{})
			testkit.Requiref(t, (err != nil) == tc.wantError, "error=%v; wantError=%v", err, tc.wantError)
			testkit.Require(t, !(err == nil && got.Spec.Image != desired.Spec.Image), "desired image was not preserved")
		})
	}
}

func TestReconcileManagedAppWorkerRepairsStrategyWithoutReplacingPods(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, db, "background tasks")
	project := mustCreateProject(t, db, tenant.ID, "jobs", "")
	app := testkit.Must(db.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{
		Image: "registry.example/worker:v1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
	}))(t)
	svc := &Service{Store: db}
	managed := managedAppLiveGuardObject(t, app, runtime.SchedulingConstraints{})
	managed.Metadata.Generation = 3
	managed.Metadata.UID = "managed-worker"
	ns := managed.Metadata.Namespace
	objects := svc.Renderer.BuildManagedAppChildObjectsWithPlacements(svc.Renderer.PrepareApp(app), managed.Spec.Scheduling, nil, runtime.ManagedAppOwnerReference(managed))
	live := firstManagedAppDeploymentObject(objects, runtime.RuntimeAppResourceName(app))
	testkit.Require(t, live != nil, "expected a Deployment for the worker")
	meta := objectMapField(live, "metadata")
	meta["uid"], meta["generation"] = "worker-deploy", 1
	key := objectStringMapValue(meta["annotations"])[runtime.FugueAnnotationReleaseKey]
	testkit.Require(t, key != "", "expected an exact worker release key")
	managed.Status = runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError, CurrentReleaseKey: key, ReadyReplicas: 1, DesiredReplicas: 1, ObservedGeneration: 3}
	objectMapField(live, "spec")["strategy"] = map[string]any{"type": "Recreate"}
	live["status"] = map[string]any{"observedGeneration": 1, "replicas": 1, "readyReplicas": 1, "availableReplicas": 1, "updatedReplicas": 1}
	deploymentPath := deploymentAPIPath(ns, runtime.RuntimeAppResourceName(app))
	var status runtime.ManagedAppStatus
	var repaired bool
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		path := req.URL.Path
		switch {
		case req.Method == http.MethodGet && path == deploymentPath:
			return okJSONResponse(string(testkit.Must(json.Marshal(live))(t))), nil
		case req.Method == http.MethodGet && path == managedAppAPIPath(ns, managed.Metadata.Name):
			return okJSONResponse(string(testkit.Must(json.Marshal(managed))(t))), nil
		case req.Method == http.MethodGet && req.URL.RawQuery != "":
			return okJSONResponse(`{"items":[]}`), nil
		case req.Method == http.MethodGet:
			return notFoundJSONResponse(), nil
		case req.Method == http.MethodPatch && path == managedAppAPIPath(ns, managed.Metadata.Name)+"/status":
			var body struct {
				Status runtime.ManagedAppStatus `json:"status"`
			}
			testkit.NoErr(t, json.NewDecoder(req.Body).Decode(&body))
			status = body.Status
		case req.Method == http.MethodPatch && path == deploymentPath:
			data := testkit.Must(io.ReadAll(req.Body))(t)
			var updated map[string]any
			// The API server owns generation, UID and status. Applying the
			// desired object changes the spec without discarding those facts.
			before := testkit.Must(json.Marshal(live))(t)
			switch req.Header.Get("Content-Type") {
			case "application/json-patch+json":
				patch := testkit.Must(jsonpatch.DecodePatch(data))(t)
				data = testkit.Must(patch.Apply(before))(t)
			case "application/apply-patch+yaml":
				data = testkit.Must(jsonpatch.MergePatch(before, data))(t)
			default:
				t.Fatalf("unexpected deployment patch format: %s", req.Header.Get("Content-Type"))
			}
			testkit.NoErr(t, json.Unmarshal(data, &updated))
			testkit.Require(t, normalizedKubeValueEqual(nestedObjectValue(live, "spec", "template"), nestedObjectValue(updated, "spec", "template")), "strategy repair must preserve the Pod template")
			testkit.Require(t, normalizedKubeValueEqual(nestedObjectValue(updated, "spec", "replicas"), 1), "strategy repair changed replica count")
			if !normalizedKubeValueEqual(live["spec"], updated["spec"]) {
				objectMapField(updated, "metadata")["generation"] = 2
			}
			live = updated
			repaired = deploymentStrategyTypeFromObject(updated) == "RollingUpdate"
			return okJSONResponse(string(testkit.Must(json.Marshal(live))(t))), nil
		default:
			t.Fatalf("unexpected Kubernetes mutation %s %s", req.Method, path)
		}
		return okJSONResponse(`{}`), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test"}
	testkit.NoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	if !repaired || status.Phase != runtime.ManagedAppPhaseProgressing {
		t.Fatalf("worker must wait for the strategy generation: repaired=%t status=%+v", repaired, status)
	}
	managed.Status = status
	objectMapField(live, "status")["observedGeneration"] = 2
	testkit.NoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	if status.Phase != runtime.ManagedAppPhaseReady || status.CurrentReleaseKey != key || status.ReadyReplicas != 1 {
		t.Fatalf("worker strategy repaired=%t status=%+v", repaired, status)
	}
	stored := testkit.Must(db.GetApp(app.ID))(t)
	if stored.Status.Phase != "deployed" || stored.Status.CurrentReplicas != 1 || stored.Spec.Replicas != 1 || model.AppRequiresKubernetesService(stored.Spec) {
		t.Fatalf("worker status after reconcile: %+v", stored.Status)
	}
}

func TestReconcileManagedAppWorkerObservesLegacyIdentityWithoutRestart(t *testing.T) {
	db := newStoreTestDatabase(t, "")
	tenant := mustCreateTenant(t, db, "background tasks")
	project := mustCreateProject(t, db, tenant.ID, "jobs", "")
	app := testkit.Must(db.CreateApp(tenant.ID, project.ID, "worker", "", model.AppSpec{
		Image: "registry.example/worker:v1", Replicas: 1, RuntimeID: model.DefaultManagedRuntimeID,
	}))(t)
	svc := &Service{Store: db}
	managed, live, key := legacyIdentityFixture(t, svc, app)
	managed.Metadata.Generation, managed.Metadata.ResourceVersion = 3, "24"
	managed.Status.ObservedGeneration = 3
	managed.Status.ReadyReplicas, managed.Status.DesiredReplicas = 1, 1
	managed.Status.Phase = runtime.ManagedAppPhaseError
	managed.Status.Conditions = []runtime.ManagedAppCondition{{Type: "ZeroDowntimeBlocked", Status: "True", Reason: "UnsupportedRolloutTopology"}}
	readyAt := managed.Status.CurrentReleaseReadyAt
	ns := managed.Metadata.Namespace
	statusWrites := 0
	transport := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		path := req.URL.Path
		switch {
		case req.Method == http.MethodGet && path == deploymentAPIPath(ns, runtime.RuntimeAppResourceName(app)):
			return okJSONResponse(string(testkit.Must(json.Marshal(live))(t))), nil
		case req.Method == http.MethodGet && path == managedAppAPIPath(ns, managed.Metadata.Name):
			return okJSONResponse(string(testkit.Must(json.Marshal(managed))(t))), nil
		case req.Method == http.MethodGet && req.URL.RawQuery != "":
			return okJSONResponse(`{"items":[]}`), nil
		case req.Method == http.MethodGet:
			return notFoundJSONResponse(), nil
		case req.Method == http.MethodPatch && path == managedAppAPIPath(ns, managed.Metadata.Name)+"/status":
			var body struct {
				Status runtime.ManagedAppStatus `json:"status"`
			}
			testkit.NoErr(t, json.NewDecoder(req.Body).Decode(&body))
			managed.Status = body.Status
			statusWrites++
		default:
			t.Fatalf("background audit attempted %s %s", req.Method, path)
		}
		return okJSONResponse(`{}`), nil
	})
	client := &kubeClient{client: &http.Client{Transport: transport}, baseURL: "http://kube.test"}
	for range 2 {
		testkit.NoErr(t, svc.reconcileManagedAppObject(context.Background(), client, managed))
	}
	status := managed.Status
	if statusWrites != 1 || status.Phase != runtime.ManagedAppPhaseReady || status.ReadyReplicas != 1 ||
		status.CurrentReleaseKey != key || status.CurrentReleaseReadyAt != readyAt || status.PendingReleaseKey != "" {
		t.Fatalf("expected one status update retaining the serving worker, got %d updates, %+v", statusWrites, status)
	}
	stored := testkit.Must(db.GetApp(app.ID))(t)
	if stored.Status.Phase != "deployed" || stored.Status.CurrentReplicas != 1 || stored.Spec.Replicas != 1 {
		t.Fatalf("incorrect worker status after observation: %+v", stored.Status)
	}
	if _, found := stored.Spec.Env["FUGUE_TOKEN"]; found {
		t.Fatal("retired platform field leaked into durable intent")
	}
}

func TestLegacyWorkerObservationRequiresUnchangedVerifiedRelease(t *testing.T) {
	for _, name := range []string{"pending release", "new generation", "changed image", "changed placement", "explicit deployment", "wrong owner", "unready", "live endpoint", "canonical handoff", "scaled target", "service added"} {
		t.Run(name, func(t *testing.T) {
			svc := &Service{}
			app := managedAppLiveGuardTestApp(nil)
			app.Spec.Ports = nil
			managed, live, _ := legacyIdentityFixture(t, svc, app)
			managed.Metadata.Generation, managed.Metadata.ResourceVersion = 2, "37"
			managed.Status.ObservedGeneration, managed.Status.ReadyReplicas = 2, 1
			desired := svc.Renderer.PrepareApp(app)
			scheduling := managed.Spec.Scheduling
			ctx := context.Background()
			switch name {
			case "pending release":
				managed.Status.PendingReleaseKey = "next"
			case "new generation":
				managed.Metadata.Generation++
			case "changed image":
				desired.Spec.Image = "registry.example/worker:v2"
			case "changed placement":
				scheduling.NodeSelector = map[string]string{"zone": "other"}
			case "explicit deployment":
				ctx = withManagedAppApplySource(ctx, managedAppApplySourceOperation, "operation")
			case "wrong owner":
				live.Metadata.OwnerReferences[0].UID = "another-owner"
			case "unready":
				live.Status.AvailableReplicas = 0
			case "canonical handoff":
				live.Metadata.Annotations[safeCanonicalHandoffAnnotation] = "{}"
			case "scaled target":
				desired.Spec.Replicas = 2
			case "service added":
				desired.Spec.Ports = []int{8080}
			}
			writes := 0
			client := managedAppLiveGuardClient(t, managed, live, true, name == "live endpoint", &writes)
			observed, err := svc.observeUnchangedLegacyWorker(ctx, client, managed.Metadata.Namespace, managed, desired, scheduling)
			testkit.NoErr(t, err)
			if observed || writes != 0 {
				t.Fatalf("unsafe legacy status projection: observed=%t writes=%d", observed, writes)
			}
		})
	}
}

func TestManagedAppLiveGuardWorkerReplacementRequiresOperation(t *testing.T) {
	svc := &Service{}
	current := managedAppLiveGuardTestApp(nil)
	current.Spec.Ports = nil
	managed, live, _ := legacyIdentityFixture(t, svc, current)
	desired := current
	desired.Spec.Image = "registry.example/worker:v2"
	writes := 0
	client := managedAppLiveGuardClient(t, managed, live, true, false, &writes)
	_, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, "", managed.Spec.Scheduling)
	testkit.ErrContains(t, err, "requires an explicit operation")
	got, err := svc.prepareManagedAppReconcileRolloutWithEvidence(context.Background(), client, managed.Metadata.Namespace, managed, desired, model.OperationTypeDeploy, managed.Spec.Scheduling)
	testkit.NoErr(t, err)
	testkit.Equal(t, got.Spec.Image, desired.Spec.Image)
	testkit.Equal(t, writes, 0)
}
