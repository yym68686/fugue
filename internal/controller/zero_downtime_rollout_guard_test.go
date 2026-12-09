package controller

import (
	"context"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestZeroDowntimeRolloutGuardAllowsValidatedLocalRWOEnvironmentRestart(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLocalRWO)
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, desired)

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: "node-a"}},
	)
	testkit.Requiref(t, !decision.Refused, "expected validated local RWO rollout to be allowed: %+v", decision)
	testkit.Requiref(t, decision.RolloutIntent == model.AppRolloutIntentOnlineEnvironmentUpdate, "expected environment rollout intent, got %+v", decision)
}

func TestZeroDowntimeRolloutGuardLonghornImageUpdateRequiresNodePin(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLonghornRWO)
	desired := current
	desired.Spec.Image = "ghcr.io/example/demo:next"
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, desired)
	for _, pin := range []string{"", "node-a"} {
		t.Run("pin="+pin, func(t *testing.T) {
			decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(op, current, desired, runtime.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: pin}})
			testkit.Requiref(t, decision.Refused == (pin == ""), "Longhorn rolling upgrade requires same-node proof: %+v", decision)
			testkit.Requiref(t, !(pin != "" && (decision.RolloutIntent != model.AppRolloutIntentOnlineImageUpdate || decision.Strategy != "RollingUpdate")), "expected an online image upgrade, got %+v", decision)
		})
	}
}

func TestZeroDowntimeRolloutGuardRefusesWorkspaceRWO(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, desired)

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: "node-a"}},
	)
	testkit.Requiref(t, decision.Refused, "expected workspace RWO rollout to be refused: %+v", decision)
	testkit.Requiref(t, decision.Reason == "storage class fugue-workspace-rwo does not support same-node online dual mount", "unexpected refusal reason: %+v", decision)
}

func TestZeroDowntimeRolloutGuardRefusesUnclassifiedRestart(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLocalRWO)
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}
	desired.Spec.Ports = []int{9090}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, desired)

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, !(!decision.Refused || decision.Reason != "the requested restart has no validated online rollout plan"), "expected unclassified restart to fail closed: %+v", decision)
}

func TestZeroDowntimeRolloutGuardRefusesMigration(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLocalRWO)
	desired := current
	desired.Spec.RuntimeID = "runtime_other"
	op := model.Operation{Type: model.OperationTypeMigrate, DesiredSpec: &desired.Spec}

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, !(!decision.Refused || decision.Reason != "the requested restart has no validated online rollout plan"), "expected migration without an online handoff plan to fail closed: %+v", decision)
}

func TestZeroDowntimeRolloutGuardAllowsStatelessManagedRuntimeMigration(t *testing.T) {
	current := zeroDowntimeGuardTestApp("")
	current.Spec.PersistentStorage = nil
	current.Spec.RuntimeID = "runtime_source"
	desired := current
	desired.Spec.RuntimeID = "runtime_target"
	op := model.Operation{Type: model.OperationTypeMigrate, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecisionWithScheduling(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{NodeSelector: map[string]string{"fugue.io/shared-pool": "internal"}},
		runtime.SchedulingConstraints{NodeSelector: map[string]string{
			"fugue.io/shared-pool":           "internal",
			"fugue.io/location-country-code": "de",
		}},
		"",
	)
	testkit.Requiref(t, !decision.Refused, "stateless managed runtime migration should have a validated online plan: %+v", decision)
	testkit.Requiref(t, decision.RolloutIntent == model.AppRolloutIntentOnlineRestart, "expected online restart migration intent, got %+v", decision)
	testkit.Requiref(t, !(!decision.PodTemplateChanged || decision.Strategy != "RollingUpdate"), "expected migration scheduling to produce an online RollingUpdate: %+v", decision)
}

func TestZeroDowntimeRolloutGuardRefusesRestartThatRemovesService(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLocalRWO)
	desired := current
	desired.Spec.NetworkMode = model.AppNetworkModeBackground
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, desired)

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, !(!decision.Refused || decision.Reason != "the requested restart removes the cluster service while zero downtime is enabled"), "expected service removal to fail closed: %+v", decision)
}

func TestZeroDowntimeRolloutGuardDisablesPolicyThroughOnlineLocalRWORollout(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLocalRWO)
	desired := current
	desired.Spec.Continuity = nil
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, desired)

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, !decision.Refused, "expected local RWO policy disable to preserve zero downtime: %+v", decision)
	testkit.Requiref(t, decision.RolloutIntent == model.AppRolloutIntentOnlineRestart, "expected policy disable to use online restart, got %+v", decision)
	objects := runtime.BuildManagedAppChildObjects(desired, runtime.SchedulingConstraints{}, nil)
	deployment := controllerTestFirstObjectByKind(t, objects, "Deployment")
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Requiref(t, annotations[runtime.FugueAnnotationZeroDowntimeRequired] == "true", "expected policy-disable transition to retain destructive repair guard, got %#v", annotations)
}

func TestZeroDowntimeRolloutGuardRefusesPolicyDisableThatWouldRecreate(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	desired := current
	desired.Spec.Continuity = nil
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	desired.Spec.RolloutIntent = rolloutIntentForManagedOperation(op, current, desired)

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, decision.Refused, "expected policy disable on unsupported storage to fail closed: %+v", decision)
	testkit.Requiref(t, !(decision.Strategy != "RollingUpdate" || decision.DowntimeClass != "online-required" || decision.RolloutMode != "rolling-restart"), "expected the service default to prevent rendering Recreate: %+v", decision)
	testkit.Requiref(t, decision.Reason == "storage class fugue-workspace-rwo does not support same-node online dual mount", "unexpected rendered-strategy refusal reason: %+v", decision)
}

func TestZeroDowntimeRolloutGuardProtectsRunningServiceWithoutExplicitPolicy(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	current.Spec.Continuity = nil
	current.Status.CurrentReplicas = 1
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, decision.Refused, "running service should fail closed without requiring an explicit policy: %+v", decision)
	testkit.Requiref(t, decision.RequirementSource == model.AppZeroDowntimeRequirementSourceServiceDefault, "expected service-default requirement source: %+v", decision)
}

func TestZeroDowntimeRolloutGuardProtectsPreviouslyServingAppWhileReplicasAreUnobserved(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	current.Spec.Continuity = nil
	current.Status.CurrentReplicas = 0
	current.Status.CurrentRuntimeID = current.Spec.RuntimeID
	desired := current
	desired.Spec.NetworkMode = model.AppNetworkModeBackground
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, decision.Refused, "previously serving app must remain protected while observed replicas are zero: %+v", decision)
	testkit.Requiref(t, decision.Reason == "the requested restart removes the cluster service while zero downtime is enabled", "unexpected refusal reason: %+v", decision)
}

func TestZeroDowntimeRolloutGuardAllowsInitialDeployWithoutAServiceToProtect(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	current.Spec.Continuity = nil
	current.Status.CurrentReplicas = 0
	current.Status.Phase = "deploying"
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, !(decision.Refused || decision.RequirementSource != ""), "initial deploy has no live service to protect: %+v", decision)
}

func TestManagedAppReconcileGuardRefusesStoredDriftBeforeApply(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	current.Spec.Continuity = nil
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: "app-demo", Namespace: "fg-tenant-demo"},
		Spec: runtime.ManagedAppSpec{
			AppID:     current.ID,
			TenantID:  current.TenantID,
			ProjectID: current.ProjectID,
			Name:      current.Name,
			AppSpec:   current.Spec,
		},
		Status: runtime.ManagedAppStatus{
			Phase:         runtime.ManagedAppPhaseReady,
			ReadyReplicas: 1,
		},
	}
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}

	_, err := (&Service{Renderer: runtime.Renderer{}}).prepareManagedAppReconcileRollout(
		context.Background(), managed, desired, runtime.SchedulingConstraints{},
	)
	testkit.Require(t, err != nil, "stored desired drift on unsupported serving storage must be refused before Kubernetes apply")
}

func TestManagedAppReconcileGuardAllowsInitialStoredSnapshot(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	current.Spec.Continuity = nil
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: "app-demo", Namespace: "fg-tenant-demo"},
		Spec: runtime.ManagedAppSpec{
			AppID:     current.ID,
			TenantID:  current.TenantID,
			ProjectID: current.ProjectID,
			Name:      current.Name,
			AppSpec:   current.Spec,
		},
		Status: runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhasePending},
	}
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}

	if _, err := (&Service{Renderer: runtime.Renderer{}}).prepareManagedAppReconcileRollout(
		context.Background(), managed, desired, runtime.SchedulingConstraints{},
	); err != nil {
		t.Fatalf("initial stored snapshot must not be blocked: %v", err)
	}
}

func TestManagedAppReconcileGuardAllowsRecoveryFromInitialFailure(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueWorkspaceRWO)
	current.Spec.Continuity = nil
	managed := runtime.ManagedAppObject{
		Metadata: runtime.ManagedAppMeta{Name: "app-demo", Namespace: "fg-tenant-demo"},
		Spec: runtime.ManagedAppSpec{
			AppID:     current.ID,
			TenantID:  current.TenantID,
			ProjectID: current.ProjectID,
			Name:      current.Name,
			AppSpec:   current.Spec,
		},
		Status: runtime.ManagedAppStatus{Phase: runtime.ManagedAppPhaseError},
	}
	if _, err := (&Service{Renderer: runtime.Renderer{}}).prepareManagedAppReconcileRollout(
		context.Background(), managed, current, runtime.SchedulingConstraints{},
	); err != nil {
		t.Fatalf("an initial failed deployment must remain repairable: %v", err)
	}
}

func TestManagedAppAllowsRecoveryFromCrashLoopAfterPreviouslySuccessfulRelease(t *testing.T) {
	var deployment kubeDeployment
	deployment.Metadata.Generation = 4
	deployment.Status.ObservedGeneration = 4
	deployment.Status.Conditions = []runtime.ManagedAppCondition{
		{Type: "Progressing", Status: "True", Reason: "NewReplicaSetAvailable"},
		{Type: "Available", Status: "False", Reason: "MinimumReplicasUnavailable"},
	}
	current := model.AppSpec{Image: "example.test/app:v1", Replicas: 1, NetworkMode: model.AppNetworkModeBackground}
	desired := current
	desired.Image = "example.test/app:v2"
	testkit.Require(t, managedAppAllowsUnavailableRecovery(deployment, current, desired, false, true), "CrashLoop pod evidence should permit stateless recovery")
}

func zeroDowntimeGuardTestApp(storageClass string) model.App {
	return model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Env:       map[string]string{"MODE": "old"},
			Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{
				Enabled: true,
				Mode:    model.AppZeroDowntimeModeDrainOnly,
			}},
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: storageClass,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}
}

func TestExclusiveWriterRolloutGuard(t *testing.T) {
	current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLonghornRWO)
	current.Spec.Continuity = nil
	current.Status.CurrentReplicas = 1
	desired := current
	desired.Spec = current.Spec.DeepCopy()
	desired.Spec.PersistentStorage.WriterPolicy = model.AppStorageWriterPolicyExclusive
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
	svc := &Service{}
	decide := func() zeroDowntimeRolloutGuardDecision {
		return svc.zeroDowntimeRolloutGuardDecision(op, current, desired, runtime.SchedulingConstraints{})
	}
	if got := decide(); !got.Refused || got.Reason != "stop the app before changing its persistent storage writer policy" {
		t.Fatalf("expected a live writer-policy change to be refused: %+v", got)
	}
	current.Spec.PersistentStorage.WriterPolicy = model.AppStorageWriterPolicyExclusive
	desired.Spec.Image = "registry.example/app:next"
	if got := decide(); got.Refused || got.RequirementSource != "" {
		t.Fatalf("exclusive writer deploy and rollback must be allowed through Recreate: %+v", got)
	}
	desired.Spec.Replicas = 2
	if got := decide(); !got.Refused || got.Reason != "exclusive persistent storage supports at most one replica" {
		t.Fatalf("exclusive writer must not be scaled out: %+v", got)
	}
}
