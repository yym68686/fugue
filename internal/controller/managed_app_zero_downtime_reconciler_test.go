package controller

import (
	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
	"testing"
)

func TestStoredManagedAppDesiredInfersEnvironmentOnlyOnlineRollout(t *testing.T) {
	managedSnapshot := zeroDowntimeReconcilerTestApp()
	managedSnapshot.Spec.Continuity = nil
	storedDesired := managedSnapshot
	storedDesired.Spec.Env = map[string]string{"MODE": "new"}
	got := storedManagedAppDesiredWithRolloutIntent(managedSnapshot, storedDesired)
	testkit.Requiref(t, got.Spec.RolloutIntent == model.AppRolloutIntentOnlineEnvironmentUpdate, "expected environment-only rollout intent, got %q", got.Spec.RolloutIntent)
	objects := runtime.BuildManagedAppChildObjects(got, runtime.SchedulingConstraints{}, runtime.ManagedAppOwnerReference(runtime.ManagedAppObject{}))
	deployment := controllerTestFirstObjectByKind(t, objects, "Deployment")
	spec := deployment["spec"].(map[string]any)
	strategy := spec["strategy"].(map[string]any)
	testkit.Equal(t, strategy["type"], "RollingUpdate")
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Equal(t, annotations["fugue.io/rollout-reason"], "environment-only")
}

func TestManagedAppSnapshotKeepsCurrentEnvironmentRollout(t *testing.T) {
	stored := zeroDowntimeReconcilerTestApp()
	stored.Spec.Continuity = nil
	stored.Spec.Env = map[string]string{"MODE": "new"}
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineEnvironmentUpdate
	testkit.Require(t, managedAppSnapshotCarriesCurrentOnlineRollout(managedSnapshot, stored), "expected matching environment rollout snapshot to remain authoritative")
	newerStored := stored
	newerStored.Spec.Env = map[string]string{"MODE": "newer"}
	testkit.Require(t, !managedAppSnapshotCarriesCurrentOnlineRollout(managedSnapshot, newerStored), "expected a newer stored environment update to supersede the old snapshot")
}

func TestManagedAppSnapshotKeepsCurrentMixedZeroDowntimeRestart(t *testing.T) {
	stored := zeroDowntimeReconcilerTestApp()
	stored.Spec.Image = "ghcr.io/example/demo:v2"
	stored.Spec.TerminationGracePeriodSeconds = 60
	managedSnapshot := stored
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart
	testkit.Require(t, managedAppSnapshotCarriesCurrentOnlineRollout(managedSnapshot, stored), "expected matching mixed zero-downtime restart snapshot to remain authoritative")
	newerStored := stored
	newerStored.Spec.Image = "ghcr.io/example/demo:v3"
	testkit.Require(t, !managedAppSnapshotCarriesCurrentOnlineRollout(managedSnapshot, newerStored), "expected a newer mixed restart to supersede the old snapshot")
	disabledStored := stored
	disabledStored.Spec.Continuity = nil
	disabledSnapshot := disabledStored
	disabledSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart
	testkit.Require(t, managedAppSnapshotCarriesCurrentOnlineRollout(disabledSnapshot, disabledStored), "expected completed online policy-disable snapshot to remain authoritative")
}

func TestManagedAppSnapshotTreatsBuildpacksLauncherAsExecutionPlumbing(t *testing.T) {
	t.Parallel()
	stored := zeroDowntimeReconcilerTestApp()
	stored.Spec.PersistentStorage = nil
	stored.Spec.Command = []string{"sh", "-lc", "python -m uvicorn app.main:app"}
	source := &model.AppSource{Type: model.AppSourceTypeUpload, BuildStrategy: model.AppBuildStrategyBuildpacks}
	model.SetAppSourceState(&stored, source, source)
	managedSnapshot := stored
	managedSnapshot.Spec.Command = []string{defaultCNBLauncherPath}
	managedSnapshot.Spec.Args = append([]string(nil), stored.Spec.Command...)
	managedSnapshot.Spec.RolloutIntent = model.AppRolloutIntentOnlineRestart
	testkit.Require(t, managedAppSnapshotCarriesCurrentOnlineRollout(managedSnapshot, stored), "buildpacks launcher wrapper must not supersede the matching serving snapshot")
	if fields := managedAppOnlineRolloutSnapshotMismatchFields(managedSnapshot, stored); len(fields) != 0 {
		t.Fatalf("matching Buildpacks snapshot reported drift in %v", fields)
	}
	stored.Spec.Command = []string{"sh", "-lc", "worker"}
	if managedAppSnapshotCarriesCurrentOnlineRollout(managedSnapshot, stored) {
		t.Fatal("changed user command retained the previous rollout")
	}
	fields := managedAppOnlineRolloutSnapshotMismatchFields(managedSnapshot, stored)
	if len(fields) != 1 || fields[0] != "Spec.Command[2]" {
		t.Fatalf("changed command should identify only Spec.Command[2], got %v", fields)
	}
}

func zeroDowntimeReconcilerTestApp() model.App {
	return model.App{
		ID:        "app_demo",
		TenantID:  "tenant_demo",
		ProjectID: "project_demo",
		Name:      "demo",
		Spec:      model.AppSpec{Image: "ghcr.io/example/demo:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Env: map[string]string{"MODE": "old"}, Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: true, Mode: model.AppZeroDowntimeModeDrainOnly}}, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLocalRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}},
	}
}
