package runtime

import (
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestZeroDowntimePolicyNeverRendersRecreateForDurableService(t *testing.T) {
	for _, mode := range []string{model.AppZeroDowntimeModeDrainOnly, model.AppZeroDowntimeModeSafe} {
		t.Run(mode, func(t *testing.T) {
			app := model.App{
				ID:       "app_demo",
				TenantID: "tenant_demo",
				Name:     "demo",
				Spec: model.AppSpec{
					Image:     "ghcr.io/example/demo:latest",
					Ports:     []int{8080},
					Replicas:  1,
					RuntimeID: "runtime_demo",
					Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{
						Enabled: true,
						Mode:    mode,
					}},
					PersistentStorage: &model.AppPersistentStorageSpec{
						Mode:             model.AppPersistentStorageModeMovableRWO,
						StorageClassName: model.AppStorageClassFugueWorkspaceRWO,
						Mounts: []model.AppPersistentStorageMount{
							{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
						},
					},
				},
			}

			deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
			spec := deployment["spec"].(map[string]any)
			strategy := spec["strategy"].(map[string]any)
			if got := strategy["type"]; got != "RollingUpdate" {
				t.Fatalf("zero-downtime service must never render Recreate, got %#v", got)
			}
			rolling := strategy["rollingUpdate"].(map[string]any)
			testkit.Requiref(t, !(rolling["maxUnavailable"] != 0 || rolling["maxSurge"] != 1), "unexpected zero-downtime rolling strategy: %#v", rolling)
			annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
			testkit.Requiref(t, annotations["fugue.io/downtime-class"] == "online-required", "expected online-required annotation, got %#v", annotations)
			testkit.Requiref(t, annotations["fugue.io/rollout-reason"] == model.AppZeroDowntimeRequirementSourceServicePolicy, "expected policy rollout reason, got %#v", annotations)
			testkit.Requiref(t, annotations[FugueAnnotationZeroDowntimeSource] == model.AppZeroDowntimeRequirementSourceServicePolicy, "expected service-policy requirement source, got %#v", annotations)
			testkit.Requiref(t, annotations[FugueAnnotationZeroDowntimeRequired] == "true", "expected destructive repair guard annotation, got %#v", annotations)
			testkit.Requiref(t, annotations["fugue.io/drain-mode"] != "", "expected strict drain annotations, got %#v", annotations)
		})
	}
}

func TestEnvironmentRolloutIntentHasPreciseReason(t *testing.T) {
	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:         "ghcr.io/example/demo:latest",
			Ports:         []int{8080},
			Replicas:      1,
			RuntimeID:     "runtime_demo",
			RolloutIntent: model.AppRolloutIntentOnlineEnvironmentUpdate,
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueLocalRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}

	deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	if got := annotations["fugue.io/rollout-reason"]; got != "environment-only" {
		t.Fatalf("expected environment-only rollout reason, got %q", got)
	}
	testkit.Requiref(t, annotations[FugueAnnotationZeroDowntimeRequired] == "true", "expected environment rollout to block destructive repair, got %#v", annotations)
}
