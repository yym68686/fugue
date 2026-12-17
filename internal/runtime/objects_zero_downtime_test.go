package runtime

import (
	"encoding/json"
	"fugue/internal/drainbudget"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"testing"
)

func TestZeroDowntimePolicyNeverRendersRecreateForDurableService(t *testing.T) {
	for _, mode := range []string{model.AppZeroDowntimeModeDrainOnly, model.AppZeroDowntimeModeSafe} {
		t.Run(mode, func(t *testing.T) {
			app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: true, Mode: mode}}, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueWorkspaceRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}}}
			deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
			spec := deployment["spec"].(map[string]any)
			strategy := spec["strategy"].(map[string]any)
			testkit.Equal(t, strategy["type"], "RollingUpdate")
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
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{Image: "ghcr.io/example/demo:latest", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_demo", RolloutIntent: model.AppRolloutIntentOnlineEnvironmentUpdate, PersistentStorage: &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO, StorageClassName: model.AppStorageClassFugueLocalRWO, Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}}}}}
	deployment := firstObjectByKind(t, buildAppObjects(app, SchedulingConstraints{}), "Deployment")
	annotations := deployment["metadata"].(map[string]any)["annotations"].(map[string]string)
	testkit.Equal(t, annotations["fugue.io/rollout-reason"], "environment-only")
	testkit.Requiref(t, annotations[FugueAnnotationZeroDowntimeRequired] == "true", "expected environment rollout to block destructive repair, got %#v", annotations)
}

func TestCanonicalDrainBudgetIsAgentOnlyAndKeepsRuntimeIdentity(t *testing.T) {
	app := model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Spec: model.AppSpec{
		Image: "example.invalid/demo:v1", Ports: []int{8080}, Replicas: 1, EphemeralPaths: []string{"/cache"},
		Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{Enabled: true, Mode: model.AppZeroDowntimeModeSafe}},
	}}
	for _, role := range []string{AppRevisionRoleDefault, AppRevisionRoleCandidate, AppRevisionRolePrevious} {
		opts := defaultRenderOptions()
		opts.Revision = AppRevisionRenderOptions{Role: role, Suffix: "v2"}
		deployment := buildAppDeploymentObjectWithOptions("ns", app, appLabels(app), SchedulingConstraints{}, nil, opts)
		spec := agentNestedValue(deployment, "spec", "template", "spec").(map[string]any)
		volumes := agentObjectSlice(spec["volumes"])
		main := agentObjectSlice(spec["containers"])[0]
		testkit.Equal(t, len(agentObjectSlice(main["volumeMounts"])), 1)
		agent := agentObjectSlice(spec["initContainers"])[0]
		mounts := agentObjectSlice(agent["volumeMounts"])
		if role != AppRevisionRoleDefault {
			testkit.Equal(t, len(volumes), 1)
			testkit.Equal(t, len(mounts), 0)
			continue
		}
		testkit.Equal(t, len(volumes), 2)
		testkit.Equal(t, len(mounts), 1)
		testkit.Require(t, mounts[0]["name"] == drainbudget.VolumeName && mounts[0]["mountPath"] == drainbudget.MountPath && mounts[0]["readOnly"] == true && mounts[0]["subPath"] == nil, "drain budget cannot refresh")
		items := agentObjectSlice(agentNestedValue(volumes[1], "downwardAPI", "items"))
		testkit.Equal(t, len(items), 2)
		testkit.Require(t, agentNestedValue(items[0], "fieldRef", "fieldPath") == "metadata.uid" && agentNestedValue(items[1], "fieldRef", "fieldPath") == "metadata.annotations['"+drainbudget.Annotation+"']", "wrong projection")
		key := managedDeploymentRuntimeKey(deployment)
		data, err := json.Marshal(deployment)
		testkit.NoErr(t, err, "serialize deployment")
		var wire map[string]any
		testkit.NoErr(t, json.Unmarshal(data, &wire), "decode deployment")
		testkit.Equal(t, managedDeploymentRuntimeKey(wire), key)
		delete(agent, "volumeMounts")
		spec["volumes"] = volumes[:1]
		testkit.Equal(t, managedDeploymentRuntimeKey(deployment), key, "existing app key changed on helper upgrade")
		spec["volumes"] = volumes[:0]
		testkit.Require(t, managedDeploymentRuntimeKey(deployment) != key, "application volume was ignored")
	}
}
