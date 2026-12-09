package controller

import (
	"reflect"
	"testing"

	"fugue/internal/model"
	"fugue/internal/runtime"
	"fugue/internal/testkit"
)

func TestRolloutIntentForManagedOperationAfterCPURequestResize(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*model.AppSpec)
		want   string
	}{
		{"image", func(spec *model.AppSpec) { spec.Image = "ghcr.io/example/demo:v2" }, model.AppRolloutIntentOnlineImageUpdate},
		{"config", func(spec *model.AppSpec) { spec.Files = []model.AppFile{{Path: "/etc/config.yaml", Content: "new"}} }, model.AppRolloutIntentOnlineConfigUpdate},
		{"restart", func(spec *model.AppSpec) { spec.RestartToken = "new" }, model.AppRolloutIntentOnlineRestart},
		{"environment", func(spec *model.AppSpec) { spec.Env = map[string]string{"MODE": "new"} }, model.AppRolloutIntentOnlineEnvironmentUpdate},
		{"resources", func(spec *model.AppSpec) { spec.Resources = &model.ResourceSpec{CPUMilliCores: 200} }, model.AppRolloutIntentOnlineResourceUpdate},
		{"lifecycle", func(spec *model.AppSpec) { spec.TerminationGracePeriodSeconds = 60 }, model.AppRolloutIntentOnlineLifecycleUpdate},
		{"mixed", func(spec *model.AppSpec) {
			spec.Image = "ghcr.io/example/demo:v2"
			spec.Env = map[string]string{"MODE": "new"}
		}, model.AppRolloutIntentOnlineRestart},
		{"topology", func(spec *model.AppSpec) { spec.Ports = []int{9090} }, ""},
		{"bookkeeping only", func(spec *model.AppSpec) {}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			current := zeroDowntimeGuardTestApp(model.AppStorageClassFugueLocalRWO)
			templateCPU := int64(400)
			current.Spec.CPURequestTemplateMilliCores = &templateCPU
			current.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 100}
			current.Spec.Files = []model.AppFile{{Path: "/etc/config.yaml", Content: "old"}}
			desired := current
			// A regular deployment consumes the immutable template marker while
			// retaining the effective CPU request verified by the in-place resize.
			desired.Spec.CPURequestTemplateMilliCores = nil
			tc.change(&desired.Spec)
			currentBefore, desiredBefore := current.Spec, desired.Spec
			op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}
			if got := rolloutIntentForManagedOperation(op, current, desired); got != tc.want {
				t.Fatalf("expected %q after CPU resize, got %q", tc.want, got)
			}
			testkit.Require(t, !(!reflect.DeepEqual(current.Spec, currentBefore) || !reflect.DeepEqual(desired.Spec, desiredBefore) || templateCPU != 400), "intent classification must preserve serving and desired snapshots")
			if tc.want == "" {
				return
			}
			desired.Spec.RolloutIntent = tc.want
			decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
				op, current, desired,
				runtime.SchedulingConstraints{NodeSelector: map[string]string{kubeHostnameLabelKey: "node-a"}},
			)
			testkit.Requiref(t, !(decision.Refused || !decision.PodTemplateChanged || decision.Strategy != "RollingUpdate"), "expected validated rolling deployment after CPU resize: %+v", decision)
		})
	}
}

func TestRolloutIntentForManagedOperationDetectsRestartOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:        "ghcr.io/example/demo:latest",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
		},
	}
	desired := current
	desired.Spec.RestartToken = "restart_new"
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineRestart {
		t.Fatalf("expected online restart rollout intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDetectsConfigFileOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:        "ghcr.io/example/demo:latest",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
			Files: []model.AppFile{
				{Path: "/etc/demo/config.yaml", Content: "mode: old\n", Mode: 0o644},
			},
		},
	}
	desired := current
	desired.Spec.Files = append([]model.AppFile(nil), current.Spec.Files...)
	desired.Spec.RestartToken = "restart_new"
	desired.Spec.Files[0].Content = "mode: new\n"
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineConfigUpdate {
		t.Fatalf("expected online config rollout intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsPersistentStorageStructureChange(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeMovableRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml", SeedContent: "providers: []\n"},
				},
			},
		},
	}
	desired := current
	persistent := *current.Spec.PersistentStorage
	persistent.Mounts = append([]model.AppPersistentStorageMount(nil), current.Spec.PersistentStorage.Mounts...)
	desired.Spec.PersistentStorage = &persistent
	desired.Spec.PersistentStorage.Mounts[0].Path = "/home/config/api.yaml"
	desired.Spec.PersistentStorage.Mounts[0].SeedContent = "providers:\n- openai\n"
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no rollout intent for persistent storage structure change, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsImageAndLifecycleDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:        "ghcr.io/example/demo:latest",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
		},
	}
	desired := current
	desired.Spec.Image = "ghcr.io/example/demo:v2"
	desired.Spec.RestartToken = "restart_new"
	desired.Spec.TerminationGracePeriodSeconds = 30
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no rollout intent for mixed image and lifecycle deploy, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDetectsEnvironmentOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Env:       map[string]string{"ROUTING_MODE": "old"},
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueLocalRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}
	desired := current
	desired.Spec.Env = map[string]string{"ROUTING_MODE": "new"}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineEnvironmentUpdate {
		t.Fatalf("expected online environment rollout intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationIgnoresInjectedEnvironmentDrift(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Env:       map[string]string{"ROUTING_MODE": "stable", "FUGUE_APP_ID": "old"},
		},
	}
	desired := current
	desired.Spec.Env = map[string]string{"ROUTING_MODE": "stable", "FUGUE_APP_ID": "new"}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected injected environment drift to be ignored, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationUsesOnlineRestartForMixedZeroDowntimeChange(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:                         "ghcr.io/example/demo:v1",
			Ports:                         []int{8080},
			Replicas:                      1,
			RuntimeID:                     "runtime_demo",
			TerminationGracePeriodSeconds: 30,
			Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{
				Enabled: true,
				Mode:    model.AppZeroDowntimeModeDrainOnly,
			}},
		},
	}
	desired := current
	desired.Spec.Image = "ghcr.io/example/demo:v2"
	desired.Spec.TerminationGracePeriodSeconds = 60
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineRestart {
		t.Fatalf("expected mixed zero-downtime restart intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsStructuralChangeUnderZeroDowntime(t *testing.T) {
	current := model.App{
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
		},
	}
	desired := current
	desired.Spec.Env = map[string]string{"MODE": "new"}
	desired.Spec.Ports = []int{9090}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected structural change to have no online rollout plan, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDoesNotRestartForSafePolicyTuning(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Continuity: &model.AppContinuityPolicy{ZeroDowntime: &model.AppZeroDowntimePolicy{
				Enabled:               true,
				Mode:                  model.AppZeroDowntimeModeSafe,
				RollbackWindowSeconds: 60,
			}},
		},
	}
	desired := current
	policy := *current.Spec.Continuity.ZeroDowntime
	continuity := *current.Spec.Continuity
	policy.RollbackWindowSeconds = 120
	continuity.ZeroDowntime = &policy
	desired.Spec.Continuity = &continuity
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected policy tuning not to restart the app, got %q", got)
	}
	decision := (&Service{Renderer: runtime.Renderer{}}).zeroDowntimeRolloutGuardDecision(
		op,
		current,
		desired,
		runtime.SchedulingConstraints{},
	)
	testkit.Requiref(t, !(decision.Refused || decision.PodTemplateChanged), "expected policy tuning to avoid a pod rollout: %+v", decision)
}

func TestRolloutIntentForManagedOperationDetectsImageOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Source: &model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         "ghcr.io/example/demo:latest",
			ResolvedImageRef: "registry.push.example/demo:image-old",
		},
		Spec: model.AppSpec{
			Image:        "registry.pull.example/fugue-apps/demo@sha256:old",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
		},
	}
	model.NormalizeAppSourceState(&current)
	desired := current
	desired.Spec.Image = "registry.pull.example/fugue-apps/demo@sha256:new"
	desired.Spec.RestartToken = "restart_new"
	nextSource := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo:latest",
		ResolvedImageRef: "registry.push.example/demo:image-new",
	}
	model.SetAppSourceState(&desired, &nextSource, &nextSource)
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected online image rollout intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsWorkspaceRWOImageOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:        "registry.pull.example/fugue-apps/demo@sha256:old",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueWorkspaceRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml"},
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"},
				},
			},
		},
	}
	desired := current
	desired.Spec.Image = "registry.pull.example/fugue-apps/demo@sha256:new"
	desired.Spec.RestartToken = "restart_new"
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no online rollout intent for workspace RWO storage, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDetectsLocalRWOImageOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Source: &model.AppSource{
			Type:             model.AppSourceTypeDockerImage,
			ImageRef:         "ghcr.io/example/demo:latest",
			ResolvedImageRef: "registry.push.example/demo:image-old",
		},
		Spec: model.AppSpec{
			Image:        "registry.pull.example/fugue-apps/demo@sha256:old",
			Ports:        []int{8080},
			Replicas:     1,
			RuntimeID:    "runtime_demo",
			RestartToken: "restart_old",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueLocalRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindFile, Path: "/home/api.yaml"},
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/home/data"},
				},
			},
		},
	}
	model.NormalizeAppSourceState(&current)
	desired := current
	desired.Spec.Image = "registry.pull.example/fugue-apps/demo@sha256:new"
	desired.Spec.RestartToken = "restart_new"
	nextSource := model.AppSource{
		Type:             model.AppSourceTypeDockerImage,
		ImageRef:         "ghcr.io/example/demo:latest",
		ResolvedImageRef: "registry.push.example/demo:image-new",
	}
	model.SetAppSourceState(&desired, &nextSource, &nextSource)
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected local RWO online image rollout intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsImageAndResourceDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "registry.pull.example/fugue-apps/demo@sha256:old",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Resources: &model.ResourceSpec{
				CPUMilliCores: 250,
			},
		},
	}
	desired := current
	desired.Spec.Image = "registry.pull.example/fugue-apps/demo@sha256:new"
	desired.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 500}
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no rollout intent for image plus resource deploy, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDetectsResourceOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			Resources: &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 512},
			RuntimeID: "runtime_demo",
		},
	}
	desired := current
	desired.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 500, MemoryMebibytes: 1024}
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineResourceUpdate {
		t.Fatalf("expected online resource update rollout intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsPostgresResourceOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Postgres: &model.AppPostgresSpec{
				Database:  "demo",
				User:      "demo",
				Password:  "secret",
				Resources: &model.ResourceSpec{CPUMilliCores: 250, MemoryMebibytes: 512},
			},
		},
	}
	desired := current
	desired.Spec.Postgres = &model.AppPostgresSpec{
		Database:  "demo",
		User:      "demo",
		Password:  "secret",
		Resources: &model.ResourceSpec{CPUMilliCores: 500, MemoryMebibytes: 1024},
	}
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no online rollout intent for postgres resource-only deploy, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsResourceAndImageDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			Resources: &model.ResourceSpec{MemoryMebibytes: 512},
			RuntimeID: "runtime_demo",
		},
	}
	desired := current
	desired.Spec.Image = "ghcr.io/example/demo:v2"
	desired.Spec.Resources = &model.ResourceSpec{MemoryMebibytes: 1024}
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no rollout intent for image plus resource deploy, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsNoopDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:latest",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}
	desired := current
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no rollout intent for noop deploy, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDetectsLifecycleOnlyDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:                         "ghcr.io/example/demo:latest",
			Ports:                         []int{8080},
			Replicas:                      1,
			RuntimeID:                     "runtime_demo",
			TerminationGracePeriodSeconds: 30,
		},
	}
	desired := current
	desired.Spec.TerminationGracePeriodSeconds = 2100
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineLifecycleUpdate {
		t.Fatalf("expected online lifecycle update rollout intent, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsLifecycleAndImageDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:                         "ghcr.io/example/demo:latest",
			Ports:                         []int{8080},
			Replicas:                      1,
			RuntimeID:                     "runtime_demo",
			TerminationGracePeriodSeconds: 30,
		},
	}
	desired := current
	desired.Spec.Image = "ghcr.io/example/demo:v2"
	desired.Spec.TerminationGracePeriodSeconds = 2100
	op := model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no rollout intent for image plus lifecycle deploy, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationUsesOnlineRestartForMixedDefaultServiceUpdate(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Status:   model.AppStatus{CurrentReplicas: 1},
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Resources: &model.ResourceSpec{CPUMilliCores: 250},
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueLocalRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}
	desired := current
	desired.Spec.Image = "ghcr.io/example/demo:v2"
	desired.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 500}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineRestart {
		t.Fatalf("expected mixed serving update to use the default online restart plan, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationTreatsRightSizingPolicyAsResourceOnly(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Status:   model.AppStatus{CurrentReplicas: 1},
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
			Resources: &model.ResourceSpec{CPUMilliCores: 250},
			RightSizing: &model.AppRightSizingSpec{
				Mode:        model.AppRightSizingModeAuto,
				WindowHours: 168,
				MinSamples:  12,
			},
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueLocalRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"},
				},
			},
		},
	}
	desired := current
	desired.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 500}
	desired.Spec.RightSizing = &model.AppRightSizingSpec{
		Mode:        model.AppRightSizingModeRecommend,
		WindowHours: 168,
		MinSamples:  12,
	}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineResourceUpdate {
		t.Fatalf("right-sizing policy drift must not turn a resource rollout into Recreate, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDoesNotRequireOnlinePlanForInitialDeploy(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "ghcr.io/example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_demo",
		},
	}
	desired := current
	desired.Spec.Image = "ghcr.io/example/demo:v2"
	desired.Spec.Resources = &model.ResourceSpec{CPUMilliCores: 500}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("initial deploy has no live service that requires an online restart plan, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationDetectsStatelessRuntimeMigration(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Source:   &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: "ghcr.io/example/demo:v1"},
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_source",
		},
	}
	desired := current
	desired.Spec.RuntimeID = "runtime_target"
	op := model.Operation{Type: model.OperationTypeMigrate, DesiredSpec: &desired.Spec}

	testkit.Require(t, managedMigrateOperationIsStatelessRuntimeOnly(op, current, desired), "stateless managed runtime migration should satisfy the online-plan predicate")
}

func TestRolloutIntentForManagedOperationIgnoresBuildpacksLauncherWrapper(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Source: &model.AppSource{
			Type:          model.AppSourceTypeUpload,
			BuildStrategy: model.AppBuildStrategyBuildpacks,
		},
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Command:   []string{"sh", "-lc", "python app.py"},
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_source",
		},
	}
	desired := current
	desired.Spec.RuntimeID = "runtime_target"
	desired.Spec.Command = []string{"/cnb/lifecycle/launcher"}
	desired.Spec.Args = []string{"sh", "-lc", "python app.py"}
	op := model.Operation{Type: model.OperationTypeMigrate, DesiredSpec: &desired.Spec}

	testkit.Require(t, managedMigrateOperationIsStatelessRuntimeOnly(op, current, desired), "buildpacks launcher wrapper must not invalidate a stateless runtime migration")
}

func TestRolloutIntentForManagedOperationDetectsBuildpacksImageUpdateWithLauncherWrapper(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Source: &model.AppSource{
			Type:          model.AppSourceTypeUpload,
			BuildStrategy: model.AppBuildStrategyBuildpacks,
		},
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Command:   []string{"sh", "-lc", "python app.py"},
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_source",
		},
	}
	desired := current
	desired.Spec.Image = "registry.example/demo:v2"
	desired.Spec.Command = []string{"/cnb/lifecycle/launcher"}
	desired.Spec.Args = []string{"sh", "-lc", "python app.py"}
	op := model.Operation{Type: model.OperationTypeDeploy, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected buildpacks image update intent, got %q", got)
	}
}

func TestRolloutIntentForManagedImageRebuildAllowsStatelessRuntimeHandoff(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_source",
		},
	}
	desired := current
	desired.Spec.Image = "registry.example/demo:v2"
	desired.Spec.RuntimeID = "runtime_target"
	op := model.Operation{
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByImageRebuild,
		DesiredSpec:     &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != model.AppRolloutIntentOnlineImageUpdate {
		t.Fatalf("expected online image rollout intent for stateless rebuild handoff, got %q", got)
	}
}

func TestRolloutIntentForManagedImageRebuildRejectsStatefulRuntimeHandoff(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_source",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:   model.AppPersistentStorageModeMovableRWO,
				Mounts: []model.AppPersistentStorageMount{{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data"}},
			},
		},
	}
	desired := current
	desired.Spec.Image = "registry.example/demo:v2"
	desired.Spec.RuntimeID = "runtime_target"
	op := model.Operation{
		Type:            model.OperationTypeDeploy,
		RequestedByType: model.ActorTypeSystem,
		RequestedByID:   model.OperationRequestedByImageRebuild,
		DesiredSpec:     &desired.Spec,
	}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("expected no online rollout intent for stateful rebuild handoff, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsStatefulRuntimeMigration(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_source",
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode:             model.AppPersistentStorageModeMovableRWO,
				StorageClassName: model.AppStorageClassFugueLocalRWO,
				Mounts: []model.AppPersistentStorageMount{{
					Kind: model.AppPersistentStorageMountKindDirectory,
					Path: "/data",
				}},
			},
		},
	}
	desired := current
	desired.Spec.RuntimeID = "runtime_target"
	op := model.Operation{Type: model.OperationTypeMigrate, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("stateful runtime migration must not claim stateless online plan, got %q", got)
	}
}

func TestRolloutIntentForManagedOperationRejectsRuntimeMigrationWithConfigDrift(t *testing.T) {
	current := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Spec: model.AppSpec{
			Image:     "registry.example/demo:v1",
			Env:       map[string]string{"MODE": "old"},
			Ports:     []int{8080},
			Replicas:  1,
			RuntimeID: "runtime_source",
		},
	}
	desired := current
	desired.Spec.RuntimeID = "runtime_target"
	desired.Spec.Env = map[string]string{"MODE": "new"}
	op := model.Operation{Type: model.OperationTypeMigrate, DesiredSpec: &desired.Spec}

	if got := rolloutIntentForManagedOperation(op, current, desired); got != "" {
		t.Fatalf("runtime migration with config drift must fail closed, got %q", got)
	}
}

func TestMixedOnlineUpdateIgnoresRightSizingPolicy(t *testing.T) {
	current := model.App{ID: "app_test", TenantID: "tenant_test", Status: model.AppStatus{CurrentReplicas: 1}, Spec: model.AppSpec{Image: "registry.example/app:v1", Ports: []int{8080}, Replicas: 1, RuntimeID: "runtime_test", Resources: &model.ResourceSpec{MemoryMebibytes: 128}, RightSizing: &model.AppRightSizingSpec{Mode: model.AppRightSizingModeAuto}}}
	for _, scenario := range []string{"mixed", "runtime", "ports", "storage"} {
		t.Run(scenario, func(t *testing.T) {
			desired := current
			desired.Spec.Image = "registry.example/app:v2"
			desired.Spec.RestartToken = "next"
			desired.Spec.Resources = &model.ResourceSpec{MemoryMebibytes: 512}
			desired.Spec.RightSizing = &model.AppRightSizingSpec{Mode: model.AppRightSizingModeRecommend}
			switch scenario {
			case "runtime":
				desired.Spec.RuntimeID = "other"
			case "ports":
				desired.Spec.Ports = []int{9090}
			case "storage":
				desired.Spec.PersistentStorage = &model.AppPersistentStorageSpec{Mode: model.AppPersistentStorageModeMovableRWO}
			}
			want := ""
			if scenario == "mixed" {
				want = model.AppRolloutIntentOnlineRestart
			}
			if got := rolloutIntentForManagedDesiredState(current, desired); got != want {
				t.Fatalf("intent=%q want=%q", got, want)
			}
		})
	}
}
