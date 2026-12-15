package controller

import (
	"path"
	"reflect"
	"slices"
	"strings"

	"fugue/internal/model"
)

// Both planning and recovery compare the user command, not the Buildpacks
// launcher, and ignore only environment injected by the platform.
func rolloutWorkloadSpec(app model.App) model.AppSpec {
	spec, _ := model.StripFugueInjectedAppEnvFromSpec(app.Spec)
	return normalizeBuildpacksLaunchOverrideSpec(app, spec)
}

func deploymentWorkloadSpec(app model.App) model.AppSpec {
	spec := rolloutWorkloadSpec(app)
	// A new template consumes these markers. Resources still contains the
	// effective, authorized CPU and memory requests and limits.
	spec.CPURequestTemplateMilliCores = nil
	spec.MemoryRequestTemplateMebibytes = nil
	spec.MemoryLimitTemplateMebibytes = nil
	return spec
}

func sameRolloutSources(current, desired model.App) bool {
	return reflect.DeepEqual(model.AppOriginSource(current), model.AppOriginSource(desired)) &&
		reflect.DeepEqual(model.AppBuildSource(current), model.AppBuildSource(desired))
}

func rolloutIntentForManagedOperation(op model.Operation, currentApp, desiredApp model.App) string {
	if op.Type != model.OperationTypeDeploy || op.DesiredSpec == nil || model.OnlineRolloutPlacement(desiredApp.Spec) == model.NoStorageOverlap {
		return ""
	}
	currentApp.Spec = deploymentWorkloadSpec(currentApp)
	desiredApp.Spec = deploymentWorkloadSpec(desiredApp)
	current, desired := currentApp.Spec, desiredApp.Spec
	sameSource := sameRolloutSources(currentApp, desiredApp)
	if sameSource && managedAppConfigOrRestartChanged(current, desired) {
		if token := strings.TrimSpace(desired.RestartToken); token != "" && token != strings.TrimSpace(current.RestartToken) && reflect.DeepEqual(comparableRestartSpec(current), comparableRestartSpec(desired)) {
			return model.AppRolloutIntentOnlineRestart
		}
		if reflect.DeepEqual(comparableConfigFileUpdateSpec(current), comparableConfigFileUpdateSpec(desired)) {
			return model.AppRolloutIntentOnlineConfigUpdate
		}
	}
	imageChanged := strings.TrimSpace(current.Image) != strings.TrimSpace(desired.Image) || !sameSource
	if imageChanged && strings.TrimSpace(desired.Image) != "" && imageUpdatePreservesWorkload(op, current, desired) {
		return model.AppRolloutIntentOnlineImageUpdate
	}
	if sameSource {
		environmentChanged := !reflect.DeepEqual(current.Env, desired.Env) || !reflect.DeepEqual(current.GeneratedEnv, desired.GeneratedEnv)
		if environmentChanged && reflect.DeepEqual(comparableEnvironmentOnlySpec(current), comparableEnvironmentOnlySpec(desired)) {
			return model.AppRolloutIntentOnlineEnvironmentUpdate
		}
		if projectMovedWithinTenant(currentApp, desiredApp) && reflect.DeepEqual(comparableOnlineRestartSnapshotSpec(current), comparableOnlineRestartSnapshotSpec(desired)) {
			return model.AppRolloutIntentOnlineEnvironmentUpdate
		}
		if !reflect.DeepEqual(current.Resources, desired.Resources) && reflect.DeepEqual(comparableResourceOnlySpec(current), comparableResourceOnlySpec(desired)) {
			return model.AppRolloutIntentOnlineResourceUpdate
		}
		if current.TerminationGracePeriodSeconds != desired.TerminationGracePeriodSeconds && reflect.DeepEqual(comparableLifecycleOnlySpec(current), comparableLifecycleOnlySpec(desired)) {
			return model.AppRolloutIntentOnlineLifecycleUpdate
		}
	}
	if managedDeployOperationIsZeroDowntimeRestart(currentApp, desiredApp) {
		return model.AppRolloutIntentOnlineRestart
	}
	return ""
}

func projectMovedWithinTenant(current, desired model.App) bool {
	tenant := strings.TrimSpace(current.TenantID)
	from, to := strings.TrimSpace(current.ProjectID), strings.TrimSpace(desired.ProjectID)
	return tenant != "" && tenant == strings.TrimSpace(desired.TenantID) && from != "" && to != "" && from != to
}

func statelessRuntimeMove(current, desired model.AppSpec) bool {
	from, to := strings.TrimSpace(current.RuntimeID), strings.TrimSpace(desired.RuntimeID)
	if from == "" || to == "" || from == to {
		return false
	}
	for _, spec := range []*model.AppSpec{&current, &desired} {
		if spec.Workspace != nil || spec.PersistentStorage != nil || spec.VolumeReplication != nil || spec.Postgres != nil || spec.Data != nil {
			return false
		}
	}
	return true
}

func managedMigrateOperationIsStatelessRuntimeOnly(op model.Operation, currentApp, desiredApp model.App) bool {
	if op.Type != model.OperationTypeMigrate || op.DesiredSpec == nil || !statelessRuntimeMove(currentApp.Spec, desiredApp.Spec) {
		return false
	}
	current, desired := rolloutWorkloadSpec(currentApp), rolloutWorkloadSpec(desiredApp)
	current.RuntimeID, desired.RuntimeID = "", ""
	return sameRolloutSources(currentApp, desiredApp) && reflect.DeepEqual(comparableOnlineRestartSnapshotSpec(current), comparableOnlineRestartSnapshotSpec(desired))
}

// appWithResolvedLaunchOverride may rewrite a buildpacks command to the
// lifecycle launcher before migration preflight. That wrapper is execution
// plumbing, not a user-visible workload change; compare the underlying argv
// so a stateless runtime move still receives its validated online plan.
func normalizeBuildpacksLaunchOverrideSpec(app model.App, spec model.AppSpec) model.AppSpec {
	if !appHasBuildpacksSource(app) || len(spec.Command) != 1 || len(spec.Args) == 0 {
		return spec
	}
	launcher := path.Clean(strings.TrimSpace(spec.Command[0]))
	if launcher == "." || launcher == "/" || path.Base(launcher) != "launcher" || path.Base(path.Dir(launcher)) != "lifecycle" {
		return spec
	}
	spec.Command = append([]string(nil), spec.Args...)
	spec.Args = nil
	return spec
}

func rolloutIntentForManagedDesiredState(currentApp, desiredApp model.App) string {
	return rolloutIntentForManagedOperation(model.Operation{
		Type:        model.OperationTypeDeploy,
		DesiredSpec: &desiredApp.Spec,
	}, currentApp, desiredApp)
}

func managedAppConfigOrRestartChanged(currentSpec, desiredSpec model.AppSpec) bool {
	if strings.TrimSpace(currentSpec.RestartToken) != strings.TrimSpace(desiredSpec.RestartToken) {
		return true
	}
	if !reflect.DeepEqual(appFilesContentOnly(currentSpec.Files), appFilesContentOnly(desiredSpec.Files)) {
		return true
	}
	return !reflect.DeepEqual(persistentStorageSeedContentOnly(currentSpec.PersistentStorage), persistentStorageSeedContentOnly(desiredSpec.PersistentStorage))
}

func appFilesContentOnly(files []model.AppFile) []string {
	if len(files) == 0 {
		return nil
	}
	out := make([]string, len(files))
	for i, file := range files {
		out[i] = file.Content
	}
	return out
}

func persistentStorageSeedContentOnly(spec *model.AppPersistentStorageSpec) []string {
	if spec == nil || len(spec.Mounts) == 0 {
		return nil
	}
	out := make([]string, len(spec.Mounts))
	for i, mount := range spec.Mounts {
		out[i] = mount.SeedContent
	}
	return out
}

func comparableConfigFileUpdateSpec(spec model.AppSpec) model.AppSpec {
	normalized, _ := model.StripFugueInjectedAppEnvFromSpec(spec)
	normalized.RestartToken = ""
	normalized.RolloutIntent = ""
	// Comparisons must not clear content in the serving or desired snapshot.
	normalized.Files = slices.Clone(normalized.Files)
	for i := range normalized.Files {
		normalized.Files[i].Content = ""
	}
	if normalized.PersistentStorage != nil && len(normalized.PersistentStorage.Mounts) > 0 {
		persistent := *normalized.PersistentStorage
		persistent.Mounts = append([]model.AppPersistentStorageMount(nil), normalized.PersistentStorage.Mounts...)
		for i := range persistent.Mounts {
			persistent.Mounts[i].SeedContent = ""
		}
		normalized.PersistentStorage = &persistent
	}
	model.ApplyAppSpecDefaults(&normalized)
	return normalized
}

func comparableRestartSpec(spec model.AppSpec) model.AppSpec {
	normalized, _ := model.StripFugueInjectedAppEnvFromSpec(spec)
	normalized.RestartToken = ""
	normalized.RolloutIntent = ""
	model.ApplyAppSpecDefaults(&normalized)
	return normalized
}

func imageUpdatePreservesWorkload(op model.Operation, current, desired model.AppSpec) bool {
	left, right := comparableImageOnlySpec(current), comparableImageOnlySpec(desired)
	// Only a controller-owned rebuild may carry a stateless migration target.
	if op.RequestedByType == model.ActorTypeSystem && op.RequestedByID == model.OperationRequestedByImageRebuild && statelessRuntimeMove(current, desired) {
		left.RuntimeID, right.RuntimeID = "", ""
	}
	return reflect.DeepEqual(left, right)
}

func comparableImageOnlySpec(spec model.AppSpec) model.AppSpec {
	normalized, _ := model.StripFugueInjectedAppEnvFromSpec(spec)
	normalized.Image = ""
	normalized.RestartToken = ""
	normalized.RolloutIntent = ""
	model.ApplyAppSpecDefaults(&normalized)
	return normalized
}

func comparableEnvironmentOnlySpec(spec model.AppSpec) model.AppSpec {
	normalized, _ := model.StripFugueInjectedAppEnvFromSpec(spec)
	normalized.Env = nil
	normalized.GeneratedEnv = nil
	normalized.RestartToken = ""
	normalized.RolloutIntent = ""
	model.ApplyAppSpecDefaults(&normalized)
	return normalized
}

func comparableResourceOnlySpec(spec model.AppSpec) model.AppSpec {
	normalized, _ := model.StripFugueInjectedAppEnvFromSpec(spec)
	normalized.RolloutIntent = ""
	model.ApplyAppSpecDefaults(&normalized)
	normalized.Resources = nil
	// Right-sizing is control-plane policy, not part of the pod template. A
	// resource recommendation can be recorded in the same desired-spec
	// snapshot as a CPU/memory change; retaining it here would misclassify that
	// otherwise-online resource rollout as an unclassified restart and let the
	// durable-storage fallback choose Recreate.
	normalized.RightSizing = nil
	if normalized.Postgres != nil {
		postgres := *normalized.Postgres
		postgres.Resources = nil
		normalized.Postgres = &postgres
	}
	return normalized
}

func comparableLifecycleOnlySpec(spec model.AppSpec) model.AppSpec {
	normalized, _ := model.StripFugueInjectedAppEnvFromSpec(spec)
	normalized.RolloutIntent = ""
	normalized.TerminationGracePeriodSeconds = 0
	model.ApplyAppSpecDefaults(&normalized)
	return normalized
}

func managedDeployOperationIsZeroDowntimeRestart(currentApp, desiredApp model.App) bool {
	if !managedAppRolloutRequiresZeroDowntime(currentApp, desiredApp) {
		return false
	}
	currentSpec := comparableOnlineRestartSnapshotSpec(currentApp.Spec)
	desiredSpec := comparableOnlineRestartSnapshotSpec(desiredApp.Spec)
	if !zeroDowntimeRestartInputsDiffer(currentSpec, desiredSpec) {
		return false
	}
	return reflect.DeepEqual(
		comparableZeroDowntimeRestartSpec(currentApp.Spec),
		comparableZeroDowntimeRestartSpec(desiredApp.Spec),
	)
}

func managedAppRolloutRequiresZeroDowntime(currentApp, desiredApp model.App) bool {
	if model.AppZeroDowntimeEnabled(currentApp.Spec) || model.AppZeroDowntimeEnabled(desiredApp.Spec) {
		return true
	}
	return managedAppHasLiveServiceToProtect(currentApp) || managedAppHasLiveServiceToProtect(desiredApp)
}

func zeroDowntimeRestartInputsDiffer(currentSpec, desiredSpec model.AppSpec) bool {
	if !reflect.DeepEqual(currentSpec.Image, desiredSpec.Image) ||
		!reflect.DeepEqual(currentSpec.Command, desiredSpec.Command) ||
		!reflect.DeepEqual(currentSpec.Args, desiredSpec.Args) ||
		!reflect.DeepEqual(currentSpec.ComposeRuntime, desiredSpec.ComposeRuntime) ||
		!reflect.DeepEqual(currentSpec.Env, desiredSpec.Env) ||
		!reflect.DeepEqual(currentSpec.GeneratedEnv, desiredSpec.GeneratedEnv) ||
		!reflect.DeepEqual(currentSpec.SSH, desiredSpec.SSH) ||
		!reflect.DeepEqual(currentSpec.Resources, desiredSpec.Resources) ||
		strings.TrimSpace(currentSpec.WorkloadClass) != strings.TrimSpace(desiredSpec.WorkloadClass) ||
		currentSpec.TerminationGracePeriodSeconds != desiredSpec.TerminationGracePeriodSeconds ||
		strings.TrimSpace(currentSpec.RestartToken) != strings.TrimSpace(desiredSpec.RestartToken) ||
		model.AppZeroDowntimeEnabled(currentSpec) != model.AppZeroDowntimeEnabled(desiredSpec) {
		return true
	}
	if !reflect.DeepEqual(appFilesContentOnly(currentSpec.Files), appFilesContentOnly(desiredSpec.Files)) {
		return true
	}
	return !reflect.DeepEqual(
		persistentStorageSeedContentOnly(currentSpec.PersistentStorage),
		persistentStorageSeedContentOnly(desiredSpec.PersistentStorage),
	)
}

func comparableZeroDowntimeRestartSpec(spec model.AppSpec) model.AppSpec {
	normalized, _ := model.StripFugueInjectedAppEnvFromSpec(spec)
	normalized.Image = ""
	normalized.Command = nil
	normalized.Args = nil
	normalized.ComposeRuntime = nil
	normalized.Env = nil
	normalized.GeneratedEnv = nil
	normalized.SSH = nil
	normalized.Resources = nil
	// Right-sizing policy does not change the workload topology. It must not
	// invalidate an online plan when image and resources converge together.
	normalized.RightSizing = nil
	normalized.WorkloadClass = ""
	normalized.Continuity = nil
	normalized.TerminationGracePeriodSeconds = 0
	normalized.RestartToken = ""
	normalized.RolloutIntent = ""
	normalized.Files = slices.Clone(normalized.Files)
	for i := range normalized.Files {
		normalized.Files[i].Content = ""
	}
	if normalized.PersistentStorage != nil && len(normalized.PersistentStorage.Mounts) > 0 {
		persistent := *normalized.PersistentStorage
		persistent.Mounts = append([]model.AppPersistentStorageMount(nil), normalized.PersistentStorage.Mounts...)
		for i := range persistent.Mounts {
			persistent.Mounts[i].SeedContent = ""
		}
		normalized.PersistentStorage = &persistent
	}
	model.ApplyAppSpecDefaults(&normalized)
	return normalized
}
