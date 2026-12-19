package store

import (
	"fmt"
	"reflect"
	"strings"

	"fugue/internal/model"
	"fugue/internal/storagecapacity"
)

func validateWorkspaceSpecForRuntime(spec model.AppSpec, runtimeType string) error {
	if err := validateWorkspaceSpec(spec); err != nil {
		return err
	}
	if spec.Workspace == nil && spec.PersistentStorage == nil {
		return nil
	}
	if !model.RuntimeSupportsPersistentWorkspace(runtimeType) {
		return ErrInvalidInput
	}
	if model.AppUsesExclusiveStorageWriter(spec) &&
		runtimeType != model.RuntimeTypeManagedShared && runtimeType != model.RuntimeTypeManagedOwned {
		return fmt.Errorf("%w: exclusive persistent storage requires a managed runtime", ErrInvalidInput)
	}
	return nil
}

func validateWorkspaceSpec(spec model.AppSpec) error {
	if spec.Workspace != nil && spec.PersistentStorage != nil {
		return ErrInvalidInput
	}
	var err error
	switch {
	case spec.Workspace != nil:
		err = validateLegacyWorkspaceSpec(spec)
	case spec.PersistentStorage != nil:
		err = validatePersistentStorageSpec(spec)
	}
	if err != nil {
		return err
	}
	return validateVolumeReplicationSpec(spec)
}

func validateLegacyWorkspaceSpec(spec model.AppSpec) error {
	if storagecapacity.ManagedClass(strings.TrimSpace(spec.Workspace.StorageClassName)) {
		return storagecapacity.Unsupported("managed classes require an independent persistent storage contract")
	}
	if spec.Replicas > 1 {
		return ErrInvalidInput
	}

	mountPath, err := model.NormalizeAppWorkspaceMountPath(spec.Workspace.MountPath)
	if err != nil {
		return ErrInvalidInput
	}
	if _, err := model.NormalizeAppWorkspaceStoragePath(spec.Workspace.StoragePath); err != nil {
		return ErrInvalidInput
	}

	internalPath := model.AppWorkspaceInternalPath(mountPath)
	for _, file := range spec.Files {
		filePath := strings.TrimSpace(file.Path)
		if filePath == "" {
			continue
		}
		if model.PathWithinBase(mountPath, filePath) || model.PathWithinBase(internalPath, filePath) {
			return ErrInvalidInput
		}
	}
	return nil
}

func validatePersistentStorageSpec(spec model.AppSpec) error {
	if spec.PersistentStorage == nil {
		return nil
	}
	if spec.Replicas > 1 {
		return ErrInvalidInput
	}
	mode, err := model.NormalizeAppPersistentStorageMode(spec.PersistentStorage.Mode)
	if err != nil {
		return ErrInvalidInput
	}
	if mode == model.AppPersistentStorageModeMovableRWO && strings.TrimSpace(spec.PersistentStorage.StorageClassName) == "" {
		return ErrInvalidInput
	}
	if _, err := model.NormalizeAppPersistentStoragePath(spec.PersistentStorage.StoragePath); err != nil {
		return ErrInvalidInput
	}
	if _, err := model.NormalizeAppPersistentStorageSharedSubPath(spec.PersistentStorage.SharedSubPath); err != nil {
		return ErrInvalidInput
	}
	if len(spec.PersistentStorage.Mounts) == 0 {
		return ErrInvalidInput
	}

	normalizedMounts := make([]model.AppPersistentStorageMount, 0, len(spec.PersistentStorage.Mounts))
	for _, mount := range spec.PersistentStorage.Mounts {
		kind, err := model.NormalizeAppPersistentStorageMountKind(mount.Kind)
		if err != nil {
			return ErrInvalidInput
		}
		pathValue, err := model.NormalizeAppPersistentStorageMountPath(kind, mount.Path)
		if err != nil {
			return ErrInvalidInput
		}
		if mount.Mode < 0 || mount.Mode > 0o777 {
			return ErrInvalidInput
		}

		normalized := mount
		normalized.Kind = kind
		normalized.Path = pathValue
		for _, existing := range normalizedMounts {
			if model.AppPersistentStorageMountPathConflict(existing, normalized) {
				return ErrInvalidInput
			}
		}
		normalizedMounts = append(normalizedMounts, normalized)
	}

	for _, file := range spec.Files {
		filePath := strings.TrimSpace(file.Path)
		if filePath == "" {
			continue
		}
		for _, mount := range normalizedMounts {
			if persistentStorageMountContainsPath(mount, filePath) {
				return ErrInvalidInput
			}
		}
	}
	return nil
}

func hasMigrationBlockingPersistentWorkspace(app model.App) bool {
	return appSpecHasMigrationBlockingPersistentWorkspace(app.Spec)
}

func appSpecHasMigrationBlockingPersistentWorkspace(spec model.AppSpec) bool {
	if spec.Workspace != nil {
		return true
	}
	return spec.PersistentStorage != nil && !model.AppPersistentStorageSpecIsMigratable(spec.PersistentStorage)
}

// A stopped dedicated PVC can cross runtimes only through the guarded
// movable-RWO copy path. Require an otherwise identical volume declaration so
// migration cannot silently drop mounts, shrink storage, or replace a claim.
func PermitsStoppedDedicatedPVCMigration(app model.App, desired *model.AppSpec) bool {
	if desired == nil || app.Spec.Workspace != nil || desired.Workspace != nil ||
		app.Spec.Replicas != 0 || app.Status.CurrentReplicas != 0 || desired.Replicas != 0 ||
		app.Spec.PersistentStorage == nil || desired.PersistentStorage == nil {
		return false
	}
	sourceMode, err := model.NormalizeAppPersistentStorageMode(app.Spec.PersistentStorage.Mode)
	if err != nil || sourceMode != model.AppPersistentStorageModeDedicatedPVC ||
		!model.AppPersistentStorageSpecUsesMovableRWO(desired.PersistentStorage) {
		return false
	}
	source := *app.Spec.PersistentStorage
	target := *desired.PersistentStorage
	if strings.TrimSpace(source.StorageClassName) == "" || strings.TrimSpace(target.StorageClassName) == "" {
		return false
	}
	source.Mode = model.AppPersistentStorageModeMovableRWO
	source.StorageClassName = target.StorageClassName
	return reflect.DeepEqual(source, target)
}

func validateVolumeReplicationSpec(spec model.AppSpec) error {
	if spec.VolumeReplication != nil {
		mode, err := model.NormalizeAppVolumeReplicationMode(spec.VolumeReplication.Mode)
		if err != nil {
			return ErrInvalidInput
		}
		if mode != model.AppVolumeReplicationModeDisabled && !model.AppSpecHasReplicableVolume(spec) {
			return ErrInvalidInput
		}
		if mode == model.AppVolumeReplicationModeManual && strings.TrimSpace(spec.VolumeReplication.Schedule) != "" {
			return ErrInvalidInput
		}
	}
	if model.AppSpecHasReplicableVolume(spec) && spec.Failover != nil && !model.AppSpecVolumeReplicationEnabled(spec) {
		return ErrInvalidInput
	}
	return nil
}

func validateFailoverVolumeReplication(app model.App) error {
	if model.AppSpecHasReplicableVolume(app.Spec) && !model.AppSpecVolumeReplicationEnabled(app.Spec) {
		return ErrInvalidInput
	}
	return nil
}

func persistentStorageMountContainsPath(mount model.AppPersistentStorageMount, targetPath string) bool {
	targetPath = strings.TrimSpace(targetPath)
	if targetPath == "" {
		return false
	}
	switch strings.TrimSpace(strings.ToLower(mount.Kind)) {
	case model.AppPersistentStorageMountKindFile:
		return mount.Path == targetPath
	case model.AppPersistentStorageMountKindDirectory:
		return model.PathWithinBase(mount.Path, targetPath)
	default:
		return false
	}
}
