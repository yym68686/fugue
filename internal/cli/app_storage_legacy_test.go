package cli

import (
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestAppStorageForMutationRejectsLegacyWorkspace(t *testing.T) {
	t.Parallel()

	storage, err := appStorageForMutation(model.AppSpec{
		Workspace: &model.AppWorkspaceSpec{
			MountPath:   "/workspace",
			StorageSize: "10Gi",
		},
	})
	testkit.Requiref(t, !(err == nil || !strings.Contains(err.Error(), "migrate the app to persistent_storage")), "expected explicit legacy workspace rejection, got storage=%+v err=%v", storage, err)
	testkit.Requiref(t, storage == nil, "legacy workspace must not be converted by the CLI, got %+v", storage)
}

func TestAppStorageViewUsesOnlyCanonicalPersistentStorage(t *testing.T) {
	t.Parallel()

	legacy := appStorageViewFromSpec(model.App{
		ID: "app_legacy",
		Spec: model.AppSpec{
			Workspace: &model.AppWorkspaceSpec{MountPath: "/workspace"},
		},
	})
	testkit.Requiref(t, !(legacy.Enabled || legacy.StorageMode != "disabled" || legacy.PersistentStorage != nil || len(legacy.Mounts) != 0), "legacy workspace must not appear as canonical storage, got %+v", legacy)

	canonical := appStorageViewFromSpec(model.App{
		ID: "app_canonical",
		Spec: model.AppSpec{
			PersistentStorage: &model.AppPersistentStorageSpec{
				Mode: model.AppPersistentStorageModeMovableRWO,
				Mounts: []model.AppPersistentStorageMount{
					{Kind: model.AppPersistentStorageMountKindDirectory, Path: "/data", Mode: 0o755},
				},
			},
		},
	})
	testkit.Requiref(t, !(!canonical.Enabled || canonical.StorageMode != "persistent_storage" || canonical.PersistentStorage == nil || len(canonical.Mounts) != 1), "canonical persistent storage view is incomplete: %+v", canonical)
}
