package model

import "testing"
import "fugue/internal/testkit"

func TestRWOStorageClassSameNodeOnlineMountCapability(t *testing.T) {
	t.Parallel()

	testkit.Require(t, AppRWOStorageClassSupportsSameNodeOnlineMount(AppStorageClassFugueLocalRWO), "expected fugue-local-rwo to support same-node online mount")
	testkit.Require(t, AppRWOStorageClassSupportsSameNodeOnlineMount(AppStorageClassFugueLonghornRWO), "expected filesystem Longhorn RWO to support same-node online mount")
	testkit.Require(t, !AppRWOStorageClassSupportsSameNodeOnlineMount(AppStorageClassFugueWorkspaceRWO), "expected fugue-workspace-rwo not to support same-node online mount")
	testkit.Require(t, !AppRWOStorageClassSupportsSameNodeOnlineMount("fast-rwo"), "expected unknown RWO storage class not to advertise same-node online mount support")
}

func TestPersistentStorageSpecSupportsSameNodeOnlineRollout(t *testing.T) {
	t.Parallel()

	spec := &AppPersistentStorageSpec{
		Mode:             AppPersistentStorageModeMovableRWO,
		StorageClassName: AppStorageClassFugueLocalRWO,
		Mounts:           []AppPersistentStorageMount{{Kind: AppPersistentStorageMountKindDirectory, Path: "/workspace"}},
	}
	testkit.Require(t, AppPersistentStorageSpecSupportsSameNodeOnlineRollout(spec), "expected fugue-local-rwo movable RWO storage to support same-node online rollout")
	longhorn := *spec
	longhorn.StorageClassName = AppStorageClassFugueLonghornRWO
	testkit.Require(t, AppPersistentStorageSpecSupportsSameNodeOnlineRollout(&longhorn), "expected Longhorn RWO to request validated same-node online rollout")

	unsupported := *spec
	unsupported.StorageClassName = AppStorageClassFugueWorkspaceRWO
	testkit.Require(t, !AppPersistentStorageSpecSupportsSameNodeOnlineRollout(&unsupported), "expected fugue-workspace-rwo movable RWO storage not to support same-node online rollout")

	shared := *spec
	shared.Mode = AppPersistentStorageModeSharedProjectRWX
	testkit.Require(t, !AppPersistentStorageSpecSupportsSameNodeOnlineRollout(&shared), "shared RWX storage should not request same-node pinning")
}

func TestStorageEventIndicatesSameNodeOnlineMountUnsupported(t *testing.T) {
	t.Parallel()

	message := "MountVolume.SetUp failed: verifyMount: device already mounted at /var/lib/kubelet/pods/demo"
	testkit.Require(t, StorageEventIndicatesSameNodeOnlineMountUnsupported(message), "expected verifyMount device already mounted message to be classified")
	testkit.Require(t, !StorageEventIndicatesSameNodeOnlineMountUnsupported("Unable to attach or mount volumes: timed out waiting for the condition"), "expected generic mount timeout not to be classified as same-node online mount unsupported")
}
