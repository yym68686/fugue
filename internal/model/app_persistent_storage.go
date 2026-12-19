package model

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"strings"
)

const (
	appPersistentStorageMountRootDirName = "mounts"

	AppStorageClassFugueLocalRWO     = "fugue-local-rwo"
	AppStorageClassFugueWorkspaceRWO = "fugue-workspace-rwo"
	AppStorageClassFugueLonghornRWO  = "fugue-longhorn-rwo"

	AppStorageClassAccount = "fugue-account-ext4-v3"
	StorageScopeAccount    = "account"
	// Only a provisioning request for a directory. Never a limit or a billing unit.
	AccountMemberPVCSize               = "1Mi"
	AppStorageClassNodeElastic         = "fugue-elastic-ext4-v2"
	AppStorageClassNodeFull            = "fugue-reserved-lvm-v2"
	AppStorageClassReservedLVM         = "fugue-reserved-lvm-v1"
	AppStorageClassElasticExt4         = "fugue-elastic-ext4-v1"
	OperationTypeAppStorageCapacity    = "app_storage_capacity"
	AppStorageWriterPolicyExclusive    = "exclusive"
	AppStorageWriterPolicyAllowOverlap = "allow_overlap"
)

func (ps *AppPersistentStorageSpec) AccountStorage() bool {
	return ps != nil && ps.CapacityScope == StorageScopeAccount
}

// CapacityManaged means the binding, not a deploy or an import, owns storage changes.
func (ps *AppPersistentStorageSpec) CapacityManaged() bool {
	return ps != nil && (ps.StorageReservation != "" || ps.AccountStorage())
}
func (ps *AppPersistentStorageSpec) UsesProjectQuota() bool {
	return ps != nil && (ps.StorageReservation == "0" || ps.AccountStorage())
}

func (ps *AppPersistentStorageSpec) ValidateCapacityScope() error {
	if ps == nil {
		return nil
	}
	if ps.CapacityScope == "" {
		if ps.StorageClassName == AppStorageClassAccount {
			return fmt.Errorf("account class requires capacity_scope=account")
		}
		return nil
	}
	if !ps.AccountStorage() {
		return fmt.Errorf("unknown persistent_storage.capacity_scope")
	}
	if ps.StorageSize != "" || ps.StorageReservation != "" || ps.StoragePath != "" || ps.SharedSubPath != "" || ps.ResetToken != "" ||
		ps.StorageClassName != "" && ps.StorageClassName != AppStorageClassAccount || ps.WriterPolicy == AppStorageWriterPolicyAllowOverlap {
		return fmt.Errorf("account storage requires an independent single-writer mount without size, reservation or custom storage settings")
	}
	return nil
}

func NormalizeAppPersistentStorageMode(raw string) (string, error) {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case "", AppPersistentStorageModeDedicatedPVC:
		return AppPersistentStorageModeDedicatedPVC, nil
	case AppPersistentStorageModeMovableRWO:
		return AppPersistentStorageModeMovableRWO, nil
	default:
		return "", fmt.Errorf("persistent storage mode must be dedicated_pvc or movable_rwo")
	}
}

func AppPersistentStorageSpecUsesSharedProjectRWX(spec *AppPersistentStorageSpec) bool {
	if spec == nil {
		return false
	}
	return strings.TrimSpace(strings.ToLower(spec.Mode)) == AppPersistentStorageModeSharedProjectRWX
}

// A workload's delegated app creation does not grant access to an existing
// storage object. Without a separate storage grant, only the new app's own
// platform-named claim is permitted.
func AppPersistentStorageIsolatedForChildCreation(spec *AppPersistentStorageSpec) bool {
	if spec == nil {
		return true
	}
	_, err := NormalizeAppPersistentStorageMode(spec.Mode)
	return err == nil && !spec.AccountStorage() && spec.StorageClassName != AppStorageClassAccount && (spec.StorageReservation == "" || spec.StorageReservation == "0") && strings.TrimSpace(spec.StorageClassName) != AppStorageClassReservedLVM && strings.TrimSpace(spec.StorageClassName) != AppStorageClassNodeFull && strings.TrimSpace(spec.ClaimName) == "" &&
		strings.TrimSpace(spec.SharedSubPath) == "" && strings.TrimSpace(spec.StoragePath) == ""
}

func AppPersistentStorageSpecUsesMovableRWO(spec *AppPersistentStorageSpec) bool {
	if spec == nil {
		return false
	}
	mode, err := NormalizeAppPersistentStorageMode(spec.Mode)
	return err == nil && mode == AppPersistentStorageModeMovableRWO
}

func AppPersistentStorageSpecIsMigratable(spec *AppPersistentStorageSpec) bool {
	return !spec.AccountStorage() && (AppPersistentStorageSpecUsesSharedProjectRWX(spec) || AppPersistentStorageSpecUsesMovableRWO(spec))
}

func AppRWOStorageClassSupportsSameNodeOnlineMount(storageClassName string) bool {
	switch normalizeAppStorageClassName(storageClassName) {
	case AppStorageClassFugueLocalRWO, AppStorageClassFugueLonghornRWO:
		// Longhorn filesystem RWO volumes support multiple pods on one node.
		// The managed controller verifies the live CSI driver/PVC/PV before
		// writing a replacement workload; an external agent still fails closed.
		return true
	default:
		return false
	}
}

func AppWorkspaceSpecSupportsSameNodeOnlineRollout(spec *AppWorkspaceSpec) bool {
	if spec == nil {
		return false
	}
	return AppRWOStorageClassSupportsSameNodeOnlineMount(spec.StorageClassName)
}

func AppUsesExclusiveStorageWriter(spec AppSpec) bool {
	return spec.PersistentStorage != nil && spec.PersistentStorage.WriterPolicy == AppStorageWriterPolicyExclusive
}

// StorageOverlap describes the topology the declared volumes can support.
// It never authorizes capacity or substitutes for live attachment and fencing
// checks. In particular, a same-node mount cannot allow an extra replica.
type StorageOverlap uint8

const (
	NoStorageOverlap StorageOverlap = iota
	SameNodeStorageOverlap
	ConcurrentStorage
)

func AppStorageOverlap(spec AppSpec) StorageOverlap {
	if AppUsesExclusiveStorageWriter(spec) {
		return NoStorageOverlap
	}
	if spec.Workspace != nil {
		if AppWorkspaceSpecSupportsSameNodeOnlineRollout(spec.Workspace) {
			return SameNodeStorageOverlap
		}
		return NoStorageOverlap
	}
	if spec.PersistentStorage == nil || AppPersistentStorageSpecUsesSharedProjectRWX(spec.PersistentStorage) {
		return ConcurrentStorage
	}
	if AppPersistentStorageSpecSupportsSameNodeOnlineRollout(spec.PersistentStorage) {
		return SameNodeStorageOverlap
	}
	return NoStorageOverlap
}

// OnlineRolloutPlacement applies only to a running service. An explicit
// rollout intent is checked separately when validating a concrete operation.
func OnlineRolloutPlacement(spec AppSpec) StorageOverlap {
	if !AppZeroDowntimeRequired(spec) {
		return NoStorageOverlap
	}
	return AppStorageOverlap(spec)
}

func AppHasOnlineRolloutIntent(spec AppSpec) bool {
	return IsOnlineRolloutIntent(spec.RolloutIntent) && OnlineRolloutPlacement(spec) != NoStorageOverlap
}

func AppRolloutNeedsCurrentNode(spec AppSpec) bool {
	return IsOnlineRolloutIntent(spec.RolloutIntent) && OnlineRolloutPlacement(spec) == SameNodeStorageOverlap
}

// AppAutomaticResizeRequiresInPlace prevents unscheduled Pod replacement when
// the mounted storage has no explicit, supported overlap policy.
func AppAutomaticResizeRequiresInPlace(spec AppSpec) bool {
	if spec.Replicas <= 0 {
		return false
	}
	if spec.Workspace != nil {
		return true
	}
	storage := spec.PersistentStorage
	if storage == nil || AppPersistentStorageSpecUsesSharedProjectRWX(storage) {
		return false
	}
	return storage.WriterPolicy != AppStorageWriterPolicyAllowOverlap || !AppPersistentStorageSpecSupportsSameNodeOnlineRollout(storage)
}

// PreserveAppStorageWriterPolicy keeps committed intent when reconstructing
// an application spec from a historical or observed snapshot.
func PreserveAppStorageWriterPolicy(snapshot *AppSpec, stored AppSpec) {
	// Recovered release snapshots have no authority to replace an enrolled
	// generation, resurrect a retired claim or undo the verified capacity.
	if stored.PersistentStorage.CapacityManaged() {
		snapshot.PersistentStorage = stored.DeepCopy().PersistentStorage
		snapshot.Workspace = nil
		return
	}
	if snapshot.PersistentStorage != nil && stored.PersistentStorage != nil {
		snapshot.PersistentStorage.WriterPolicy = stored.PersistentStorage.WriterPolicy
	}
}

func ValidateAppStorageWriterPolicy(spec AppSpec) error {
	storage := spec.PersistentStorage
	if err := storage.ValidateCapacityScope(); err != nil {
		return err
	}
	if storage == nil || storage.WriterPolicy == "" || storage.WriterPolicy == AppStorageWriterPolicyAllowOverlap {
		return nil
	}
	if !AppUsesExclusiveStorageWriter(spec) {
		return fmt.Errorf("persistent_storage.writer_policy must be exclusive or allow_overlap")
	}
	if _, err := NormalizeAppPersistentStorageMode(storage.Mode); err != nil || len(storage.Mounts) == 0 || spec.Workspace != nil {
		return fmt.Errorf("exclusive persistent storage requires a dedicated PVC with at least one mount")
	}
	if spec.Replicas > 1 {
		return fmt.Errorf("exclusive persistent storage supports at most one replica")
	}
	if AppZeroDowntimeEnabled(spec) {
		return fmt.Errorf("exclusive persistent storage cannot use a zero-downtime rollout policy")
	}
	if spec.NodeLoss != nil && spec.NodeLoss.Mode != AppNodeLossWait {
		return fmt.Errorf("exclusive persistent storage requires node_loss.mode=wait")
	}
	return nil
}

func AppPersistentStorageSpecSupportsSameNodeOnlineRollout(spec *AppPersistentStorageSpec) bool {
	if spec == nil || len(spec.Mounts) == 0 || spec.WriterPolicy == AppStorageWriterPolicyExclusive {
		return false
	}
	if AppPersistentStorageSpecUsesSharedProjectRWX(spec) {
		return false
	}
	if _, err := NormalizeAppPersistentStorageMode(spec.Mode); err != nil {
		return false
	}
	return AppRWOStorageClassSupportsSameNodeOnlineMount(spec.StorageClassName)
}

func AppStorageClassSameNodeOnlineMountUnsupportedSummary(storageClassName string) string {
	storageClassName = strings.TrimSpace(storageClassName)
	if storageClassName == "" {
		return "storage class does not advertise same-node online dual mount support"
	}
	return fmt.Sprintf("storage class %s does not support same-node online dual mount", storageClassName)
}

func StorageEventIndicatesSameNodeOnlineMountUnsupported(message string) bool {
	normalized := strings.ToLower(strings.TrimSpace(message))
	return strings.Contains(normalized, "verifymount") &&
		strings.Contains(normalized, "device already mounted")
}

func normalizeAppStorageClassName(storageClassName string) string {
	return strings.TrimSpace(strings.ToLower(storageClassName))
}

func AppPersistentStorageSpecUsesDirectSharedProjectDirectoryMount(spec *AppPersistentStorageSpec) bool {
	if !AppPersistentStorageSpecUsesSharedProjectRWX(spec) {
		return false
	}
	if strings.TrimSpace(spec.ResetToken) != "" || len(spec.Mounts) != 1 {
		return false
	}
	mount := spec.Mounts[0]
	kind, err := NormalizeAppPersistentStorageMountKind(mount.Kind)
	if err != nil || kind != AppPersistentStorageMountKindDirectory {
		return false
	}
	if strings.TrimSpace(mount.SeedContent) != "" {
		return false
	}
	return mount.Mode == 0 || mount.Mode == 0o755
}

func NormalizeAppPersistentStorageSharedSubPath(raw string) (string, error) {
	raw = strings.TrimSpace(strings.ReplaceAll(raw, "\\", "/"))
	if raw == "" {
		return "", nil
	}
	if path.IsAbs(raw) {
		return "", fmt.Errorf("persistent storage shared_sub_path must be relative")
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.Contains(cleaned, "/../") {
		return "", fmt.Errorf("persistent storage shared_sub_path must stay within the project volume")
	}
	return cleaned, nil
}

func NormalizeAppPersistentStorageMountKind(raw string) (string, error) {
	switch strings.TrimSpace(strings.ToLower(raw)) {
	case "", AppPersistentStorageMountKindDirectory:
		return AppPersistentStorageMountKindDirectory, nil
	case AppPersistentStorageMountKindFile:
		return AppPersistentStorageMountKindFile, nil
	default:
		return "", fmt.Errorf("mount kind must be file or directory")
	}
}

func NormalizeAppPersistentStoragePath(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	return NormalizeAbsolutePath(raw)
}

func NormalizeAppPersistentStorageMountPath(kind, raw string) (string, error) {
	normalizedKind, err := NormalizeAppPersistentStorageMountKind(kind)
	if err != nil {
		return "", err
	}
	cleaned, err := NormalizeAbsolutePath(raw)
	if err != nil {
		return "", err
	}
	if cleaned == "/" {
		return "", fmt.Errorf("persistent storage mount path must not be /")
	}
	if normalizedKind == AppPersistentStorageMountKindFile && strings.HasSuffix(cleaned, "/") {
		return "", fmt.Errorf("persistent storage file mount path must point to a file")
	}
	return cleaned, nil
}

func AppPersistentStorageMountRootPath(rootPath string) string {
	return path.Join(strings.TrimSpace(rootPath), appPersistentStorageMountRootDirName)
}

func AppPersistentStorageMountSubPath(mount AppPersistentStorageMount) string {
	return path.Join(appPersistentStorageMountRootDirName, AppPersistentStorageMountKey(mount))
}

func AppPersistentStorageMountKey(mount AppPersistentStorageMount) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(strings.ToLower(mount.Kind)) + "\x00" + path.Clean(strings.TrimSpace(mount.Path))))
	return "mount-" + hex.EncodeToString(sum[:8])
}

func AppPersistentStorageMountPathConflict(left, right AppPersistentStorageMount) bool {
	leftKind, err := NormalizeAppPersistentStorageMountKind(left.Kind)
	if err != nil {
		return false
	}
	rightKind, err := NormalizeAppPersistentStorageMountKind(right.Kind)
	if err != nil {
		return false
	}
	leftPath, err := NormalizeAppPersistentStorageMountPath(leftKind, left.Path)
	if err != nil {
		return false
	}
	rightPath, err := NormalizeAppPersistentStorageMountPath(rightKind, right.Path)
	if err != nil {
		return false
	}
	if leftPath == rightPath {
		return true
	}
	return (leftKind == AppPersistentStorageMountKindDirectory && PathWithinBase(leftPath, rightPath)) ||
		(rightKind == AppPersistentStorageMountKindDirectory && PathWithinBase(rightPath, leftPath))
}
