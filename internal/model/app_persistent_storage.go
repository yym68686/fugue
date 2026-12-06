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
)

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
	return err == nil && strings.TrimSpace(spec.ClaimName) == "" &&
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
	return AppPersistentStorageSpecUsesSharedProjectRWX(spec) || AppPersistentStorageSpecUsesMovableRWO(spec)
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

func AppPersistentStorageSpecSupportsSameNodeOnlineRollout(spec *AppPersistentStorageSpec) bool {
	if spec == nil || len(spec.Mounts) == 0 {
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
