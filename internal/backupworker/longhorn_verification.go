package backupworker

import (
	"context"
	"crypto/sha256"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
)

var longhornRecoveryResourceName = regexp.MustCompile(`^[a-z0-9]([a-z0-9.-]*[a-z0-9])?$`)

// VerifyLonghornRemote binds the manifest to its completed backup and available target.
func VerifyLonghornRemote(ctx context.Context, open func() (LonghornClient, error), ns, runID string, m model.BackupManifest) error {
	name, volume, targetName := m.Metadata["longhorn_backup_name"], m.Metadata["volume_name"], m.Metadata["backup_target_name"]
	for _, value := range []string{ns, name, volume, targetName} {
		if !longhornRecoveryResourceName.MatchString(value) {
			return errors.New("manifest has invalid Longhorn identity")
		}
	}
	client, err := open()
	if err != nil {
		return errors.New("Longhorn inventory is unavailable")
	}
	defer client.CloseIdleConnections()
	remote, err := GetLonghornObject(ctx, client, ns, "backups", name)
	if err != nil {
		return fmt.Errorf("inspect recorded Longhorn backup: %w", err)
	}
	meta, _ := remote["metadata"].(map[string]any)
	labels, _ := meta["labels"].(map[string]any)
	status, _ := remote["status"].(map[string]any)
	spec, _ := remote["spec"].(map[string]any)
	if meta["deletionTimestamp"] != nil || longhornStringValue(labels["fugue.pro/backup-run"]) != runID || longhornStringValue(status["state"]) != "Completed" || longhornStringValue(status["error"]) != "" || longhornStringValue(status["volumeName"]) != volume || longhornStringValue(status["url"]) != m.Metadata["longhorn_backup_url"] || longhornStringValue(spec["snapshotName"]) != m.Metadata["snapshot_name"] {
		return errors.New("Longhorn backup is not a matching completed remote snapshot")
	}
	if m.Target.Type == model.BackupTargetPersistentStorage {
		if _, err := recordedServiceSource(m.Target, volume, remote); err != nil {
			return err
		}
		if spec["backupMode"] != "incremental" || status["snapshotName"] != m.Metadata["snapshot_name"] || status["backupTargetName"] != targetName || LonghornSizeBytes(longhornStringValue(status["volumeSize"])) != m.LogicalBytes {
			return sourceUnverified()
		}
	}
	target, err := GetLonghornObject(ctx, client, ns, "backuptargets", targetName)
	if err != nil {
		return fmt.Errorf("inspect Longhorn target: %w", err)
	}
	targetSpec, _ := target["spec"].(map[string]any)
	targetStatus, _ := target["status"].(map[string]any)
	if !boolValue(targetStatus["available"]) || longhornStringValue(targetSpec["backupTargetURL"]) != m.Metadata["backup_target_url"] {
		return errors.New("Longhorn target identity or availability is unverified")
	}
	return nil
}

func LonghornConfigKey(objects *objectstorage.S3Backend, m model.BackupManifest) (string, error) {
	volume, name := m.Metadata["volume_name"], m.Metadata["longhorn_backup_name"]
	if !longhornRecoveryResourceName.MatchString(volume) || !longhornRecoveryResourceName.MatchString(name) {
		return "", errors.New("invalid Longhorn repository identity")
	}
	repository := inventoryscan.RepositoryPrefix(model.BackupArtifact{Kind: m.Kind, Manifest: m}, objects.Configuration())
	u, err := url.Parse(m.Metadata["longhorn_backup_url"])
	if err != nil || repository == "" || u.Query().Get("backup") != name || u.Query().Get("volume") != volume {
		return "", errors.New("Longhorn repository is outside the configured backup backend")
	}
	u.RawQuery = ""
	if u.String() != m.Metadata["backup_target_url"] {
		return "", errors.New("Longhorn backup URL repository does not match the manifest")
	}
	sum := sha512.Sum512([]byte(volume))
	hash := hex.EncodeToString(sum[:])
	key, ok := objects.LogicalObjectKey(path.Join(repository, "backupstore", "volumes", hash[:2], hash[2:4], volume, "backups", "backup_"+name+".cfg"))
	if !ok {
		return "", errors.New("Longhorn repository config is outside the backup namespace")
	}
	return key, nil
}

var longhornBlockChecksum = regexp.MustCompile(`^[0-9a-f]{64}$`)

func ValidateLonghornConfig(data []byte, m model.BackupManifest) (int, error) {
	var config struct {
		Name, VolumeName, SnapshotName, CreatedTime, SnapshotCreatedAt, Size, CompressionMethod string
		Parameters                                                                              map[string]string
		Blocks                                                                                  []struct {
			Offset        int64
			BlockChecksum string
		}
	}
	if err := json.Unmarshal(data, &config); err != nil {
		return 0, errors.New("invalid Longhorn repository config JSON")
	}
	if config.Name != m.Metadata["longhorn_backup_name"] || config.VolumeName != m.Metadata["volume_name"] || config.SnapshotName != m.Metadata["snapshot_name"] || (config.CompressionMethod != "lz4" && config.CompressionMethod != "gzip") || len(config.Blocks) == 0 {
		return 0, errors.New("Longhorn repository config identity or block map is invalid")
	}
	created, err := time.Parse(time.RFC3339, config.CreatedTime)
	snapshot, snapErr := time.Parse(time.RFC3339, config.SnapshotCreatedAt)
	if err != nil || snapErr != nil || snapshot.After(created) || created.After(m.CreatedAt.Add(time.Minute)) {
		return 0, errors.New("Longhorn repository timestamps are invalid")
	}
	blockSize, err := backuprestore.RepositoryBlockSize(config.Parameters)
	if err != nil {
		return 0, err
	}
	dataSize, err := strconv.ParseInt(config.Size, 10, 64)
	if err != nil || dataSize != int64(len(config.Blocks))*blockSize || dataSize > m.LogicalBytes {
		return 0, errors.New("Longhorn repository size does not match its block map")
	}
	previous := int64(-1)
	for _, block := range config.Blocks {
		if block.Offset <= previous || block.Offset < 0 || block.Offset%blockSize != 0 || block.Offset > m.LogicalBytes-blockSize || !longhornBlockChecksum.MatchString(block.BlockChecksum) {
			return 0, errors.New("Longhorn repository contains invalid or duplicate block mappings")
		}
		previous = block.Offset
	}
	return len(config.Blocks), nil
}

func readRemoteConfig(ctx context.Context, objects *objectstorage.S3Backend, m model.BackupManifest) ([]byte, error) {
	key, err := LonghornConfigKey(objects, m)
	if err != nil {
		return nil, err
	}
	r, _, err := objects.GetObject(ctx, key)
	if err != nil {
		return nil, errors.New("remote backup configuration unavailable")
	}
	const limit = 16 << 20
	data, readErr := io.ReadAll(io.LimitReader(r, limit+1))
	if err = errors.Join(readErr, r.Close()); err != nil {
		return nil, err
	}
	if len(data) > limit {
		return nil, errors.New("remote backup configuration exceeds limit")
	}
	if _, err = ValidateLonghornConfig(data, m); err != nil {
		return nil, err
	}
	return data, nil
}

// VerifyRemoteConfig records the actual snapshot time, not upload completion.
// File content is verified separately, after restoring an isolated volume.
func VerifyRemoteConfig(ctx context.Context, objects *objectstorage.S3Backend, m *model.BackupManifest) error {
	data, err := readRemoteConfig(ctx, objects, *m)
	if err != nil {
		return err
	}
	var stamp struct{ SnapshotCreatedAt string }
	if err = json.Unmarshal(data, &stamp); err != nil {
		return err
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	if old := m.Metadata["config_sha256"]; old != "" && old != digest {
		return errors.New("remote backup configuration changed")
	}
	m.Metadata["config_sha256"] = digest
	m.Metadata["recovery_point_at"] = stamp.SnapshotCreatedAt
	m.Metadata["remote_verified_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	return nil
}

// RecoveryConfig verifies both persisted documents against the immutable
// catalog before any allocation. No original cluster object is read.
func RecoveryConfig(ctx context.Context, backend model.BackupBackend, a model.BackupArtifact) ([]byte, error) {
	m := a.Manifest
	if backend.ID != a.BackendID || backend.TenantID != "" && backend.TenantID != a.TenantID ||
		!matchesServiceRepository(backend, m.Metadata["backup_target_url"]) || a.Target.SourceRevision == "" ||
		a.ManifestObjectKey != path.Join("apps", a.TenantID, a.ProjectID, a.AppID, a.RunID, "persistent-storage", "manifest.json") ||
		m.ArtifactID != a.ID || m.ManifestObjectKey != a.ManifestObjectKey || m.RunID != a.RunID || m.Target != a.Target ||
		m.Metadata["manifest_version"] != "2" {
		return nil, sourceUnverified()
	}
	objects, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return nil, RepositoryUnavailable()
	}
	canonical, err := json.Marshal(model.NormalizeBackupManifest(m))
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(canonical)) != a.ManifestDigest {
		return nil, sourceUnverified()
	}
	encoded, err := json.MarshalIndent(m, "", "  ")
	if err != nil || objects.VerifySHA256(ctx, a.ManifestObjectKey, int64(len(encoded)), fmt.Sprintf("%x", sha256.Sum256(encoded))) != nil {
		return nil, sourceUnverified()
	}
	data, err := readRemoteConfig(ctx, objects, m)
	if err != nil || fmt.Sprintf("%x", sha256.Sum256(data)) != m.Metadata["config_sha256"] {
		return nil, sourceUnverified()
	}
	return data, nil
}
