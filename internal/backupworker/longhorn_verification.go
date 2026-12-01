package backupworker

import (
	"context"
	"crypto/sha512"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"path"
	"regexp"
	"strconv"
	"time"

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
	blockSize, err := strconv.ParseInt(config.Parameters["backup-block-size"], 10, 64)
	if err != nil || blockSize < 4096 || blockSize > 64*1024*1024 || blockSize&(blockSize-1) != 0 {
		return 0, errors.New("unsupported Longhorn repository block size")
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
