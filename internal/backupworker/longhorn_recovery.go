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
	"strconv"
	"strings"
	"time"

	"fugue/internal/backupusage/inventoryscan"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
	storecontract "fugue/internal/store/contract"
)

const OrphanManifestCleanupLock = storecontract.BackupOrphanManifestGCLock

type LonghornRecoveryStore interface {
	BackupArtifactExistsForRun(string) (bool, error)
	BackupArtifactExistsForLonghornURL(string) (bool, error)
	GetBackupRun(string, string, bool) (model.BackupRun, error)
	BackupBackendForLonghornRecovery(model.BackupRun) (model.BackupBackend, error)
	RecoverCompletedBackupArtifact(model.BackupArtifact, model.BackupRun) (model.BackupArtifact, error)
	WithAdvisoryLock(context.Context, string, func() error) (bool, error)
}

type LonghornRecovery struct {
	Store      LonghornRecoveryStore
	OpenClient func() (LonghornClient, error)
	Enabled    bool
	Namespace  string
}

// Discover from the engine's paged inventory, rather than a truncated window
// of local runs. Unknown ownership is reported and never used as deletion proof.
func (r LonghornRecovery) Reconcile(ctx context.Context, execute bool) (map[string]any, error) {
	result := map[string]any{"preview": !execute, "adopted": 0, "candidates": []string{}, "blocked": map[string]string{}, "restore_verification": "not_run"}
	if !r.Enabled {
		result["disabled"] = true
		return result, nil
	}
	client, err := r.OpenClient()
	if err != nil {
		return result, err
	}
	defer client.CloseIdleConnections()
	ns := firstNonEmptyString(r.Namespace, "longhorn-system")
	query := url.Values{"limit": {"500"}, "labelSelector": {"fugue.pro/backup-run"}}
	remotes := []map[string]any{}
	seen := map[string]bool{}
	for {
		var list struct {
			Items    []map[string]any `json:"items"`
			Metadata struct {
				Continue string `json:"continue"`
			} `json:"metadata"`
		}
		if err := client.GetJSON(ctx, "/apis/longhorn.io/v1beta2/namespaces/"+url.PathEscape(ns)+"/backups?"+query.Encode(), &list); err != nil {
			return result, err
		}
		remotes = append(remotes, list.Items...)
		if list.Metadata.Continue == "" {
			break
		}
		if seen[list.Metadata.Continue] {
			return result, errors.New("Longhorn inventory repeated continuation token")
		}
		seen[list.Metadata.Continue] = true
		query.Set("continue", list.Metadata.Continue)
	}
	blocked := result["blocked"].(map[string]string)
	candidates := []string{}
	adopted := 0
	var retryErrors []error
	inventories := map[string]map[string]objectstorage.ObjectInfo{}
	for _, remote := range remotes {
		meta, _ := remote["metadata"].(map[string]any)
		labels, _ := meta["labels"].(map[string]any)
		status, _ := remote["status"].(map[string]any)
		id := longhornStringValue(labels["fugue.pro/backup-run"])
		if longhornStringValue(status["state"]) != "Completed" || meta["deletionTimestamp"] != nil || id == "" {
			continue
		}
		exists, err := r.Store.BackupArtifactExistsForRun(id)
		if err != nil {
			return result, err
		}
		if exists {
			continue
		}
		run, err := r.Store.GetBackupRun(id, "", true)
		if err != nil {
			blocked[id] = "owning run unavailable"
			continue
		}
		terminalAt := run.UpdatedAt
		if run.FinishedAt != nil {
			terminalAt = *run.FinishedAt
		}
		if (run.Status != model.BackupRunStatusFailed && run.Status != model.BackupRunStatusCanceled) || time.Since(terminalAt) < 30*time.Minute || (run.LockedUntil != nil && run.LockedUntil.After(time.Now())) {
			continue
		}
		if run.Target.Engine != model.BackupEngineLonghornSnapshot {
			blocked[id] = "owning run is not a Longhorn backup"
			continue
		}
		backend, err := r.Store.BackupBackendForLonghornRecovery(run)
		if err != nil {
			blocked[id] = "backend unavailable"
			continue
		}
		objects, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
		if err != nil {
			return result, err
		}
		targetName := longhornStringValue(status["backupTargetName"])
		target, err := GetLonghornObject(ctx, client, ns, "backuptargets", targetName)
		if err != nil {
			blocked[id] = "target unavailable"
			continue
		}
		targetSpec, _ := target["spec"].(map[string]any)
		m := model.BackupManifest{RunID: id, PolicyID: run.PolicyID, Target: run.Target, Kind: model.BackupArtifactKindLonghornSnapshot, Format: "longhorn-remote-backup", CreatedAt: time.Now().UTC(), LogicalBytes: LonghornSizeBytes(longhornStringValue(status["volumeSize"])), SizeBytes: LonghornSizeBytes(longhornStringValue(status["size"])), Metadata: map[string]string{
			"longhorn_namespace": ns, "longhorn_backup_name": LonghornObjectName(remote), "volume_name": longhornStringValue(status["volumeName"]), "backup_target_name": targetName, "backup_target_url": longhornStringValue(targetSpec["backupTargetURL"]), "longhorn_backup_url": longhornStringValue(status["url"]), "snapshot_name": longhornStringValue(status["snapshotName"]),
		}}
		if m.LogicalBytes <= 0 {
			blocked[id] = "volume size unavailable"
			continue
		}
		service := run.Target.Type == model.BackupTargetPersistentStorage
		if service {
			src, e := recordedServiceSource(run.Target, m.Metadata["volume_name"], remote)
			if e != nil || run.TenantID == "" || run.AppID == "" || run.ProjectID == "" || run.TenantID != run.Target.TenantID || run.AppID != run.Target.AppID || run.ProjectID != run.Target.ProjectID ||
				!matchesServiceRepository(backend, m.Metadata["backup_target_url"]) {
				blocked[id] = "unverified service volume"
				continue
			}
			src.bindManifest(&m)
			m.SizeBytes = 0
			if n, parseErr := strconv.ParseInt(longhornStringValue(status["newlyUploadDataSize"]), 10, 64); parseErr == nil && n >= 0 {
				m.SizeBytes = n
				m.Metadata["uploaded_bytes"] = strconv.FormatInt(n, 10)
			}
		}
		configKey, err := LonghornConfigKey(objects, m)
		if err != nil {
			blocked[id] = err.Error()
			continue
		}
		info, present, err := objects.HeadObjectInfo(ctx, configKey)
		if err != nil {
			return result, err
		}
		if !present || info.ETag == "" || info.Size <= 0 || info.Size > 16*1024*1024 {
			blocked[id] = "config absent or outside supported bound"
			continue
		}
		reader, _, err := objects.GetObject(ctx, configKey)
		if err != nil {
			return result, err
		}
		data, err := io.ReadAll(io.LimitReader(reader, 16*1024*1024+1))
		closeErr := reader.Close()
		if err != nil || closeErr != nil {
			return result, errors.Join(err, closeErr)
		}
		if _, err := ValidateLonghornConfig(data, m); err != nil {
			blocked[id] = err.Error()
			continue
		}
		var config struct {
			CreatedTime, SnapshotCreatedAt string
			Blocks                         []struct{ BlockChecksum string }
		}
		if err := json.Unmarshal(data, &config); err != nil {
			return result, err
		}
		volume := m.Metadata["volume_name"]
		sum := sha512.Sum512([]byte(volume))
		hash := hex.EncodeToString(sum[:])
		repository := inventoryscan.RepositoryPrefix(model.BackupArtifact{Kind: m.Kind, Manifest: m}, objects.Configuration())
		blockPrefix := path.Join(repository, "backupstore", "volumes", hash[:2], hash[2:4], volume, "blocks") + "/"
		cacheKey := objectstorage.PhysicalBucket(objects.Configuration()) + "/" + blockPrefix
		inventory, ok := inventories[cacheKey]
		if !ok {
			logical, ok := objects.LogicalObjectKey(strings.TrimSuffix(blockPrefix, "/"))
			if !ok {
				return result, errors.New("block prefix outside backend")
			}
			rows, e := objects.ListObjects(ctx, logical+"/")
			if e != nil {
				return result, e
			}
			inventory = map[string]objectstorage.ObjectInfo{}
			for _, v := range rows {
				inventory[v.Key] = v
			}
			inventories[cacheKey] = inventory
		}
		missing := 0
		for _, b := range config.Blocks {
			key := blockPrefix + path.Join(b.BlockChecksum[:2], b.BlockChecksum[2:4], b.BlockChecksum+".blk")
			if inventory[key].Size <= 0 {
				missing++
			}
		}
		if missing > 0 {
			blocked[id] = fmt.Sprintf("%d referenced blocks absent", missing)
			continue
		}
		if err := VerifyLonghornRemote(ctx, r.OpenClient, ns, id, m); err != nil {
			blocked[id] = err.Error()
			continue
		}
		candidates = append(candidates, id)
		if !execute {
			continue
		}
		// Serialize registration with manual adoption and failed-run manifest GC.
		acquired, err := r.Store.WithAdvisoryLock(ctx, OrphanManifestCleanupLock, func() error {
			locked, e := waitLonghornRegistrationLock(ctx, r.Store, func() error {
				latest, present, e := objects.HeadObjectInfo(ctx, configKey)
				if e != nil {
					return e
				}
				if !present || latest.ETag != info.ETag {
					return errors.New("config changed before registration")
				}
				if e := VerifyLonghornRemote(ctx, r.OpenClient, ns, id, m); e != nil {
					return e
				}
				if exists, e := r.Store.BackupArtifactExistsForLonghornURL(m.Metadata["longhorn_backup_url"]); e != nil {
					return e
				} else if exists {
					return storecontract.ErrConflict
				}
				m.CreatedAt, _ = time.Parse(time.RFC3339, config.CreatedTime)
				m.Metadata["repository_verification"] = "referenced_objects_present"
				m.Metadata["restore_verification"] = "not_run"
				m.Metadata["reconciliation_source"] = "completed-engine-reconciliation"
				m.Metadata["source_config_etag"] = info.ETag
				a := model.BackupArtifact{RunID: id, PolicyID: run.PolicyID, BackendID: run.BackendID, Target: run.Target, Kind: m.Kind, Version: run.Version, LogicalBytes: m.LogicalBytes, SizeBytes: m.SizeBytes, Manifest: m, Status: model.BackupArtifactStatusActive, Protected: time.Since(run.CreatedAt) > 7*24*time.Hour, CreatedAt: m.CreatedAt, TenantID: run.TenantID, ProjectID: run.ProjectID, AppID: run.AppID}
				a.Billable = backend.Billable
				a.BillingClass = BillingClass(backend)
				if a.Target.Type == model.BackupTargetControlPlaneDatabase {
					a.TenantID = ""
					a.ProjectID = ""
					a.AppID = ""
					a.Target.TenantID = ""
					a.Target.ProjectID = ""
					a.Target.AppID = ""
				}
				if service {
					if e := recoverServiceManifest(ctx, objects, &a, config.SnapshotCreatedAt, data); e != nil {
						return e
					}
					_, e = r.Store.RecoverCompletedBackupArtifact(a, run)
					return e
				}
				// Reuse an existing canonical manifest if it matches this exact backup.
				keys := []string{path.Join("control-plane", id, "manifest.json"), path.Join("apps", run.TenantID, run.ProjectID, run.AppID, id, "manifest.json")}
				if run.Target.Type == model.BackupTargetControlPlaneDatabase {
					keys = append(keys, path.Join("apps", "control-plane-postgres", id, "manifest.json"))
				}
				for _, key := range keys {
					inf, yes, e := objects.HeadObjectInfo(ctx, key)
					if e != nil {
						return e
					}
					if !yes {
						continue
					}
					if inf.Size > 1024*1024 {
						return errors.New("oversized source manifest")
					}
					r, _, e := objects.GetObject(ctx, key)
					if e != nil {
						return e
					}
					raw, e := io.ReadAll(io.LimitReader(r, 1024*1024+1))
					r.Close()
					if e != nil {
						return e
					}
					var source model.BackupManifest
					if json.Unmarshal(raw, &source) != nil || source.RunID != id || source.Metadata["longhorn_backup_url"] != m.Metadata["longhorn_backup_url"] {
						return errors.New("existing manifest identity mismatch")
					}
					a.ManifestObjectKey = key
					break
				}
				_, e = r.Store.RecoverCompletedBackupArtifact(a, run)
				return e
			})
			if e == nil && !locked {
				return storecontract.ErrConflict
			}
			return e
		})
		if err != nil || !acquired {
			if err == nil {
				err = storecontract.ErrConflict
			}
			blocked[id] = err.Error()
			retryErrors = append(retryErrors, fmt.Errorf("backup %s registration deferred: %w", id, err))
			continue
		}
		adopted++
	}
	result["adopted"] = adopted
	result["candidates"] = candidates
	return result, errors.Join(retryErrors...)
}

// Inventory takes time. A periodic manifest sweep may acquire its lock during
// that scan; wait for its bounded pass instead of repeatedly colliding at the
// same scheduler phase and re-listing the whole repository on every retry.
func waitLonghornRegistrationLock(ctx context.Context, db LonghornRecoveryStore, fn func() error) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 50*time.Second)
	defer cancel()
	for {
		acquired, err := db.WithAdvisoryLock(ctx, storecontract.BackupFailedRunObjectGCLock, fn)
		if err != nil || acquired {
			return acquired, err
		}
		timer := time.NewTimer(time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return false, ctx.Err()
		case <-timer.C:
		}
	}
}

// A completed remote object can outlive the attempt that uploaded it. Reuse
// its original manifest byte-for-byte, or publish the missing document only
// after validating every referenced block and the original source evidence.
func recoverServiceManifest(ctx context.Context, objects *objectstorage.S3Backend, a *model.BackupArtifact, stamp string, data []byte) error {
	key := path.Join("apps", a.TenantID, a.ProjectID, a.AppID, a.RunID, "persistent-storage", "manifest.json")
	a.ID = a.Manifest.ArtifactID
	a.ManifestObjectKey = key
	a.Manifest.ManifestObjectKey = key
	a.Manifest.Version = a.Version
	a.Manifest.Metadata["recovery_point_at"] = stamp
	a.Manifest.Metadata["remote_verified_at"] = time.Now().UTC().Format(time.RFC3339Nano)
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	a.Manifest.Metadata["config_sha256"] = digest
	a.Manifest = model.NormalizeBackupManifest(a.Manifest)
	info, exists, err := objects.HeadObjectInfo(ctx, key)
	if err != nil {
		return err
	}
	if exists {
		if info.Size > 1<<20 || info.Size <= 0 {
			return sourceUnverified()
		}
		r, _, err := objects.GetObject(ctx, key)
		if err != nil {
			return err
		}
		raw, err := io.ReadAll(io.LimitReader(r, 1<<20+1))
		if err = errors.Join(err, r.Close()); err != nil {
			return err
		}
		var m model.BackupManifest
		if json.Unmarshal(raw, &m) != nil || m.ArtifactID != a.ID || m.Target.SourceRevision != a.Target.SourceRevision ||
			m.Target.SourceID != a.Target.SourceID || m.Target.AppID != a.AppID || m.Target.ProjectID != a.ProjectID ||
			m.Target.TenantID != a.TenantID || m.RunID != a.RunID || m.PolicyID != a.PolicyID || m.ManifestObjectKey != key ||
			m.Kind != a.Kind || m.LogicalBytes != a.LogicalBytes || m.Metadata["config_sha256"] != digest ||
			m.Metadata["longhorn_backup_url"] != a.Manifest.Metadata["longhorn_backup_url"] || m.Metadata["recovery_point_at"] != stamp ||
			m.Metadata["repository_verification"] != "config_verified" && m.Metadata["repository_verification"] != "referenced_objects_present" {
			return sourceUnverified()
		}
		a.Manifest = m
		a.SizeBytes = m.SizeBytes
		a.Target = m.Target
		a.Version = m.Version
	}
	raw, err := json.MarshalIndent(a.Manifest, "", "  ")
	if err != nil {
		return err
	}
	if !exists {
		if err := objects.PutObject(ctx, key, strings.NewReader(string(raw)), int64(len(raw))); err != nil {
			return err
		}
	}
	return objects.VerifySHA256(ctx, key, int64(len(raw)), fmt.Sprintf("%x", sha256.Sum256(raw)))
}
