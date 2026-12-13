package backupworker

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"time"

	"fugue/internal/backupusage"
	"fugue/internal/model"
	"fugue/internal/objectstorage"
	storecontract "fugue/internal/store/contract"
)

const (
	ArtifactCleanupGrace     = time.Hour
	FailedRunCleanupGrace    = time.Hour
	backupArtifactGCLimit    = 20
	backupArtifactGCTimeout  = 45 * time.Second
	backupFailedRunGCLimit   = 100
	backupFailedRunGCTimeout = 45 * time.Second
)

// CleanupStore exposes only the backup records required for cleanup. The worker
// implementations of the credential methods recheck terminal eligibility.
type CleanupStore interface {
	ListBackupArtifactCleanupCandidates(storecontract.BackupArtifactCleanupFilter) ([]model.BackupArtifact, error)
	RecordBackupArtifactPhysicalCleanupFailure(string, time.Time, string) error
	MarkBackupArtifactPhysicalDeleted(string, time.Time) error
	ListFailedBackupRunObjectCleanupCandidates(storecontract.BackupRunObjectCleanupFilter) ([]model.BackupRun, error)
	BackupArtifactExistsForRun(string) (bool, error)
	RecordBackupRunObjectCleanupFailure(string, time.Time, string) error
	MarkBackupRunObjectsCleaned(string, time.Time) error
	LonghornBackupHasOtherReferences(model.BackupArtifact) (bool, error)
	GetBackupRun(string, string, bool) (model.BackupRun, error)
	GetBackupPolicy(string, string, bool) (model.BackupPolicy, error)
	BackendForArtifactCleanup(context.Context, model.BackupArtifact) (model.BackupBackend, error)
	BackendForRunCleanup(context.Context, model.BackupRun) (model.BackupBackend, error)
}

type Cleanup struct {
	Store             CleanupStore
	Log               *log.Logger
	WithLock          func(context.Context, string, func(context.Context) error) (bool, error)
	NewLonghornClient func() (LonghornCleanupClient, error)
}

func (c Cleanup) SweepDeletedArtifacts(parent context.Context) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, backupArtifactGCTimeout)
	defer cancel()
	_, err := c.WithLock(ctx, storecontract.BackupArtifactGCLock, func(ctx context.Context) error {
		artifacts, err := c.Store.ListBackupArtifactCleanupCandidates(storecontract.BackupArtifactCleanupFilter{
			Before: time.Now().UTC().Add(-ArtifactCleanupGrace),
			Limit:  backupArtifactGCLimit,
		})
		if err != nil {
			return err
		}
		deletedCount := 0
		var deletedBytes int64
		for _, artifact := range artifacts {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := c.deleteBackupArtifactObjects(ctx, artifact); err != nil {
				if c.Log != nil {
					c.Log.Printf("backup artifact physical cleanup failed artifact=%s backend=%s: %v", artifact.ID, artifact.BackendID, err)
				}
				if recordErr := c.Store.RecordBackupArtifactPhysicalCleanupFailure(artifact.ID, time.Now().UTC(), err.Error()); recordErr != nil && c.Log != nil {
					c.Log.Printf("backup artifact physical cleanup failure marker failed artifact=%s: %v", artifact.ID, recordErr)
				}
				continue
			}
			if err := c.Store.MarkBackupArtifactPhysicalDeleted(artifact.ID, time.Now().UTC()); err != nil {
				if c.Log != nil {
					c.Log.Printf("backup artifact physical cleanup marker failed artifact=%s: %v", artifact.ID, err)
				}
				continue
			}
			deletedCount++
			deletedBytes += artifact.SizeBytes
		}
		if deletedCount > 0 && c.Log != nil {
			c.Log.Printf("backup artifact physical cleanup completed artifacts=%d recorded_bytes=%d", deletedCount, deletedBytes)
		}
		return nil
	})
	if err != nil && c.Log != nil && !errors.Is(err, context.Canceled) {
		c.Log.Printf("backup artifact physical cleanup sweep failed: %v", err)
	}
}

// List only namespaces that an upload for this target could own. A moved
// app can have older keys under a different project, and a control-plane
// dump can cross a UTC hour boundary. Never infer either from today's policy.
func failedRunNamespace(run model.BackupRun) string {
	target := model.NormalizeBackupTarget(run.Target)
	switch target.Type {
	case model.BackupTargetControlPlaneDatabase:
		return "control-plane/"
	case model.BackupTargetRegistry:
		return "platform/registry/"
	case model.BackupTargetAppDatabase, model.BackupTargetPersistentStorage, model.BackupTargetDataWorkspace:
		tenant := firstNonEmptyString(run.TenantID, target.TenantID)
		if !backupObjectPathSegmentAllowed(tenant) || (target.TenantID != "" && tenant != target.TenantID) {
			return ""
		}
		if target.Type == model.BackupTargetDataWorkspace {
			return "data-workspaces/" + tenant + "/"
		}
		return "apps/" + tenant + "/"
	}
	return ""
}

// SweepFailedRunObjects is the durable backstop for uploads that were
// completed (or may have been completed) before a backup run failed. A run is
// eligible only after its terminal grace period and only when no artifact row
// exists for it. The latter predicate is repeated by the store's completion
// CAS, so an ambiguous artifact commit cannot be followed by object deletion.
func (c Cleanup) SweepFailedRunObjects(parent context.Context) {
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, backupFailedRunGCTimeout)
	defer cancel()
	_, err := c.WithLock(ctx, storecontract.BackupFailedRunObjectGCLock, func(ctx context.Context) error {
		runs, err := c.Store.ListFailedBackupRunObjectCleanupCandidates(storecontract.BackupRunObjectCleanupFilter{
			Before: time.Now().UTC().Add(-FailedRunCleanupGrace),
			Limit:  backupFailedRunGCLimit,
		})
		if err != nil {
			return err
		}
		if len(runs) == 0 {
			return nil
		}
		type scope struct{ backend, prefix string }
		groups := make(map[scope][]model.BackupRun)
		for _, run := range runs {
			key := scope{run.BackendID, failedRunNamespace(run)}
			groups[key] = append(groups[key], run)
		}
		cleanedRuns := 0
		cleanedObjects := 0
		var cleanedBytes int64
		for key, backendRuns := range groups {
			if err := ctx.Err(); err != nil {
				return err
			}
			if strings.TrimSpace(key.backend) == "" {
				for _, run := range backendRuns {
					if !FailedRunProvesNoObjectUpload(run) {
						_ = c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), "backup run has no backend")
						continue
					}
					if err := c.Store.MarkBackupRunObjectsCleaned(run.ID, time.Now().UTC()); err != nil {
						if c.Log != nil && !errors.Is(err, storecontract.ErrConflict) {
							c.Log.Printf("failed backup run %s cleanup completion marker failed: %v", run.ID, err)
						}
						continue
					}
					cleanedRuns++
				}
				continue
			}
			if key.prefix == "" {
				for _, run := range backendRuns {
					_ = c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), "unresolved backup object namespace")
				}
				continue
			}
			eligible := backendRuns[:0]
			var backend model.BackupBackend
			for _, run := range backendRuns {
				if err := ctx.Err(); err != nil {
					return err
				}
				resolved, err := c.Store.BackendForRunCleanup(ctx, run)
				if err != nil {
					_ = c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), "resolve backup backend failed")
					continue
				}
				backend = resolved
				eligible = append(eligible, run)
			}
			if len(eligible) == 0 {
				continue
			}
			backendRuns = eligible
			objectBackend, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
			if err != nil {
				for _, run := range backendRuns {
					_ = c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), "open backup backend failed")
				}
				continue
			}
			objects, err := objectBackend.ListObjects(ctx, key.prefix)
			if err != nil {
				for _, run := range backendRuns {
					_ = c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), "list backup objects failed")
				}
				continue
			}
			for _, run := range backendRuns {
				if err := ctx.Err(); err != nil {
					return err
				}
				keys, bytes, matchErr := FailedRunObjectKeys(run, objectBackend.Configuration().Prefix, objects)
				if matchErr != nil {
					if recordErr := c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), matchErr.Error()); recordErr != nil && c.Log != nil && !errors.Is(recordErr, storecontract.ErrConflict) {
						c.Log.Printf("failed backup run %s cleanup marker failed: %v", run.ID, recordErr)
					}
					continue
				}
				exists, existsErr := c.Store.BackupArtifactExistsForRun(run.ID)
				if existsErr != nil {
					_ = c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), "check backup artifact reference failed")
					continue
				}
				if exists {
					continue
				}
				if len(keys) > 0 {
					if err := objectBackend.DeleteLogicalObjects(ctx, keys); err != nil {
						if recordErr := c.Store.RecordBackupRunObjectCleanupFailure(run.ID, time.Now().UTC(), err.Error()); recordErr != nil && c.Log != nil && !errors.Is(recordErr, storecontract.ErrConflict) {
							c.Log.Printf("failed backup run %s cleanup marker failed: %v", run.ID, recordErr)
						}
						continue
					}
				}
				if err := c.Store.MarkBackupRunObjectsCleaned(run.ID, time.Now().UTC()); err != nil {
					if c.Log != nil && !errors.Is(err, storecontract.ErrConflict) {
						c.Log.Printf("failed backup run %s cleanup completion marker failed: %v", run.ID, err)
					}
					continue
				}
				cleanedRuns++
				cleanedObjects += len(keys)
				cleanedBytes += bytes
			}
		}
		if cleanedRuns > 0 && c.Log != nil {
			c.Log.Printf("failed backup run object cleanup completed runs=%d objects=%d bytes=%d", cleanedRuns, cleanedObjects, cleanedBytes)
		}
		return nil
	})
	if err != nil && c.Log != nil && !errors.Is(err, context.Canceled) {
		c.Log.Printf("failed backup run object cleanup sweep failed: %v", err)
	}
}

func FailedRunObjectKeys(run model.BackupRun, prefix string, objects []objectstorage.ObjectInfo) ([]string, int64, error) {
	keys := make([]string, 0, 2)
	var bytes int64
	for _, object := range objects {
		logicalKey, ok := objectstorage.LogicalKey(prefix, object.Key)
		if !ok || !pathHasSegment(logicalKey, run.ID) {
			continue
		}
		if !ObjectKeyAllowed(run, logicalKey) {
			return nil, 0, fmt.Errorf("backup run has an object with an unexpected key shape")
		}
		keys = append(keys, logicalKey)
		bytes += object.Size
	}
	return keys, bytes, nil
}

// FailedRunProvesNoObjectUpload identifies the one backend-less state
// that is safe to complete without listing an object store. BackendID is
// immutable after run creation, and every upload runner rejects an empty
// backend before it opens an object client or attempts a PUT. Keep the error
// code and zero-accounting checks so any inconsistent legacy row remains
// fail-closed for operator review.
func FailedRunProvesNoObjectUpload(run model.BackupRun) bool {
	status := strings.TrimSpace(strings.ToLower(run.Status))
	return (status == model.BackupRunStatusFailed || status == model.BackupRunStatusCanceled) &&
		strings.TrimSpace(run.BackendID) == "" &&
		strings.TrimSpace(run.ErrorCode) == "backup_backend_missing" &&
		run.BytesWritten == 0 &&
		run.ArtifactCount == 0
}

func (c Cleanup) deleteBackupArtifactObjects(ctx context.Context, artifact model.BackupArtifact) error {
	artifact = model.NormalizeBackupArtifact(artifact)
	if artifact.Status != model.BackupArtifactStatusDeleted && artifact.Status != model.BackupArtifactStatusExpired {
		return fmt.Errorf("artifact is not terminal")
	}
	if artifact.Protected {
		return fmt.Errorf("artifact is protected")
	}
	if artifact.Kind == model.BackupArtifactKindLonghornSnapshot {
		referenced, err := c.Store.LonghornBackupHasOtherReferences(artifact)
		if err != nil {
			return fmt.Errorf("verify Longhorn backup references: %w", err)
		}
		if referenced {
			return fmt.Errorf("Longhorn backup still referenced by a live artifact or restore")
		}
		backend, err := c.Store.BackendForArtifactCleanup(ctx, artifact)
		if err != nil {
			return fmt.Errorf("resolve Longhorn backend: %w", err)
		}
		client, err := c.NewLonghornClient()
		if err != nil {
			return err
		}
		defer client.CloseIdleConnections()
		if err := CleanupLonghornBackup(ctx, client, artifact, model.BackupBackendAsDataBackend(backend)); err != nil {
			return err
		}
	}
	logicalKeys, err := backupusage.OwnedObjectKeys(artifact)
	if err != nil {
		return err
	}
	if len(logicalKeys) == 0 {
		return nil
	}
	backend, err := c.Store.BackendForArtifactCleanup(ctx, artifact)
	if err != nil {
		return fmt.Errorf("resolve backup backend: %w", err)
	}
	dataBackend := model.BackupBackendAsDataBackend(backend)
	if !supportsCleanupObjectStorage(dataBackend) {
		return fmt.Errorf("backup backend does not support direct object deletion")
	}
	objectBackend, err := objectstorage.NewS3Backend(dataBackend)
	if err != nil {
		return fmt.Errorf("open backup backend: %w", err)
	}
	if err := objectBackend.DeleteLogicalObjects(ctx, logicalKeys); err != nil {
		return fmt.Errorf("delete backup objects: %w", err)
	}
	return nil
}

func pathHasSegment(key, segment string) bool {
	for _, part := range strings.Split(key, "/") {
		if part == segment {
			return true
		}
	}
	return false
}

func supportsCleanupObjectStorage(backend model.DataBackend) bool {
	if strings.TrimSpace(backend.Bucket) == "" {
		return false
	}
	switch model.NormalizeDataBackendProvider(backend.Provider) {
	case model.DataBackendProviderCloudflareR2, model.DataBackendProviderBackblazeB2, model.DataBackendProviderS3, model.DataBackendProviderMinIO:
		return true
	default:
		return backend.Capabilities.S3Compatible
	}
}
