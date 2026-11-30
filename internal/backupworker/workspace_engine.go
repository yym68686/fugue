package backupworker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"path"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store"
)

// WorkspaceStore supplies the records needed to back up a workspace snapshot.
type WorkspaceStore interface {
	ArtifactLookup
	ArtifactRecorder
	GetDataWorkspace(string, string, bool) (model.DataWorkspace, error)
	GetBackupBackendForUse(string, string, bool) (model.BackupBackend, error)
}

type WorkspaceEngine struct {
	Store    WorkspaceStore
	Log      *log.Logger
	Snapshot func(context.Context, model.DataWorkspace, model.BackupRun) (model.DataSnapshot, error)
}

func (e WorkspaceEngine) Run(ctx context.Context, run model.BackupRun) (artifacts []model.BackupArtifact, retErr error) {
	if strings.TrimSpace(run.BackendID) == "" {
		return nil, fmt.Errorf("backup_backend_missing: backup backend is not configured")
	}
	workspaceID := firstNonEmptyString(run.Target.WorkspaceID, run.Target.Name)
	if workspaceID == "" {
		return nil, fmt.Errorf("workspace_id_missing: data workspace backup requires a workspace id")
	}
	workspace, err := e.Store.GetDataWorkspace(workspaceID, run.TenantID, run.TenantID == "")
	if err != nil {
		return nil, err
	}
	snapshot, err := e.Snapshot(ctx, workspace, run)
	if err != nil {
		return nil, err
	}
	backend, err := e.Store.GetBackupBackendForUse(run.BackendID, workspace.TenantID, false)
	if err != nil {
		return nil, err
	}
	objectBackend, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return nil, err
	}
	version := VersionLabel(firstNonEmptyString(run.Version, snapshot.Version))
	target := model.NormalizeBackupTarget(run.Target)
	target.Type = model.BackupTargetDataWorkspace
	target.TenantID = workspace.TenantID
	target.ProjectID = workspace.ProjectID
	target.WorkspaceID = workspace.ID
	target.Name = workspace.Name
	baseKey := path.Join("data-workspaces", workspace.TenantID, workspace.ProjectID, workspace.ID, run.ID)
	manifestKey := baseKey + "/manifest.json"
	uploadRun := run
	uploadRun.TenantID = workspace.TenantID
	uploadRun.ProjectID = workspace.ProjectID
	uploadRun.Target = target
	upload := NewUpload(uploadRun, objectBackend, e.Store, e.Log)
	defer upload.CleanupOnError(ctx, &retErr)
	manifest := model.NormalizeBackupManifest(model.BackupManifest{
		RunID:             run.ID,
		PolicyID:          run.PolicyID,
		Target:            target,
		Kind:              model.BackupArtifactKindDataSnapshot,
		Version:           version,
		Format:            "data-workspace-snapshot-reference",
		ObjectKey:         snapshot.ID,
		ManifestObjectKey: manifestKey,
		SizeBytes:         snapshot.TotalBytes,
		LogicalBytes:      snapshot.TotalBytes,
		SHA256:            snapshot.ManifestDigest,
		Metadata: map[string]string{
			"workspace_id":           workspace.ID,
			"workspace_name":         workspace.Name,
			"snapshot_id":            snapshot.ID,
			"snapshot_version":       snapshot.Version,
			"manifest_digest":        snapshot.ManifestDigest,
			"file_count":             strconv.Itoa(snapshot.FileCount),
			"asset_count":            strconv.Itoa(snapshot.AssetCount),
			"total_bytes":            strconv.FormatInt(snapshot.TotalBytes, 10),
			"storage_backend_id":     workspace.StorageBackendID,
			"retention_protection":   "protected-backup-artifacts-are-not-expired",
			"restore_plan":           "data-workspace-snapshot-materialization",
			"blob_retention_policy":  "do-not-delete-blobs-referenced-by-protected-snapshots",
			"snapshot_creation_mode": dataWorkspaceSnapshotCreationMode(run, snapshot),
		},
		CreatedAt: time.Now().UTC(),
	})
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := upload.Put(ctx, manifestKey, bytes.NewReader(manifestBytes), int64(len(manifestBytes))); err != nil {
		return nil, fmt.Errorf("upload data workspace backup manifest: %w", err)
	}
	artifact, err := e.Store.CreateBackupArtifactForRun(model.BackupArtifact{
		RunID:             run.ID,
		PolicyID:          run.PolicyID,
		TenantID:          workspace.TenantID,
		ProjectID:         workspace.ProjectID,
		Target:            target,
		BackendID:         backend.ID,
		Kind:              model.BackupArtifactKindDataSnapshot,
		Version:           version,
		ObjectKey:         snapshot.ID,
		ManifestObjectKey: manifestKey,
		SHA256:            snapshot.ManifestDigest,
		SizeBytes:         int64(len(manifestBytes)),
		LogicalBytes:      snapshot.TotalBytes,
		Status:            model.BackupArtifactStatusActive,
		Protected:         true,
		Billable:          backend.Billable,
		BillingClass:      BillingClass(backend),
		ManifestDigest:    snapshot.ManifestDigest,
		Manifest:          manifest,
	}, run.LeaseOwner)
	if err != nil {
		return nil, err
	}
	upload.Commit()
	return []model.BackupArtifact{artifact}, nil
}

type WorkspaceSnapshotStore interface {
	GetDataSnapshot(string, string) (model.DataSnapshot, error)
	LatestDataSnapshot(string) (model.DataSnapshot, error)
	CreateDataSnapshot(model.DataSnapshot) (model.DataSnapshot, error)
}

func ResolveWorkspaceSnapshot(snapshots WorkspaceSnapshotStore, workspace model.DataWorkspace, run model.BackupRun) (model.DataSnapshot, error) {
	version := strings.TrimSpace(run.Version)
	if version != "" {
		if snapshot, err := snapshots.GetDataSnapshot(workspace.ID, version); err == nil {
			return snapshot, nil
		}
	}
	latest, err := snapshots.LatestDataSnapshot(workspace.ID)
	if err != nil {
		if errors.Is(err, store.ErrNotFound) {
			return snapshots.CreateDataSnapshot(model.DataSnapshot{
				WorkspaceID: workspace.ID,
				Version:     firstNonEmptyString(version, VersionLabel("")),
				Message:     "created by Fugue backup policy because no data workspace snapshot existed",
				Manifest: model.DataManifest{
					WorkspaceID: workspace.ID,
					Entries:     []model.DataManifestEntry{},
				},
				CreatedBy: "backup-worker",
			})
		}
		return model.DataSnapshot{}, err
	}
	if version == "" || version == latest.Version {
		return latest, nil
	}
	return snapshots.CreateDataSnapshot(model.DataSnapshot{
		WorkspaceID: workspace.ID,
		Version:     version,
		Message:     "created by Fugue backup policy from latest data workspace snapshot " + latest.ID,
		Manifest:    latest.Manifest,
		CreatedBy:   "backup-worker",
	})
}

func dataWorkspaceSnapshotCreationMode(run model.BackupRun, snapshot model.DataSnapshot) string {
	if strings.TrimSpace(run.Version) == "" || strings.TrimSpace(run.Version) == snapshot.Version {
		return "referenced-existing-snapshot"
	}
	return "created-versioned-snapshot-reference"
}

func VersionLabel(raw string) string {
	version := strings.TrimSpace(raw)
	if version == "" {
		version = "v" + time.Now().UTC().Format("20060102-150405")
	}
	return version
}
