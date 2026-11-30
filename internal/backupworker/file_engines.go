package backupworker

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
)

type FileEngineStore interface {
	ArtifactLookup
	ArtifactRecorder
	GetApp(string) (model.App, error)
	GetBackupBackendForUse(string, string, bool) (model.BackupBackend, error)
}

type FileEngines struct {
	Store    FileEngineStore
	Log      *log.Logger
	Registry RegistryConfig
}

type RegistryConfig struct {
	PushBase    string
	PullBase    string
	Mirror      string
	GCLeaseName string
}

func (e FileEngines) RunPersistentStorage(ctx context.Context, run model.BackupRun) (artifacts []model.BackupArtifact, retErr error) {
	if strings.TrimSpace(run.BackendID) == "" {
		return nil, fmt.Errorf("backup_backend_missing: backup backend is not configured")
	}
	appID := firstNonEmptyString(run.AppID, run.Target.AppID)
	if appID == "" {
		return nil, fmt.Errorf("app_id_missing: persistent storage backup requires an app id")
	}
	app, err := e.Store.GetApp(appID)
	if err != nil {
		return nil, err
	}
	storage, storageKind := PersistentStorageSpec(app)
	if storage == nil {
		return nil, fmt.Errorf("persistent_storage_missing: app has no persistent storage or workspace backup target")
	}
	sourceRoot, ok := PersistentStorageSourceRoot(app)
	if !ok {
		return nil, fmt.Errorf("persistent_storage_source_unavailable: FUGUE_BACKUP_PERSISTENT_STORAGE_ROOT is not mounted for the file-level worker")
	}
	info, err := os.Stat(sourceRoot)
	if err != nil {
		return nil, fmt.Errorf("stat persistent storage source: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("persistent_storage_source_invalid: %s is not a directory", sourceRoot)
	}
	backend, objectBackend, err := e.objectBackendForRun(run, app.TenantID, false)
	if err != nil {
		return nil, err
	}
	tmpDir, err := os.MkdirTemp("", "fugue-persistent-storage-backup-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)
	archivePath := filepath.Join(tmpDir, "persistent-storage.tar.gz")
	files, logicalBytes, err := writeFileArchive(sourceRoot, archivePath)
	if err != nil {
		return nil, err
	}
	size, sha256sum, err := fileSizeAndSHA256(archivePath)
	if err != nil {
		return nil, err
	}
	version := VersionLabel(run.Version)
	target := model.NormalizeBackupTarget(run.Target)
	target.Type = model.BackupTargetPersistentStorage
	target.TenantID = app.TenantID
	target.ProjectID = app.ProjectID
	target.AppID = app.ID
	target.Name = firstNonEmptyString(target.Name, app.Name)
	target.RuntimeID = firstNonEmptyString(target.RuntimeID, app.Spec.RuntimeID)
	baseKey := path.Join("apps", app.TenantID, app.ProjectID, app.ID, run.ID, "persistent-storage")
	archiveKey := baseKey + "/persistent-storage.tar.gz"
	manifestKey := baseKey + "/manifest.json"
	uploadRun := run
	uploadRun.TenantID = app.TenantID
	uploadRun.ProjectID = app.ProjectID
	uploadRun.AppID = app.ID
	uploadRun.Target = target
	upload := NewUpload(uploadRun, objectBackend, e.Store, e.Log)
	defer upload.CleanupOnError(ctx, &retErr)
	file, err := os.Open(archivePath)
	if err != nil {
		return nil, err
	}
	if err := upload.Put(ctx, archiveKey, file, size); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("upload persistent storage archive: %w", err)
	}
	_ = file.Close()
	if err := objectBackend.VerifySHA256(ctx, archiveKey, size, sha256sum); err != nil {
		return nil, fmt.Errorf("verify persistent storage archive: %w", err)
	}
	manifest := model.NormalizeBackupManifest(model.BackupManifest{
		RunID:             run.ID,
		PolicyID:          run.PolicyID,
		Target:            target,
		Kind:              model.BackupArtifactKindFileArchive,
		Version:           version,
		Format:            "tar+gzip",
		Compression:       "gzip",
		ObjectKey:         archiveKey,
		ManifestObjectKey: manifestKey,
		SizeBytes:         size,
		LogicalBytes:      logicalBytes,
		SHA256:            sha256sum,
		Metadata: map[string]string{
			"app_id":                    app.ID,
			"app_name":                  app.Name,
			"tenant_id":                 app.TenantID,
			"project_id":                app.ProjectID,
			"runtime_id":                target.RuntimeID,
			"storage_kind":              storageKind,
			"storage_mode":              storage.Mode,
			"storage_class":             storage.StorageClassName,
			"claim_name":                storage.ClaimName,
			"backup_strategy":           "file-archive",
			"source_root":               sourceRoot,
			"restore_target":            "new-pvc",
			"restore_verification":      "manifest-checksum-tar-headers",
			"cutover":                   "normal-deploy-operation",
			"rollback":                  "retain-old-pvc-until-explicit-delete",
			"volume_snapshot_supported": strconv.FormatBool(CSIVolumeSnapshotSupported()),
			"pvc_clone_supported":       strconv.FormatBool(StorageSupportsPVCClone(*storage)),
		},
		Files:     files,
		CreatedAt: time.Now().UTC(),
	})
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := upload.Put(ctx, manifestKey, bytes.NewReader(manifestBytes), int64(len(manifestBytes))); err != nil {
		return nil, fmt.Errorf("upload persistent storage manifest: %w", err)
	}
	artifact, err := e.Store.CreateBackupArtifactForRun(model.BackupArtifact{
		RunID:             run.ID,
		PolicyID:          run.PolicyID,
		TenantID:          app.TenantID,
		ProjectID:         app.ProjectID,
		AppID:             app.ID,
		Target:            target,
		BackendID:         backend.ID,
		Kind:              model.BackupArtifactKindFileArchive,
		Version:           version,
		ObjectKey:         archiveKey,
		ManifestObjectKey: manifestKey,
		SHA256:            sha256sum,
		SizeBytes:         size,
		LogicalBytes:      logicalBytes,
		Status:            model.BackupArtifactStatusActive,
		Billable:          backend.Billable,
		BillingClass:      BillingClass(backend),
		Manifest:          manifest,
	}, run.LeaseOwner)
	if err != nil {
		return nil, err
	}
	upload.Commit()
	return []model.BackupArtifact{artifact}, nil
}

func (e FileEngines) RunRegistry(ctx context.Context, run model.BackupRun) (artifacts []model.BackupArtifact, retErr error) {
	if strings.TrimSpace(run.BackendID) == "" {
		return nil, fmt.Errorf("backup_backend_missing: backup backend is not configured")
	}
	backend, objectBackend, err := e.objectBackendForRun(run, "", true)
	if err != nil {
		return nil, err
	}
	version := VersionLabel(run.Version)
	target := model.NormalizeBackupTarget(run.Target)
	target.Type = model.BackupTargetRegistry
	target.Component = firstNonEmptyString(target.Component, "registry")
	baseKey := path.Join("platform", "registry", run.ID)
	uploadRun := run
	uploadRun.Target = target
	upload := NewUpload(uploadRun, objectBackend, e.Store, e.Log)
	defer upload.CleanupOnError(ctx, &retErr)
	if e.Registry.Externalized() {
		manifestKey := baseKey + "/manifest.json"
		manifest := model.NormalizeBackupManifest(model.BackupManifest{
			RunID:             run.ID,
			PolicyID:          run.PolicyID,
			Target:            target,
			Kind:              model.BackupArtifactKindRegistryArchive,
			Version:           version,
			Format:            "externalized-registry-reference",
			ManifestObjectKey: manifestKey,
			Metadata: map[string]string{
				"registry_push_base": e.Registry.PushBase,
				"registry_pull_base": e.Registry.PullBase,
				"registry_mirror":    e.Registry.Mirror,
				"externalized":       "true",
				"backup_strategy":    "external-provider-backup",
			},
			CreatedAt: time.Now().UTC(),
		})
		manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
		if err != nil {
			return nil, err
		}
		sum := sha256.Sum256(manifestBytes)
		sha256sum := hex.EncodeToString(sum[:])
		manifest.SHA256 = sha256sum
		if err := upload.Put(ctx, manifestKey, bytes.NewReader(manifestBytes), int64(len(manifestBytes))); err != nil {
			return nil, fmt.Errorf("upload registry reference manifest: %w", err)
		}
		artifact, err := e.Store.CreateBackupArtifactForRun(model.BackupArtifact{
			RunID:             run.ID,
			PolicyID:          run.PolicyID,
			Target:            target,
			BackendID:         backend.ID,
			Kind:              model.BackupArtifactKindRegistryArchive,
			Version:           version,
			ManifestObjectKey: manifestKey,
			SHA256:            sha256sum,
			SizeBytes:         int64(len(manifestBytes)),
			LogicalBytes:      0,
			Status:            model.BackupArtifactStatusActive,
			Billable:          backend.Billable,
			BillingClass:      BillingClass(backend),
			Manifest:          manifest,
		}, run.LeaseOwner)
		if err != nil {
			return nil, err
		}
		upload.Commit()
		return []model.BackupArtifact{artifact}, nil
	}
	sourceRoot := strings.TrimSpace(os.Getenv("FUGUE_BACKUP_REGISTRY_ROOT"))
	if sourceRoot == "" {
		return nil, fmt.Errorf("registry_source_unavailable: bundled registry backup requires FUGUE_BACKUP_REGISTRY_ROOT to be mounted")
	}
	if gcRunning := strings.TrimSpace(os.Getenv("FUGUE_BACKUP_REGISTRY_GC_RUNNING")); strings.EqualFold(gcRunning, "true") {
		return nil, fmt.Errorf("registry_gc_running: registry backup is blocked while registry GC is running")
	}
	tmpDir, err := os.MkdirTemp("", "fugue-registry-backup-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)
	archivePath := filepath.Join(tmpDir, "registry.tar.gz")
	files, logicalBytes, err := writeFileArchive(sourceRoot, archivePath)
	if err != nil {
		return nil, err
	}
	size, sha256sum, err := fileSizeAndSHA256(archivePath)
	if err != nil {
		return nil, err
	}
	archiveKey := baseKey + "/registry.tar.gz"
	manifestKey := baseKey + "/manifest.json"
	file, err := os.Open(archivePath)
	if err != nil {
		return nil, err
	}
	if err := upload.Put(ctx, archiveKey, file, size); err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("upload registry archive: %w", err)
	}
	_ = file.Close()
	if err := objectBackend.VerifySHA256(ctx, archiveKey, size, sha256sum); err != nil {
		return nil, fmt.Errorf("verify registry archive: %w", err)
	}
	manifest := model.NormalizeBackupManifest(model.BackupManifest{
		RunID:             run.ID,
		PolicyID:          run.PolicyID,
		Target:            target,
		Kind:              model.BackupArtifactKindRegistryArchive,
		Version:           version,
		Format:            "tar+gzip",
		Compression:       "gzip",
		ObjectKey:         archiveKey,
		ManifestObjectKey: manifestKey,
		SizeBytes:         size,
		LogicalBytes:      logicalBytes,
		SHA256:            sha256sum,
		Metadata: map[string]string{
			"backup_strategy":        "file-archive",
			"registry_gc_lease_name": e.Registry.GCLeaseName,
			"gc_coordination":        "blocked-when-FUGUE_BACKUP_REGISTRY_GC_RUNNING=true",
			"source_root":            sourceRoot,
		},
		Files:     files,
		CreatedAt: time.Now().UTC(),
	})
	manifestBytes, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return nil, err
	}
	if err := upload.Put(ctx, manifestKey, bytes.NewReader(manifestBytes), int64(len(manifestBytes))); err != nil {
		return nil, fmt.Errorf("upload registry manifest: %w", err)
	}
	artifact, err := e.Store.CreateBackupArtifactForRun(model.BackupArtifact{
		RunID:             run.ID,
		PolicyID:          run.PolicyID,
		Target:            target,
		BackendID:         backend.ID,
		Kind:              model.BackupArtifactKindRegistryArchive,
		Version:           version,
		ObjectKey:         archiveKey,
		ManifestObjectKey: manifestKey,
		SHA256:            sha256sum,
		SizeBytes:         size,
		LogicalBytes:      logicalBytes,
		Status:            model.BackupArtifactStatusActive,
		Billable:          backend.Billable,
		BillingClass:      BillingClass(backend),
		Manifest:          manifest,
	}, run.LeaseOwner)
	if err != nil {
		return nil, err
	}
	upload.Commit()
	return []model.BackupArtifact{artifact}, nil
}

func (e FileEngines) objectBackendForRun(run model.BackupRun, tenantID string, platformAdmin bool) (model.BackupBackend, *objectstorage.S3Backend, error) {
	backend, err := e.Store.GetBackupBackendForUse(run.BackendID, tenantID, platformAdmin)
	if err != nil {
		return model.BackupBackend{}, nil, err
	}
	objectBackend, err := objectstorage.NewS3Backend(model.BackupBackendAsDataBackend(backend))
	if err != nil {
		return model.BackupBackend{}, nil, err
	}
	return backend, objectBackend, nil
}

func PersistentStorageSpec(app model.App) (*model.AppPersistentStorageSpec, string) {
	if app.Spec.PersistentStorage != nil {
		storage := *app.Spec.PersistentStorage
		return &storage, "persistent_storage"
	}
	if app.Spec.Workspace != nil {
		workspace := *app.Spec.Workspace
		mountPath, err := model.NormalizeAppWorkspaceMountPath(workspace.MountPath)
		if err != nil {
			mountPath = model.DefaultAppWorkspaceMountPath
		}
		storage := model.AppPersistentStorageSpec{
			Mode:             model.AppPersistentStorageModeMovableRWO,
			StoragePath:      workspace.StoragePath,
			StorageSize:      workspace.StorageSize,
			StorageClassName: workspace.StorageClassName,
			ResetToken:       workspace.ResetToken,
			Mounts: []model.AppPersistentStorageMount{{
				Kind: model.AppPersistentStorageMountKindDirectory,
				Path: mountPath,
				Mode: 0o755,
			}},
		}
		return &storage, "workspace"
	}
	return nil, ""
}

func PersistentStorageSourceRoot(app model.App) (string, bool) {
	root := strings.TrimSpace(os.Getenv("FUGUE_BACKUP_PERSISTENT_STORAGE_ROOT"))
	if root == "" {
		return "", false
	}
	replacements := map[string]string{
		"{tenant_id}":  app.TenantID,
		"{project_id}": app.ProjectID,
		"{app_id}":     app.ID,
		"{app_name}":   app.Name,
	}
	for key, value := range replacements {
		root = strings.ReplaceAll(root, key, value)
	}
	return filepath.Clean(root), true
}

func writeFileArchive(sourceRoot, archivePath string) ([]model.BackupManifestFile, int64, error) {
	sourceRoot = filepath.Clean(sourceRoot)
	out, err := os.Create(archivePath)
	if err != nil {
		return nil, 0, err
	}
	defer out.Close()
	gw := gzip.NewWriter(out)
	defer gw.Close()
	tw := tar.NewWriter(gw)
	defer tw.Close()
	var files []model.BackupManifestFile
	var logicalBytes int64
	err = filepath.WalkDir(sourceRoot, func(current string, entry os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if current == sourceRoot {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(sourceRoot, current)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if rel == "." || rel == "" {
			return nil
		}
		linkTarget := ""
		if info.Mode()&os.ModeSymlink != 0 {
			linkTarget, _ = os.Readlink(current)
		}
		header, err := tar.FileInfoHeader(info, linkTarget)
		if err != nil {
			return err
		}
		header.Name = rel
		if err := tw.WriteHeader(header); err != nil {
			return err
		}
		manifestFile := model.BackupManifestFile{
			Path:  rel,
			Size:  info.Size(),
			MTime: info.ModTime().UTC(),
		}
		switch {
		case entry.Type().IsDir():
			manifestFile.Kind = "directory"
		case info.Mode()&os.ModeSymlink != 0:
			manifestFile.Kind = "symlink"
		case info.Mode().IsRegular():
			manifestFile.Kind = "file"
			file, err := os.Open(current)
			if err != nil {
				return err
			}
			hasher := sha256.New()
			written, copyErr := io.Copy(io.MultiWriter(tw, hasher), file)
			closeErr := file.Close()
			if copyErr != nil {
				return copyErr
			}
			if closeErr != nil {
				return closeErr
			}
			if written != info.Size() {
				return fmt.Errorf("archive file %s wrote %d bytes, expected %d", rel, written, info.Size())
			}
			logicalBytes += written
			manifestFile.SHA256 = hex.EncodeToString(hasher.Sum(nil))
		default:
			manifestFile.Kind = "special"
		}
		files = append(files, manifestFile)
		return nil
	})
	if err != nil {
		return nil, 0, err
	}
	return files, logicalBytes, nil
}

func CSIVolumeSnapshotSupported() bool {
	value := strings.TrimSpace(strings.ToLower(os.Getenv("FUGUE_BACKUP_CSI_VOLUME_SNAPSHOT_SUPPORTED")))
	return value == "1" || value == "true" || value == "yes"
}

func StorageSupportsPVCClone(storage model.AppPersistentStorageSpec) bool {
	mode := strings.TrimSpace(storage.Mode)
	return mode == model.AppPersistentStorageModeDedicatedPVC || mode == model.AppPersistentStorageModeMovableRWO
}

func (c RegistryConfig) Externalized() bool {
	for _, value := range []string{c.PushBase, c.PullBase, c.Mirror} {
		if looksBundledRegistryEndpoint(value) {
			return false
		}
	}
	return strings.TrimSpace(c.PushBase) != "" || strings.TrimSpace(c.PullBase) != "" || strings.TrimSpace(c.Mirror) != ""
}

func looksBundledRegistryEndpoint(raw string) bool {
	value := strings.TrimSpace(strings.ToLower(raw))
	if value == "" {
		return false
	}
	return strings.Contains(value, "svc.cluster.local") ||
		strings.Contains(value, "fugue-registry") ||
		strings.Contains(value, "registry.fugue.internal") ||
		strings.HasPrefix(value, "127.") ||
		strings.HasPrefix(value, "localhost") ||
		strings.HasPrefix(value, "10.") ||
		strings.HasPrefix(value, "100.64.")
}

func fileSizeAndSHA256(path string) (int64, string, error) {
	file, err := os.Open(path)
	if err != nil {
		return 0, "", err
	}
	defer file.Close()
	hash := sha256.New()
	size, err := io.Copy(hash, file)
	if err != nil {
		return 0, "", err
	}
	return size, hex.EncodeToString(hash.Sum(nil)), nil
}
