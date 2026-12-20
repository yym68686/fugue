package backupworker

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"os"
	"path"
	"path/filepath"
	"slices"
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
	BackupBackendReader
}

type FileEngines struct {
	ServiceSnapshot func(context.Context, model.BackupRun, model.App) ([]model.BackupArtifact, error)
	Store           FileEngineStore
	Log             *log.Logger
	Registry        RegistryConfig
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
	target, engine, err := ResolveEngine(run.Target, run.Target.Engine, run.Target.RemoteSnapshotRequired)
	if err != nil {
		return nil, err
	}
	if engine == model.BackupEngineLonghornSnapshot {
		if e.ServiceSnapshot == nil || run.Target.Engine != engine {
			return nil, SnapshotUnsupported()
		}
		return e.ServiceSnapshot(ctx, run, app)
	}
	if run.TenantID != app.TenantID || run.ProjectID != app.ProjectID || run.AppID != app.ID ||
		target.AppID != "" && target.AppID != app.ID || target.ProjectID != "" && target.ProjectID != app.ProjectID ||
		target.TenantID != "" && target.TenantID != app.TenantID {
		return nil, SourceChanged()
	}
	if target.ProtectionRequirement != "" || app.Spec.PersistentStorage.UsesProjectQuota() {
		return nil, Block("backup_quiescence_unverified", "This directory lacks a verified offline view.", "Verify write isolation and a private staging mount before archiving.")
	}
	storage, storageKind := PersistentStorageSpec(app)
	if storage == nil {
		return nil, fmt.Errorf("persistent_storage_missing: app has no persistent storage or workspace backup target")
	}
	sourceRoot, ok := PersistentStorageSourceRoot(app)
	if !ok {
		return nil, fmt.Errorf("persistent_storage_source_unavailable: FUGUE_BACKUP_PERSISTENT_STORAGE_ROOT is not mounted for the file-level worker")
	}
	info, err := os.Lstat(sourceRoot)
	if err != nil {
		return nil, fmt.Errorf("stat persistent storage source: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("persistent_storage_source_invalid: %s is not a directory", sourceRoot)
	}
	backend, objectBackend, err := e.objectBackendForRun(ctx, run, app.TenantID, false)
	if err != nil {
		return nil, err
	}
	tmpDir, err := os.MkdirTemp("", "fugue-persistent-storage-backup-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)
	archivePath := filepath.Join(tmpDir, "persistent-storage.tar.gz")
	files, logicalBytes, err := writeFileArchive(ctx, sourceRoot, archivePath, serviceArchiveLimits)
	if err != nil {
		return nil, err
	}
	size, sha256sum, err := fileSizeAndSHA256(archivePath)
	if err != nil {
		return nil, err
	}
	version := VersionLabel(run.Version)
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
	backend, objectBackend, err := e.objectBackendForRun(ctx, run, "", true)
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
	files, logicalBytes, err := writeFileArchive(ctx, sourceRoot, archivePath, archiveLimits{})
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

func (e FileEngines) objectBackendForRun(ctx context.Context, run model.BackupRun, tenantID string, platformAdmin bool) (model.BackupBackend, *objectstorage.S3Backend, error) {
	backend, err := e.Store.BackupBackendForClaim(ctx, run, tenantID, platformAdmin)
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
	// A bare legacy root only belongs to an explicitly bound application.
	// Resolve app identity by ID. Names alone may be reused across projects.
	if app.ID == "" || !filepath.IsAbs(root) || filepath.Clean(root) != root ||
		(!slices.Contains(strings.Split(filepath.ToSlash(root), "/"), "{app_id}") &&
			strings.TrimSpace(os.Getenv("FUGUE_BACKUP_PERSISTENT_STORAGE_APP_ID")) != app.ID) {
		return "", false
	}
	replacements := map[string]string{
		"{tenant_id}":  app.TenantID,
		"{project_id}": app.ProjectID,
		"{app_id}":     app.ID,
		"{app_name}":   app.Name,
	}
	for key, value := range replacements {
		if !strings.Contains(root, key) {
			continue
		}
		if value == "" || value == "." || value == ".." || strings.ContainsAny(value, "/\\{}") {
			return "", false
		}
		root = strings.ReplaceAll(root, key, value)
	}
	if root == string(filepath.Separator) || strings.ContainsAny(root, "{}") {
		return "", false
	}
	return root, true
}

// Bound both the compressed scratch file and pre-compression work. The
// independent registry export retains its existing storage contract.
type archiveLimits struct {
	entries                                              int
	fileBytes, logicalBytes, manifestBytes, scratchBytes int64
}

var serviceArchiveLimits = archiveLimits{entries: 100000, fileBytes: 8 << 30, logicalBytes: 32 << 30, manifestBytes: 16 << 20, scratchBytes: 4 << 30}
var errArchiveLimit = errors.New("file archive exceeds the verified size or entry limit")

type scratchWriter struct {
	io.Writer
	left int64
}

func (w *scratchWriter) Write(b []byte) (int, error) {
	if int64(len(b)) > w.left {
		return 0, errArchiveLimit
	}
	n, err := w.Writer.Write(b)
	w.left -= int64(n)
	return n, err
}

// fs.WalkDir normally reads an entire directory before invoking a callback.
// Stop one entry beyond the budget even for a single very wide directory.
type archiveFS struct {
	fs.FS
	left int
}

func (a *archiveFS) ReadDir(dir string) ([]fs.DirEntry, error) {
	file, err := a.Open(dir)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	reader, ok := file.(fs.ReadDirFile)
	if !ok {
		return nil, fs.ErrInvalid
	}
	entries, err := reader.ReadDir(a.left + 1)
	if err != nil && err != io.EOF {
		return nil, err
	}
	if len(entries) > a.left {
		return nil, errArchiveLimit
	}
	a.left -= len(entries)
	slices.SortFunc(entries, func(x, y fs.DirEntry) int { return strings.Compare(x.Name(), y.Name()) })
	return entries, nil
}

func writeFileArchive(ctx context.Context, sourceRoot, archivePath string, limits archiveLimits) (_ []model.BackupManifestFile, _ int64, retErr error) {
	sourceRoot = filepath.Clean(sourceRoot)
	root, err := os.OpenRoot(sourceRoot)
	if err != nil {
		return nil, 0, err
	}
	defer root.Close()
	out, err := os.OpenFile(archivePath, os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0600)
	if err != nil {
		return nil, 0, err
	}
	defer func() { retErr = errors.Join(retErr, out.Close()) }()
	var dst io.Writer = out
	tree := root.FS()
	if limits.entries > 0 {
		dst = &scratchWriter{out, limits.scratchBytes}
		tree = &archiveFS{tree, limits.entries}
	}
	gw := gzip.NewWriter(dst)
	defer func() { retErr = errors.Join(retErr, gw.Close()) }()
	tw := tar.NewWriter(gw)
	defer func() { retErr = errors.Join(retErr, tw.Close()) }()
	var files []model.BackupManifestFile
	var logicalBytes int64
	var manifestBytes int64
	err = fs.WalkDir(tree, ".", func(current string, entry os.DirEntry, walkErr error) error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if walkErr != nil {
			return walkErr
		}
		if current == "." {
			return nil
		}
		info, err := entry.Info()
		if err != nil {
			return err
		}
		rel := current
		if limits.entries > 0 {
			if !fs.ValidPath(rel) || strings.Count(rel, "/") > 128 || info.Size() < 0 || (!info.IsDir() && !info.Mode().IsRegular() && info.Mode()&os.ModeSymlink == 0) {
				return errors.New("unsupported file type or path in service archive")
			}
			if info.Mode().IsRegular() && (info.Size() > limits.fileBytes || info.Size() > limits.logicalBytes-logicalBytes) {
				return errArchiveLimit
			}
		}
		linkTarget := ""
		if info.Mode()&os.ModeSymlink != 0 {
			linkTarget, err = root.Readlink(current)
			if err != nil {
				return err
			}
			if limits.entries > 0 && (filepath.IsAbs(linkTarget) || !filepath.IsLocal(filepath.Join(filepath.Dir(current), linkTarget))) {
				return errors.New("link leaves service archive")
			}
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
			file, err := root.Open(current)
			if err != nil {
				return err
			}
			actual, statErr := file.Stat()
			if statErr != nil || !actual.Mode().IsRegular() || !os.SameFile(info, actual) || actual.Size() != info.Size() {
				file.Close()
				return errors.New("source changed while preparing file archive")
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
		if limits.entries > 0 {
			encoded, err := json.Marshal(manifestFile)
			if err != nil {
				return err
			}
			manifestBytes += int64(len(encoded)) + 1
			if manifestBytes > limits.manifestBytes {
				return errArchiveLimit
			}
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
