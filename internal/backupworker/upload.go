package backupworker

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"log"
	"os/exec"
	"path"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
)

// UploadBackend works with logical object names relative to the configured backend prefix.
type UploadBackend interface {
	PutObject(context.Context, string, io.Reader, int64) error
	PutObjectStream(context.Context, string, io.Reader, int64) error
	DeleteLogicalObjects(context.Context, []string) error
	VerifySHA256(context.Context, string, int64, string) error
}

type ArtifactLookup interface {
	BackupArtifactExistsForRun(string) (bool, error)
}

// Upload tracks objects written for one run until its durable artifact exists.
type Upload struct {
	artifacts ArtifactLookup
	logger    *log.Logger
	run       model.BackupRun
	backend   UploadBackend
	keys      []string
	committed bool
}

func NewUpload(run model.BackupRun, backend UploadBackend, artifacts ArtifactLookup, logger *log.Logger) *Upload {
	return &Upload{run: run, backend: backend, artifacts: artifacts, logger: logger}
}

func (tx *Upload) Put(ctx context.Context, key string, body io.Reader, size int64) error {
	if tx == nil || tx.backend == nil {
		return fmt.Errorf("backup object backend is not configured")
	}
	key = strings.Trim(strings.TrimSpace(key), "/")
	if !ObjectKeyAllowed(tx.run, key) {
		return fmt.Errorf("backup upload object key is not scoped to its run")
	}
	tx.keys = append(tx.keys, key)
	return tx.backend.PutObject(ctx, key, body, size)
}

func (tx *Upload) Commit() {
	if tx != nil {
		tx.committed = true
	}
}

func (tx *Upload) CleanupOnError(ctx context.Context, retErr *error) {
	if tx == nil || tx.committed || retErr == nil || *retErr == nil || len(tx.keys) == 0 {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	// Once the execution is canceled, deferred deletion belongs to the
	// durable cleanup loop. It must not race a replacement attempt.
	if ctx.Err() != nil {
		return
	}
	for _, key := range tx.keys {
		if !ObjectKeyAllowed(tx.run, key) {
			*retErr = errors.Join(*retErr, fmt.Errorf("backup cleanup refused an unsafe object key"))
			return
		}
	}
	if tx.artifacts != nil {
		exists, err := tx.artifacts.BackupArtifactExistsForRun(tx.run.ID)
		if err != nil {
			*retErr = errors.Join(*retErr, fmt.Errorf("check backup artifact before cleanup: %w", err))
			return
		}
		if exists {
			return
		}
	}
	cleanupCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	if err := tx.backend.DeleteLogicalObjects(cleanupCtx, tx.keys); err != nil {
		if tx.logger != nil {
			tx.logger.Printf("backup run %s uploaded-object cleanup failed: %v", tx.run.ID, err)
		}
		*retErr = errors.Join(*retErr, fmt.Errorf("cleanup uploaded backup objects: %w", err))
		return
	}
	if tx.logger != nil {
		tx.logger.Printf("backup run %s uploaded-object cleanup completed objects=%d", tx.run.ID, len(tx.keys))
	}
}

func (tx *Upload) StreamPGDump(ctx context.Context, executable, databaseURL, key string) (int64, string, error) {
	if tx == nil || tx.backend == nil || !ObjectKeyAllowed(tx.run, key) {
		return 0, "", fmt.Errorf("backup stream is not scoped to its run")
	}
	tx.keys = append(tx.keys, key)
	producerCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	reader, writer := io.Pipe()
	defer reader.Close()
	cmd := exec.CommandContext(producerCtx, executable, "--format=custom", "--no-owner", "--no-privileges", databaseURL)
	cmd.Stdout = writer
	stderr := &backupLimitedOutput{limit: 4096}
	cmd.Stderr = stderr
	cmd.WaitDelay = 5 * time.Second
	finished := make(chan error, 1)
	go func() {
		err := cmd.Run()
		if err != nil {
			err = fmt.Errorf("pg_dump failed: %w: %s", errors.Join(err, producerCtx.Err()), strings.TrimSpace(stderr.String()))
		}
		_ = writer.CloseWithError(err)
		finished <- err
	}()
	digest := sha256.New()
	count := &dumpCountingReader{reader: io.TeeReader(reader, digest)}
	err := tx.backend.PutObjectStream(ctx, key, count, objectstorage.MultipartPartSize)
	if err != nil {
		cancel()
		_ = reader.CloseWithError(err)
	}
	producerErr := <-finished
	if err != nil || producerErr != nil {
		return 0, "", errors.Join(err, producerErr)
	}
	return count.size, hex.EncodeToString(digest.Sum(nil)), nil
}

type dumpCountingReader struct {
	reader io.Reader
	size   int64
}

func (r *dumpCountingReader) Read(p []byte) (int, error) {
	n, err := r.reader.Read(p)
	r.size += int64(n)
	return n, err
}

type backupLimitedOutput struct {
	bytes.Buffer
	limit int
}

func (b *backupLimitedOutput) Write(p []byte) (int, error) {
	n := len(p)
	if remaining := b.limit - b.Len(); remaining > 0 {
		if len(p) > remaining {
			p = p[:remaining]
		}
		_, _ = b.Buffer.Write(p)
	}
	return n, nil
}

func ObjectKeyAllowed(run model.BackupRun, key string) bool {
	canonicalKey := strings.Trim(strings.TrimSpace(key), "/")
	if key != canonicalKey || key == "" || strings.ContainsRune(key, '\x00') || path.Clean(key) != key {
		return false
	}
	parts := strings.Split(key, "/")
	runID := strings.TrimSpace(run.ID)
	if run.ID != runID || !backupObjectPathSegmentAllowed(runID) {
		return false
	}
	allowedFilename := func(value string, names ...string) bool {
		for _, name := range names {
			if value == name {
				return true
			}
		}
		return false
	}
	target := model.NormalizeBackupTarget(run.Target)
	switch model.NormalizeBackupTargetType(target.Type) {
	case model.BackupTargetControlPlaneDatabase:
		return len(parts) == 7 && parts[0] == "control-plane" && parts[5] == runID && allowedFilename(parts[6], "control-plane.dump", "manifest.json") && numericPathPart(parts[1], 4) && numericPathPart(parts[2], 2) && numericPathPart(parts[3], 2) && numericPathPart(parts[4], 2)
	case model.BackupTargetAppDatabase:
		tenantID := firstNonEmptyString(run.TenantID, target.TenantID)
		projectID := firstNonEmptyString(run.ProjectID, target.ProjectID)
		appID := firstNonEmptyString(run.AppID, target.AppID)
		if !backupObjectPathSegmentAllowed(tenantID) || !backupObjectPathSegmentAllowed(projectID) || !backupObjectPathSegmentAllowed(appID) {
			return false
		}
		base := path.Join("apps", tenantID, projectID, appID, runID)
		return key == path.Join(base, "database.dump") || key == path.Join(base, "manifest.json")
	case model.BackupTargetPersistentStorage:
		tenantID := firstNonEmptyString(run.TenantID, target.TenantID)
		projectID := firstNonEmptyString(run.ProjectID, target.ProjectID)
		appID := firstNonEmptyString(run.AppID, target.AppID)
		if !backupObjectPathSegmentAllowed(tenantID) || !backupObjectPathSegmentAllowed(projectID) || !backupObjectPathSegmentAllowed(appID) {
			return false
		}
		base := path.Join("apps", tenantID, projectID, appID, runID, "persistent-storage")
		return key == path.Join(base, "persistent-storage.tar.gz") || key == path.Join(base, "manifest.json")
	case model.BackupTargetDataWorkspace:
		workspaceID := firstNonEmptyString(target.WorkspaceID, target.Name)
		tenantID := firstNonEmptyString(run.TenantID, target.TenantID)
		projectID := firstNonEmptyString(run.ProjectID, target.ProjectID)
		if !backupObjectPathSegmentAllowed(tenantID) || !backupObjectPathSegmentAllowed(projectID) || !backupObjectPathSegmentAllowed(workspaceID) {
			return false
		}
		base := path.Join("data-workspaces", tenantID, projectID, workspaceID, runID)
		return key == path.Join(base, "manifest.json")
	case model.BackupTargetRegistry:
		base := path.Join("platform", "registry", runID)
		return key == path.Join(base, "registry.tar.gz") || key == path.Join(base, "manifest.json")
	default:
		return false
	}
}

func backupObjectPathSegmentAllowed(value string) bool {
	return value != "" && value == strings.TrimSpace(value) && value != "." && value != ".." && !strings.Contains(value, "/") && !strings.ContainsRune(value, '\x00')
}

func numericPathPart(value string, width int) bool {
	if len(value) != width {
		return false
	}
	for _, r := range value {
		if r < '0' || r > '9' {
			return false
		}
	}
	return true
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if value = strings.TrimSpace(value); value != "" {
			return value
		}
	}
	return ""
}
