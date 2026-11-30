// Package dataworkspacemigration coordinates data workspace backend transfers.
package dataworkspacemigration

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

const copyConcurrency = 16

type Repository interface {
	GetDataBackendForUse(id, tenant string, platformAdmin bool) (model.DataBackend, error)
	ListDataSnapshots(workspaceID string, includeDeleted bool) ([]model.DataSnapshot, error)
	StartDataBackendMigration(model.DataTransfer) (model.DataTransfer, error)
	UpdateDataBackendMigrationProgress(model.DataTransfer) (model.DataTransfer, error)
	CompleteDataBackendMigration(workspace model.DataWorkspace, transfer model.DataTransfer, cutover bool, snapshotIDs []string) (model.DataTransfer, error)
	RollbackDataBackendMigration(workspace model.DataWorkspace, transferID string) (model.DataWorkspace, model.DataTransfer, error)
}

type Objects interface {
	Head(context.Context, string) (size int64, exists bool, err error)
	Get(context.Context, string) (io.ReadCloser, int64, error)
	Put(context.Context, string, io.Reader, int64) error
}

type Service struct {
	Repository Repository
	Open       func(model.DataBackend) (Objects, error)
}

func (s Service) Migrate(ctx context.Context, workspace model.DataWorkspace, targetID string, dryRun, cutover bool) (model.DataTransfer, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	source, err := s.Repository.GetDataBackendForUse(workspace.StorageBackendID, workspace.TenantID, false)
	if err != nil {
		return model.DataTransfer{}, err
	}
	target, err := s.Repository.GetDataBackendForUse(targetID, workspace.TenantID, false)
	if err != nil {
		return model.DataTransfer{}, err
	}
	if source.ID == target.ID {
		return model.DataTransfer{}, storecontract.ErrInvalidInput
	}
	sourceObjects, err := s.Open(source)
	if err != nil {
		return model.DataTransfer{}, err
	}
	targetObjects, err := s.Open(target)
	if err != nil {
		return model.DataTransfer{}, err
	}
	snapshots, err := s.Repository.ListDataSnapshots(workspace.ID, false)
	if err != nil {
		return model.DataTransfer{}, err
	}
	manifest, err := uniqueFiles(snapshots)
	if err != nil {
		return model.DataTransfer{}, err
	}
	transfer, err := s.Repository.StartDataBackendMigration(model.DataTransfer{
		WorkspaceID: workspace.ID, Direction: model.DataTransferDirectionMigrate,
		Status: model.DataTransferStatusRunning, Source: source.ID, Target: target.ID,
		Manifest: manifest, BytesTotal: manifest.TotalBytes, FilesTotal: manifest.FileCount,
	})
	if err != nil {
		return model.DataTransfer{}, err
	}
	now := time.Now().UTC()
	transfer.StartedAt = &now
	if dryRun {
		transfer.Message = "dry-run"
	} else if err := s.copyFiles(ctx, &transfer, manifest.Entries, sourceObjects, targetObjects); err != nil {
		return s.fail(transfer, err)
	}
	finished := time.Now().UTC()
	completed := transfer
	completed.Status = model.DataTransferStatusCompleted
	completed.FinishedAt = &finished
	var snapshotIDs []string
	if cutover && !dryRun {
		snapshotIDs = make([]string, 0, len(snapshots))
		for _, snapshot := range snapshots {
			snapshotIDs = append(snapshotIDs, snapshot.ID)
		}
	}
	updated, err := s.Repository.CompleteDataBackendMigration(workspace, completed, cutover && !dryRun, snapshotIDs)
	if errors.Is(err, storecontract.ErrConflict) || errors.Is(err, storecontract.ErrNotFound) {
		return s.fail(transfer, err)
	}
	return updated, err
}

func (s Service) Rollback(workspace model.DataWorkspace, transferID string) (model.DataWorkspace, model.DataTransfer, error) {
	return s.Repository.RollbackDataBackendMigration(workspace, strings.TrimSpace(transferID))
}

func uniqueFiles(snapshots []model.DataSnapshot) (model.DataManifest, error) {
	var manifest model.DataManifest
	type object struct {
		digest string
		size   int64
	}
	seen := map[string]object{}
	for _, snapshot := range snapshots {
		for _, entry := range snapshot.Manifest.Entries {
			if entry.Kind != model.DataManifestEntryKindFile || strings.TrimSpace(entry.SHA256) == "" {
				continue
			}
			key := strings.TrimSpace(entry.ObjectKey)
			if key == "" {
				key = model.DataObjectKey(entry.SHA256)
			}
			identity := object{digest: strings.ToLower(strings.TrimSpace(entry.SHA256)), size: entry.Size}
			if previous, exists := seen[key]; exists {
				if previous != identity {
					return model.DataManifest{}, fmt.Errorf("%w: conflicting workspace snapshot content for object %q", storecontract.ErrConflict, key)
				}
				continue
			}
			seen[key] = identity
			manifest.Entries = append(manifest.Entries, entry)
		}
	}
	return model.NormalizeDataManifest(manifest), nil
}

func (s Service) copyFiles(ctx context.Context, transfer *model.DataTransfer, files []model.DataManifestEntry, source, target Objects) error {
	copyCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	jobs := make(chan model.DataManifestEntry)
	var progress sync.Mutex
	var workers sync.WaitGroup
	for range min(copyConcurrency, len(files)) {
		workers.Go(func() {
			for entry := range jobs {
				if err := copyObject(copyCtx, source, target, entry); err != nil {
					cancel(err)
					return
				}
				progress.Lock()
				next := *transfer
				next.BytesDone += entry.Size
				next.FilesDone++
				updated, err := s.Repository.UpdateDataBackendMigrationProgress(next)
				if err == nil {
					*transfer = updated
				}
				progress.Unlock()
				if err != nil {
					cancel(err)
					return
				}
			}
		})
	}
dispatch:
	for _, entry := range files {
		select {
		case <-copyCtx.Done():
			break dispatch
		case jobs <- entry:
		}
	}
	close(jobs)
	workers.Wait()
	return context.Cause(copyCtx)
}

func copyObject(ctx context.Context, source, target Objects, entry model.DataManifestEntry) error {
	key := strings.TrimSpace(entry.ObjectKey)
	if key == "" {
		key = model.DataObjectKey(entry.SHA256)
	}
	_, exists, err := target.Head(ctx, key)
	if err != nil {
		return err
	}
	if !exists {
		body, size, err := source.Get(ctx, key)
		if err != nil {
			return err
		}
		putErr := target.Put(ctx, key, body, size)
		closeErr := body.Close()
		if putErr != nil {
			return putErr
		}
		if closeErr != nil {
			return closeErr
		}
	}
	size, verified, err := target.Head(ctx, key)
	if err != nil {
		return err
	}
	if !verified {
		return fmt.Errorf("target object missing after migration: %s", key)
	}
	if entry.Size >= 0 && size != entry.Size {
		return fmt.Errorf("target object size mismatch after migration for %s: got %d expected %d", key, size, entry.Size)
	}
	return nil
}

func (s Service) fail(transfer model.DataTransfer, cause error) (model.DataTransfer, error) {
	finished := time.Now().UTC()
	transfer.Status = model.DataTransferStatusFailed
	transfer.ErrorCode = "backend_migration_failed"
	transfer.ErrorMessage = cause.Error()
	transfer.FinishedAt = &finished
	updated, err := s.Repository.UpdateDataBackendMigrationProgress(transfer)
	if err != nil {
		return model.DataTransfer{}, err
	}
	return updated, cause
}
