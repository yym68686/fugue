package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
)

// WithCleanup prevents overlapping worker sweeps and uses the same locks
// as the legacy API and ownership transfer. Effects are idempotent deletions.
func (w *BackupExecutionWorker) WithCleanup(ctx context.Context, lock string, cleanup func(context.Context) error) (bool, error) {
	if cleanup == nil {
		return false, ErrInvalidInput
	}
	switch lock {
	case BackupArtifactGCLock, BackupFailedRunObjectGCLock, BackupLonghornErrorGCLock:
	default:
		return false, ErrInvalidInput
	}
	conn, err := w.db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var held bool
	if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, lock).Scan(&held); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, err
	}
	if !held {
		return false, nil
	}
	defer releaseBackupExecutionLock(conn, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, lock)
	owned, err := workerOwnsBackupExecution(ctx, conn)
	if err != nil || !owned {
		return false, err
	}
	sweep, stop := context.WithCancelCause(ctx)
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sweep.Done():
				return
			case <-ticker.C:
				probe, cancel := context.WithTimeout(sweep, time.Second)
				err := conn.PingContext(probe)
				cancel()
				if err != nil {
					stop(fmt.Errorf("backup cleanup lock connection lost: %w", err))
					return
				}
			}
		}
	}()
	defer func() {
		stop(nil)
		<-checked
	}()
	if err := cleanup(sweep); err != nil {
		return true, err
	}
	return true, context.Cause(sweep)
}

func (w *BackupExecutionWorker) ListBackupArtifactCleanupCandidates(filter BackupArtifactCleanupFilter) ([]model.BackupArtifact, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := w.db.QueryContext(ctx, `SELECT `+backupArtifactReturningColumns()+` FROM fugue_backup_execution.cleanup_artifacts_v1($1,$2,$3)`, filter.Before, filter.Kind, filter.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var artifacts []model.BackupArtifact
	for rows.Next() {
		artifact, err := scanBackupArtifact(rows)
		if err != nil {
			return nil, err
		}
		artifacts = append(artifacts, artifact)
	}
	return artifacts, rows.Err()
}

func (w *BackupExecutionWorker) ListFailedBackupRunObjectCleanupCandidates(filter BackupRunObjectCleanupFilter) ([]model.BackupRun, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := w.db.QueryContext(ctx, `SELECT `+backupRunReturningColumns()+` FROM fugue_backup_execution.cleanup_runs_v1($1,$2)`, filter.Before, filter.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var runs []model.BackupRun
	for rows.Next() {
		run, err := scanBackupRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

func (w *BackupExecutionWorker) MarkBackupArtifactPhysicalDeleted(id string, at time.Time) error {
	return w.recordCleanup(`SELECT fugue_backup_execution.record_artifact_cleanup_v1($1,$2,$3)`, id, at, "")
}

func (w *BackupExecutionWorker) RecordBackupArtifactPhysicalCleanupFailure(id string, at time.Time, message string) error {
	return w.recordCleanup(`SELECT fugue_backup_execution.record_artifact_cleanup_v1($1,$2,$3)`, id, at, cleanupFailure(message))
}

func (w *BackupExecutionWorker) MarkBackupRunObjectsCleaned(id string, at time.Time) error {
	return w.recordCleanup(`SELECT fugue_backup_execution.record_run_cleanup_v1($1,$2,$3)`, id, at, "")
}

func (w *BackupExecutionWorker) RecordBackupRunObjectCleanupFailure(id string, at time.Time, message string) error {
	return w.recordCleanup(`SELECT fugue_backup_execution.record_run_cleanup_v1($1,$2,$3)`, id, at, cleanupFailure(message))
}

func cleanupFailure(message string) string {
	if strings.TrimSpace(message) == "" {
		return "backup cleanup failed"
	}
	return message
}

func (w *BackupExecutionWorker) recordCleanup(query, id string, at time.Time, message string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var changed bool
	if err := w.db.QueryRowContext(ctx, query, id, at, message).Scan(&changed); err != nil {
		return err
	}
	if !changed {
		return ErrConflict
	}
	return nil
}

func (w *BackupExecutionWorker) LonghornBackupHasOtherReferences(artifact model.BackupArtifact) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var referenced bool
	if err := w.db.QueryRowContext(ctx, `SELECT referenced FROM fugue_backup_execution.longhorn_cleanup_references_v1($1) referenced WHERE referenced IS NOT NULL`, artifact.ID).Scan(&referenced); err != nil {
		return true, err
	}
	return referenced, nil
}

func (w *BackupExecutionWorker) BackendForArtifactCleanup(ctx context.Context, artifact model.BackupArtifact) (model.BackupBackend, error) {
	return w.backendForCleanup(ctx, "artifact", artifact.ID, artifact.BackendID)
}

func (w *BackupExecutionWorker) BackendForRunCleanup(ctx context.Context, run model.BackupRun) (model.BackupBackend, error) {
	return w.backendForCleanup(ctx, "run", run.ID, run.BackendID)
}

func (w *BackupExecutionWorker) backendForCleanup(ctx context.Context, kind, id, backendID string) (model.BackupBackend, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	row := w.db.QueryRowContext(ctx, `SELECT backend,secret_id,credential_revision,sealed_credential,needs_envelope FROM fugue_backup_execution.cleanup_backend_v1($1,$2)`, kind, id)
	return w.decodeBackendCredential(row, backendID, "", true)
}

// VerifyCleanupCapabilities fails before enabling a worker whose database
// adapter is incomplete. The owner is still verified on every sweep.
func (w *BackupExecutionWorker) VerifyCleanupCapabilities(ctx context.Context) error {
	var installed bool
	err := w.db.QueryRowContext(ctx, `SELECT has_function_privilege('fugue_backup_execution.cleanup_artifacts_v1(timestamptz,text,integer)','EXECUTE')
AND has_function_privilege('fugue_backup_execution.cleanup_runs_v1(timestamptz,integer)','EXECUTE')
AND has_function_privilege('fugue_backup_execution.cleanup_backend_v1(text,text)','EXECUTE')
AND has_function_privilege('fugue_backup_execution.record_artifact_cleanup_v1(text,timestamptz,text)','EXECUTE')
AND has_function_privilege('fugue_backup_execution.record_run_cleanup_v1(text,timestamptz,text)','EXECUTE')
AND has_function_privilege('fugue_backup_execution.longhorn_cleanup_references_v1(text)','EXECUTE')
AND has_function_privilege('fugue_backup_execution.record_scan_v1(text)','EXECUTE')`).Scan(&installed)
	if err != nil || !installed {
		return fmt.Errorf("backup cleanup database capabilities unavailable")
	}
	return nil
}

// RecordScan persists a successful queue scan and identifies the worker Pod
// responsible for it. It has no write effect while the API is the owner.
func (w *BackupExecutionWorker) RecordScan(ctx context.Context, podUID string) (time.Time, error) {
	var scanned sql.NullTime
	if err := w.db.QueryRowContext(ctx, `SELECT fugue_backup_execution.record_scan_v1($1)`, podUID).Scan(&scanned); err != nil {
		return time.Time{}, err
	}
	if !scanned.Valid {
		return time.Time{}, ErrConflict
	}
	return scanned.Time, nil
}
