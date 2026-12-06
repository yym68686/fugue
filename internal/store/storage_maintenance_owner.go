package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/storagemaintenance"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/backupfence"
	"fugue/internal/store/internal/backuppg"
)

const (
	storageMaintenanceLock     = "fugue-storage-maintenance-v1"
	storageMaintenanceOwnerKey = "storage-maintenance-writer/v1"
)

// APIStorageMaintenanceQueue binds the runner's queue changes and recovery
// effects to the exact session that admitted the pass.
type APIStorageMaintenanceQueue struct {
	*Store
	ctx           context.Context
	conn          *sql.Conn
	includeBackup bool
}

// WithAPIStorageMaintenance runs the API workspace lane and, until transfer,
// the backup lane. A handoff must acquire the legacy API lock while changing
// either owner. Foreground submission and reads do not use this gate.
func (s *Store) WithAPIStorageMaintenance(ctx context.Context, run func(APIStorageMaintenanceQueue, bool) error) error {
	return s.withAPIStorageMaintenance(ctx, true, run)
}

// WithAPIWorkspaceMaintenance admits the workspace lane alone. Its queue
// cannot schedule, claim or advance a backup job even if the owner changes.
func (s *Store) WithAPIWorkspaceMaintenance(ctx context.Context, run func(APIStorageMaintenanceQueue, bool) error) error {
	return s.withAPIStorageMaintenance(ctx, false, run)
}

func (s *Store) withAPIStorageMaintenance(ctx context.Context, allowBackup bool, run func(APIStorageMaintenanceQueue, bool) error) error {
	if run == nil {
		return ErrInvalidInput
	}
	if err := s.ensureDatabaseReady(); err != nil {
		return err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	locked, release, err := backupfence.TryMaintenanceLock(ctx, conn, storageMaintenanceLock, false)
	if err != nil || !locked {
		return err
	}
	defer release()
	workspaceAPI, err := storageMaintenanceOwnedByAPI(ctx, conn, storageMaintenanceOwnerKey)
	if err != nil || !workspaceAPI {
		return err
	}
	var backupAPI bool
	var backupErr error
	if allowBackup {
		backupAPI, backupErr = storageMaintenanceOwnedByAPI(ctx, conn, backupfence.MaintenanceOwnerKey)
	}
	queue := APIStorageMaintenanceQueue{Store: s, ctx: ctx, conn: conn, includeBackup: backupAPI}
	return errors.Join(backupErr, run(queue, backupAPI))
}

func (q APIStorageMaintenanceQueue) ListStorageMaintenanceJobs() ([]model.StorageMaintenanceJob, error) {
	return listStorageMaintenanceJobs(q.ctx, q.conn)
}

func (q APIStorageMaintenanceQueue) GetStorageMaintenanceJob(id string) (model.StorageMaintenanceJob, error) {
	return getStorageMaintenanceJob(q.ctx, q.conn, id)
}

func (q APIStorageMaintenanceQueue) CreateStorageMaintenanceJob(job model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	if !q.includeBackup && storagemaintenance.IsBackupJob(job.Kind) {
		return model.StorageMaintenanceJob{}, ErrConflict
	}
	return createStorageMaintenanceJob(q.ctx, q.conn, job)
}

func (q APIStorageMaintenanceQueue) SaveStorageMaintenanceJob(job model.StorageMaintenanceJob, observed time.Time) error {
	if !q.includeBackup && storagemaintenance.IsBackupJob(job.Kind) {
		return ErrConflict
	}
	return saveStorageMaintenanceJob(q.ctx, q.conn, job, observed)
}

// The reference lock has its own connection so that losing the election does
// not immediately release it around an in-flight object-store request. Check
// the election before entering; this cannot cancel a request already sent.
func (q APIStorageMaintenanceQueue) WithDataReferenceLock(ctx context.Context, run func() error) (bool, error) {
	if run == nil {
		return false, ErrInvalidInput
	}
	return q.Store.WithDataReferenceLock(ctx, func() error {
		if err := q.conn.PingContext(ctx); err != nil {
			return err
		}
		return run()
	})
}

func (q APIStorageMaintenanceQueue) ReleaseDataWorkspaceRetirement(job model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	ctx, cancel := context.WithTimeout(q.ctx, 30*time.Second)
	defer cancel()
	locked, err := q.WithDataReferenceLock(ctx, func() error {
		var err error
		job, err = releaseDataWorkspaceRetirement(ctx, q.conn, job)
		return err
	})
	if err == nil && !locked {
		err = ErrConflict
	}
	return job, err
}

// The caller holds the reference lock through the final reference check.
func (q APIStorageMaintenanceQueue) FinalizeDataWorkspaceRetirementLocked(job model.StorageMaintenanceJob) error {
	ctx, cancel := context.WithTimeout(q.ctx, 30*time.Second)
	defer cancel()
	return finalizeDataWorkspaceRetirement(ctx, q.conn, job)
}

func (q APIStorageMaintenanceQueue) ReconcileBackupRetention(policyID string) error {
	if !q.includeBackup {
		return ErrConflict
	}
	return q.Store.reconcileBackupRetention(q.ctx, q.conn, policyID, false)
}

func (q APIStorageMaintenanceQueue) ReconcileEnabledBackupRetention() error {
	if !q.includeBackup {
		return ErrConflict
	}
	return q.Store.reconcileEnabledBackupRetention(q.ctx, q.conn)
}

func (q APIStorageMaintenanceQueue) RecoverCompletedBackupArtifact(artifact model.BackupArtifact, run model.BackupRun) (model.BackupArtifact, error) {
	if !q.includeBackup {
		return model.BackupArtifact{}, ErrConflict
	}
	if err := backuppg.ValidateRecoveredArtifact(artifact, run); err != nil {
		return model.BackupArtifact{}, err
	}
	return createBackupArtifactTransaction(q.ctx, q.conn, artifact, "", &run)
}

func (q APIStorageMaintenanceQueue) WithAdvisoryLock(ctx context.Context, key string, run func() error) (bool, error) {
	if (key != contract.BackupOrphanManifestGCLock && key != BackupFailedRunObjectGCLock) || run == nil {
		return false, ErrInvalidInput
	}
	if !q.includeBackup {
		return false, ErrConflict
	}
	locked, release, err := backupfence.TryMaintenanceLock(ctx, q.conn, key, false)
	if err != nil || !locked {
		return false, err
	}
	defer release()
	return true, run()
}

func storageMaintenanceOwnedByAPI(ctx context.Context, conn *sql.Conn, key string) (bool, error) {
	var owner string
	err := conn.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, key).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return true, nil
	case "worker":
		return false, nil
	default:
		return false, errors.New("unknown maintenance writer for " + key)
	}
}
