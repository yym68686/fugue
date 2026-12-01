package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/backupfence"
)

// BackupMaintenanceQueue binds queue admission and durable job updates to one
// PostgreSQL session. A lost session cannot write completion on a new lock.
type BackupMaintenanceQueue struct {
	ctx    context.Context
	conn   *sql.Conn
	worker *BackupExecutionWorker
}

func (w *BackupExecutionWorker) VerifyMaintenanceCapabilities(ctx context.Context) error {
	var installed bool
	err := w.db.QueryRowContext(ctx, `SELECT bool_and(COALESCE(has_function_privilege(to_regprocedure(signature),'EXECUTE'),false))
		FROM unnest(ARRAY[
			'fugue_backup_execution.maintenance_owner_v1()',
			'fugue_backup_execution.maintenance_queue_v1()',
			'fugue_backup_execution.maintenance_job_v1(text)',
			'fugue_backup_execution.maintenance_schedule_v1(text,text)',
			'fugue_backup_execution.maintenance_save_v1(text,timestamptz,text,integer,timestamptz,text,jsonb)',
			'fugue_backup_execution.maintenance_cleanup_count_v1(timestamptz)',
			'fugue_backup_execution.maintenance_policies_v1(boolean)',
			'fugue_backup_execution.maintenance_retention_v1(text,text,boolean,boolean)',
			'fugue_backup_execution.maintenance_longhorn_reference_v1(text,text)',
			'fugue_backup_execution.maintenance_longhorn_backend_v1(text,timestamptz)',
			'fugue_backup_execution.maintenance_longhorn_recover_v1(timestamptz,text,jsonb)'
		]) AS capabilities(signature)`).Scan(&installed)
	if err != nil || !installed {
		return errors.New("backup maintenance database capabilities unavailable")
	}
	return nil
}

func (w *BackupExecutionWorker) WithBackupMaintenanceQueue(ctx context.Context, run func(BackupMaintenanceQueue) error) error {
	if run == nil {
		return ErrInvalidInput
	}
	conn, err := w.db.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Close()
	acquired, release, err := tryBackupMaintenanceLock(ctx, conn, backupMaintenanceOwnerKey, false)
	if !acquired || err != nil {
		return err
	}
	defer release()
	var owner, executor string
	if err := conn.QueryRowContext(ctx, `SELECT fugue_backup_execution.maintenance_owner_v1(),fugue_backup_execution.owner_v1()`).Scan(&owner, &executor); err != nil {
		return err
	}
	if owner == "api" {
		return nil
	}
	if owner != "worker" || executor != "worker" {
		return errors.New("inconsistent backup maintenance ownership")
	}
	acquired, releaseExecution, err := tryBackupMaintenanceLock(ctx, conn, backupfence.OwnerKey, true)
	if !acquired || err != nil {
		return err
	}
	defer releaseExecution()
	pass, stop := context.WithCancelCause(ctx)
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-pass.Done():
				return
			case <-ticker.C:
				probe, cancel := context.WithTimeout(pass, time.Second)
				err := conn.PingContext(probe)
				cancel()
				if err != nil {
					stop(fmt.Errorf("backup maintenance lock connection lost: %w", err))
					return
				}
			}
		}
	}()
	defer func() {
		stop(nil)
		<-checked
	}()
	if err := run(BackupMaintenanceQueue{ctx: pass, conn: conn, worker: w}); err != nil {
		return err
	}
	return context.Cause(pass)
}

func tryBackupMaintenanceLock(ctx context.Context, conn *sql.Conn, key string, shared bool) (bool, func(), error) {
	lock, unlock := `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, `SELECT pg_advisory_unlock(hashtextextended($1,0))`
	if shared {
		lock, unlock = `SELECT pg_try_advisory_lock_shared(hashtextextended($1,0))`, `SELECT pg_advisory_unlock_shared(hashtextextended($1,0))`
	}
	var acquired bool
	err := conn.QueryRowContext(ctx, lock, key).Scan(&acquired)
	if err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, nil, err
	}
	return acquired, func() {
		finish, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var released bool
		if err := conn.QueryRowContext(finish, unlock, key).Scan(&released); err != nil || !released {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}, nil
}

func (q BackupMaintenanceQueue) Context() context.Context { return q.ctx }

func (q BackupMaintenanceQueue) WithAdvisoryLock(ctx context.Context, key string, run func() error) (bool, error) {
	if (key != contract.BackupOrphanManifestGCLock && key != BackupFailedRunObjectGCLock) || run == nil {
		return false, ErrInvalidInput
	}
	acquired, release, err := tryBackupMaintenanceLock(ctx, q.conn, key, false)
	if err != nil || !acquired {
		return false, err
	}
	defer release()
	return true, run()
}

func (q BackupMaintenanceQueue) BackupArtifactExistsForRun(id string) (bool, error) {
	return q.longhornReferenceExists("run", id)
}

func (q BackupMaintenanceQueue) BackupArtifactExistsForLonghornURL(url string) (bool, error) {
	return q.longhornReferenceExists("url", url)
}

func (q BackupMaintenanceQueue) longhornReferenceExists(kind, ref string) (bool, error) {
	var exists sql.NullBool
	err := q.conn.QueryRowContext(q.ctx, `SELECT fugue_backup_execution.maintenance_longhorn_reference_v1($1,$2)`, kind, ref).Scan(&exists)
	if err == nil && !exists.Valid {
		return false, ErrConflict
	}
	return exists.Bool, err
}

func (q BackupMaintenanceQueue) GetBackupRun(id, tenantID string, platformAdmin bool) (model.BackupRun, error) {
	if !platformAdmin || tenantID != "" {
		return model.BackupRun{}, ErrInvalidInput
	}
	// Recovery reads a run observed on the engine, and applies its existing
	// terminal-state and verification checks before requesting a credential.
	return scanBackupRun(q.conn.QueryRowContext(q.ctx, `SELECT `+backupRunReturningColumns()+` FROM fugue_backup_execution.run_v1($1)`, id))
}

func (q BackupMaintenanceQueue) BackupBackendForLonghornRecovery(run model.BackupRun) (model.BackupBackend, error) {
	row := q.conn.QueryRowContext(q.ctx, `SELECT backend,secret_id,credential_revision,sealed_credential,needs_envelope
		FROM fugue_backup_execution.maintenance_longhorn_backend_v1($1,$2)`, run.ID, run.UpdatedAt)
	return q.worker.decodeBackendCredential(row, run.BackendID, "", true)
}

func (q BackupMaintenanceQueue) RecoverCompletedBackupArtifact(artifact model.BackupArtifact, run model.BackupRun) (model.BackupArtifact, error) {
	if err := validateRecoveredBackupArtifact(artifact, run); err != nil {
		return model.BackupArtifact{}, err
	}
	artifact = prepareBackupArtifact(model.NormalizeBackupArtifact(artifact), time.Now().UTC())
	raw, err := json.Marshal(artifact)
	if err != nil {
		return model.BackupArtifact{}, err
	}
	created, err := scanBackupArtifact(q.conn.QueryRowContext(q.ctx, `SELECT `+backupArtifactReturningColumns()+`
		FROM fugue_backup_execution.maintenance_longhorn_recover_v1($1,$2,$3)`, run.UpdatedAt, run.Status, raw))
	if errors.Is(err, ErrNotFound) {
		return model.BackupArtifact{}, ErrConflict
	}
	return created, err
}

func (q BackupMaintenanceQueue) ListStorageMaintenanceJobs() ([]model.StorageMaintenanceJob, error) {
	rows, err := q.conn.QueryContext(q.ctx, `SELECT fugue_backup_execution.maintenance_queue_v1()`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := []model.StorageMaintenanceJob{}
	for rows.Next() {
		job, err := readBackupMaintenanceJob(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, job)
	}
	return jobs, rows.Err()
}

func (q BackupMaintenanceQueue) CreateStorageMaintenanceJob(job model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	if job.ScopeID != "" || !job.Execute {
		return model.StorageMaintenanceJob{}, ErrInvalidInput
	}
	created, err := readBackupMaintenanceJob(q.conn.QueryRowContext(q.ctx,
		`SELECT fugue_backup_execution.maintenance_schedule_v1($1,$2)`, model.NewID("storage_job"), job.Kind))
	if errors.Is(err, ErrNotFound) {
		return created, ErrConflict
	}
	return created, err
}

func (q BackupMaintenanceQueue) GetStorageMaintenanceJob(id string) (model.StorageMaintenanceJob, error) {
	return readBackupMaintenanceJob(q.conn.QueryRowContext(q.ctx, `SELECT fugue_backup_execution.maintenance_job_v1($1)`, id))
}

func (q BackupMaintenanceQueue) SaveStorageMaintenanceJob(job model.StorageMaintenanceJob, observed time.Time) error {
	var result []byte
	if job.Result != nil {
		var err error
		result, err = json.Marshal(job.Result)
		if err != nil {
			return err
		}
	}
	var updated bool
	err := q.conn.QueryRowContext(q.ctx, `SELECT fugue_backup_execution.maintenance_save_v1($1,$2,$3,$4,$5,$6,$7)`,
		job.ID, observed, job.Status, job.Attempts, job.RetryAt, job.Error, result).Scan(&updated)
	if err == nil && !updated {
		return ErrConflict
	}
	return err
}

func (q BackupMaintenanceQueue) CountCleanupCandidates(now time.Time) (int, error) {
	var count sql.NullInt64
	err := q.conn.QueryRowContext(q.ctx, `SELECT fugue_backup_execution.maintenance_cleanup_count_v1($1)`, now.Add(-time.Hour)).Scan(&count)
	if err == nil && !count.Valid {
		return 0, ErrConflict
	}
	return int(count.Int64), err
}

func (q BackupMaintenanceQueue) ListBackupPolicies(filter BackupPolicyFilter) ([]model.BackupPolicy, error) {
	if !filter.PlatformAdmin || filter.TenantID != "" || filter.ProjectID != "" || filter.AppID != "" || filter.TargetType != "" || filter.Limit != 10001 {
		return nil, ErrInvalidInput
	}
	rows, err := q.conn.QueryContext(q.ctx, `SELECT `+backupPolicyReturningColumns()+` FROM fugue_backup_execution.maintenance_policies_v1($1)`, filter.IncludeDisabled)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var policies []model.BackupPolicy
	for rows.Next() {
		policy, err := scanBackupPolicy(rows)
		if err != nil {
			return nil, err
		}
		policies = append(policies, policy)
	}
	return policies, rows.Err()
}

func (q BackupMaintenanceQueue) PreviewBackupRetention(policy string) ([]string, error) {
	return q.backupRetention(policy, false, false)
}

func (q BackupMaintenanceQueue) ReconcileBackupRetention(policy string) error {
	_, err := q.backupRetention(policy, true, false)
	return err
}

func (q BackupMaintenanceQueue) ReconcileEnabledBackupRetention() error {
	policies, err := q.ListBackupPolicies(BackupPolicyFilter{PlatformAdmin: true, Limit: 10001})
	if err != nil {
		return err
	}
	if len(policies) >= 10001 {
		return errors.New("policy retention inventory exceeds safety bound")
	}
	var failures []error
	for _, policy := range policies {
		if q.ctx.Err() != nil {
			return errors.Join(errors.Join(failures...), context.Cause(q.ctx))
		}
		if _, err := q.backupRetention(policy.ID, true, true); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func (q BackupMaintenanceQueue) backupRetention(policy string, execute, enabledOnly bool) ([]string, error) {
	ctx, cancel := context.WithTimeout(q.ctx, 30*time.Second)
	defer cancel()
	var raw []byte
	err := q.conn.QueryRowContext(ctx, `SELECT to_jsonb(fugue_backup_execution.maintenance_retention_v1($1,$2,$3,$4))`,
		policy, model.Slugify(policy), execute, enabledOnly).Scan(&raw)
	if err != nil {
		return nil, err
	}
	if len(raw) == 0 {
		return nil, ErrNotFound
	}
	var ids []string
	err = json.Unmarshal(raw, &ids)
	return ids, err
}

func readBackupMaintenanceJob(row interface{ Scan(...any) error }) (model.StorageMaintenanceJob, error) {
	var job model.StorageMaintenanceJob
	var raw []byte
	if err := row.Scan(&raw); err != nil {
		return job, err
	}
	if len(raw) == 0 {
		return job, ErrNotFound
	}
	err := json.Unmarshal(raw, &job)
	return job, err
}
