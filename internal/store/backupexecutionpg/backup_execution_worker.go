package backupexecutionpg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/backupcredential"
	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/store/internal/appstatuspg"
	"fugue/internal/store/internal/backupfence"
	"fugue/internal/store/internal/backuppg"
	"fugue/internal/store/internal/workspacetransfer"

	"github.com/jackc/pgx/v5"
)

const backupExecutionWorkerRole = "fugue_backup_execution_worker"

type BackupExecutionWorker struct {
	db, locks *sql.DB
	envelope  *backupcredential.Envelope
}

func Open(ctx context.Context, dsn, key string, openDatabase func(string) (*sql.DB, error)) (*BackupExecutionWorker, error) {
	config, err := pgx.ParseConfig(dsn)
	if err != nil || config.User != backupExecutionWorkerRole {
		return nil, errors.New("backup execution requires its dedicated PostgreSQL login")
	}
	envelope, err := backupcredential.New(key)
	if err != nil {
		return nil, err
	}
	db, err := openDatabase(dsn)
	if err != nil {
		return nil, errors.New("backup execution database configuration is invalid")
	}
	locks, err := openDatabase(dsn)
	if err != nil {
		db.Close()
		return nil, errors.New("backup execution lock configuration is invalid")
	}
	db.SetMaxOpenConns(backupfence.ExecutionConcurrency + 2)
	db.SetMaxIdleConns(2)
	locks.SetMaxOpenConns(backupfence.ExecutionConcurrency)
	locks.SetMaxIdleConns(1)
	worker := &BackupExecutionWorker{db: db, locks: locks, envelope: envelope}
	var restricted bool
	err = db.QueryRowContext(ctx, `SELECT session_user=$1 AND current_user=session_user
    AND NOT EXISTS (SELECT FROM pg_roles r WHERE r.rolname=current_user AND
        (NOT r.rolcanlogin OR r.rolinherit OR r.rolsuper OR r.rolcreatedb OR r.rolcreaterole OR r.rolbypassrls OR r.rolreplication))
    AND NOT EXISTS (SELECT FROM pg_auth_members m JOIN pg_roles r ON r.oid IN (m.roleid,m.member) WHERE r.rolname=current_user)
    AND NOT has_schema_privilege('public','CREATE') AND NOT has_schema_privilege('fugue_backup_execution','CREATE')
    AND NOT EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
        WHERE n.nspname='public' AND c.relkind IN ('r','p','v','m','f') AND
        (has_any_column_privilege(c.oid,'SELECT,INSERT,UPDATE,REFERENCES') OR has_table_privilege(c.oid,'DELETE,TRUNCATE,TRIGGER')))`, backupExecutionWorkerRole).Scan(&restricted)
	if err != nil || !restricted {
		worker.Close()
		return nil, errors.New("backup execution database role has invalid privileges or is unavailable")
	}
	if _, err := worker.OwnsExecution(ctx); err != nil {
		worker.Close()
		return nil, errors.New("backup execution ownership capability is unavailable")
	}
	return worker, nil
}

func (w *BackupExecutionWorker) Close() error { return errors.Join(w.db.Close(), w.locks.Close()) }

func (w *BackupExecutionWorker) OwnsExecution(ctx context.Context) (bool, error) {
	return backupfence.WorkerOwnsExecution(ctx, w.db)
}

func (w *BackupExecutionWorker) WithBackupExecutionAttempt(ctx context.Context, runID string, execute func()) (bool, error) {
	return backupfence.WithWorkerAttempt(ctx, w.locks, runID, execute)
}

func (w *BackupExecutionWorker) GetBackupRun(id, tenantID string, platformAdmin bool) (model.BackupRun, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run, err := backuppg.ScanRun(w.db.QueryRowContext(ctx, `SELECT `+backuppg.RunColumns()+` FROM fugue_backup_execution.run_v1($1)`, id))
	if err == nil && !platformAdmin && run.TenantID != tenantID {
		return model.BackupRun{}, contract.ErrNotFound
	}
	return run, err
}

func (w *BackupExecutionWorker) ClaimBackupRun(id, attempt string, _ time.Time, _ time.Duration) (model.BackupRun, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run, err := backuppg.ScanRun(w.db.QueryRowContext(ctx, `SELECT `+backuppg.RunColumns()+` FROM fugue_backup_execution.claim_v1($1,$2)`, id, attempt))
	if errors.Is(err, contract.ErrNotFound) || err == nil && run.Status != model.BackupRunStatusRunning {
		return run, contract.ErrConflict
	}
	return run, err
}

func (w *BackupExecutionWorker) HeartbeatBackupRunContext(ctx context.Context, id, attempt string, _ time.Time, _ time.Duration) (model.BackupRun, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var renewed, expires time.Time
	err := w.db.QueryRowContext(ctx, `SELECT heartbeat_at,locked_until FROM fugue_backup_execution.heartbeat_v1($1,$2)`, id, attempt).Scan(&renewed, &expires)
	if errors.Is(err, sql.ErrNoRows) {
		return model.BackupRun{}, contract.ErrConflict
	}
	if err != nil {
		return model.BackupRun{}, err
	}
	return model.BackupRun{ID: id, LeaseOwner: attempt, Status: model.BackupRunStatusRunning, HeartbeatAt: &renewed, LockedUntil: &expires}, nil
}

func (w *BackupExecutionWorker) FinishBackupRun(id, attempt string, finish contract.BackupRunFinish) (model.BackupRun, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run, err := backuppg.ScanRun(w.db.QueryRowContext(ctx, `SELECT `+backuppg.RunColumns()+` FROM fugue_backup_execution.finish_v1($1,$2,$3,$4,$5,$6,$7)`,
		id, attempt, finish.Status, finish.BytesWritten, finish.ArtifactCount, finish.ErrorCode, finish.ErrorMessage))
	if errors.Is(err, contract.ErrNotFound) {
		return model.BackupRun{}, contract.ErrConflict
	}
	return run, err
}

func (w *BackupExecutionWorker) ListUnclaimedBackupExecutionIDs(ctx context.Context, _ time.Time, limit int) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := w.db.QueryContext(ctx, `SELECT id FROM fugue_backup_execution.pending_v1('ordinary',$1)`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []string
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (w *BackupExecutionWorker) ListPendingCoordinatedBackupRuns(_ time.Time, limit int) ([]model.BackupRun, error) {
	return w.listRuns(context.Background(), `FROM fugue_backup_execution.pending_v1('coordinated',$1)`, limit)
}

func (w *BackupExecutionWorker) ListDueBackupRetryRuns(_ time.Time, limit int) ([]model.BackupRun, error) {
	return w.listRuns(context.Background(), `FROM fugue_backup_execution.pending_v1('retry',$1)`, limit)
}

func (w *BackupExecutionWorker) ListExpiredBackupExecutions(ctx context.Context, _ time.Time, _ time.Duration, limit int) ([]model.BackupRun, error) {
	return w.listRuns(ctx, `FROM fugue_backup_execution.expired_v1($1)`, limit)
}

func (w *BackupExecutionWorker) listRuns(ctx context.Context, from string, limit int) ([]model.BackupRun, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	rows, err := w.db.QueryContext(ctx, `SELECT `+backuppg.RunColumns()+` `+from, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var runs []model.BackupRun
	for rows.Next() {
		run, err := backuppg.ScanRun(rows)
		if err != nil {
			return nil, err
		}
		runs = append(runs, run)
	}
	return runs, rows.Err()
}

func (w *BackupExecutionWorker) RecoverStaleBackupRun(observed model.BackupRun, _ time.Time, _ time.Duration) (model.BackupRun, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	run, err := backuppg.ScanRun(w.db.QueryRowContext(ctx, `SELECT `+backuppg.RunColumns()+` FROM fugue_backup_execution.recover_v1($1,$2,$3,$4,$5,$6)`,
		observed.ID, observed.LeaseOwner, observed.UpdatedAt, observed.LockedUntil, observed.HeartbeatAt, observed.NextRetryAt))
	if errors.Is(err, contract.ErrNotFound) {
		return model.BackupRun{}, contract.ErrConflict
	}
	return run, err
}

func (w *BackupExecutionWorker) BackupArtifactExistsForRun(runID string) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var exists bool
	err := w.db.QueryRowContext(ctx, `SELECT found FROM fugue_backup_execution.has_artifact_v1($1) found WHERE found IS NOT NULL`, runID).Scan(&exists)
	return exists, err
}

func (w *BackupExecutionWorker) LonghornResultForClaim(ctx context.Context, run model.BackupRun) (model.BackupArtifact, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return backuppg.ScanArtifact(w.db.QueryRowContext(ctx, `SELECT `+backuppg.ArtifactColumns()+` FROM fugue_backup_execution.longhorn_result_v1($1,$2)`, run.ID, run.LeaseOwner))
}

func (w *BackupExecutionWorker) CreateBackupArtifactForRun(artifact model.BackupArtifact, attempt string) (model.BackupArtifact, error) {
	artifact = model.NormalizeBackupArtifact(artifact)
	if artifact.RunID == "" || strings.TrimSpace(attempt) == "" || artifact.SizeBytes < 0 || artifact.LogicalBytes < 0 ||
		artifact.Status != model.BackupArtifactStatusActive || artifact.DeletedAt != nil {
		return model.BackupArtifact{}, contract.ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if artifact.PolicyID == "" {
		var policyID sql.NullString
		if err := w.db.QueryRowContext(ctx, `SELECT policy_id FROM fugue_backup_execution.run_v1($1)`, artifact.RunID).Scan(&policyID); err != nil {
			return model.BackupArtifact{}, backuppg.MapError(err)
		}
		artifact.PolicyID = policyID.String
	}
	artifact = backuppg.PrepareArtifact(artifact, time.Now().UTC())
	raw, err := json.Marshal(artifact)
	if err != nil {
		return model.BackupArtifact{}, err
	}
	created, err := backuppg.ScanArtifact(w.db.QueryRowContext(ctx, `SELECT `+backuppg.ArtifactColumns()+` FROM fugue_backup_execution.record_artifact_v1($1,$2)`, attempt, raw))
	if errors.Is(err, contract.ErrNotFound) {
		return model.BackupArtifact{}, contract.ErrConflict
	}
	return created, err
}

func (w *BackupExecutionWorker) GetBackupPolicy(id, tenantID string, platformAdmin bool) (model.BackupPolicy, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	policy, err := backuppg.ScanPolicy(w.db.QueryRowContext(ctx, `SELECT `+backuppg.PolicyColumns()+` FROM fugue_backup_execution.policy_v1($1)`, id))
	if err == nil && !platformAdmin && policy.TenantID != tenantID {
		return model.BackupPolicy{}, contract.ErrNotFound
	}
	return policy, err
}

func (w *BackupExecutionWorker) GetApp(id string) (model.App, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var raw []byte
	if err := w.db.QueryRowContext(ctx, `SELECT fugue_backup_execution.app_v1($1)`, id).Scan(&raw); err != nil {
		return model.App{}, err
	}
	if len(raw) == 0 {
		return model.App{}, contract.ErrNotFound
	}
	var app model.App
	if err := json.Unmarshal(raw, &app); err != nil {
		return model.App{}, errors.New("invalid backup app projection")
	}
	if appstatuspg.IsDeletedApp(app) {
		return model.App{}, contract.ErrNotFound
	}
	return app, nil
}

func (w *BackupExecutionWorker) GetBackupBackend(id, tenantID string, _ bool) (model.BackupBackend, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var backend model.BackupBackend
	err := w.db.QueryRowContext(ctx, `SELECT id,tenant_id FROM fugue_backup_execution.backend_scope_v1($1,$2)`, id, tenantID).
		Scan(&backend.ID, &backend.TenantID)
	return backend, backuppg.MapError(err)
}

func (w *BackupExecutionWorker) GetProject(id string) (model.Project, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var project model.Project
	err := w.db.QueryRowContext(ctx, `SELECT id,tenant_id FROM fugue_backup_execution.project_scope_v1($1)`, id).
		Scan(&project.ID, &project.TenantID)
	return project, backuppg.MapError(err)
}

func (w *BackupExecutionWorker) GetRuntime(id string) (model.Runtime, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var runtime model.Runtime
	err := w.db.QueryRowContext(ctx, `SELECT id FROM fugue_backup_execution.runtime_scope_v1($1,'')`, id).Scan(&runtime.ID)
	return runtime, backuppg.MapError(err)
}

func (w *BackupExecutionWorker) RuntimeVisibleToTenant(id, tenantID string, platformAdmin bool) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var visible bool
	err := w.db.QueryRowContext(ctx, `SELECT visible FROM fugue_backup_execution.runtime_scope_v1($1,$2)`, id, tenantID).Scan(&visible)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	return err == nil && (visible || platformAdmin), err
}

func (w *BackupExecutionWorker) GetDataWorkspace(idOrName, tenantID string, platformAdmin bool) (model.DataWorkspace, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var tenant any = tenantID
	if platformAdmin {
		tenant = nil
	}
	var workspace model.DataWorkspace
	err := w.db.QueryRowContext(ctx, `SELECT id,tenant_id,project_id,name,storage_backend_id FROM fugue_backup_execution.workspace_scope_v1($1,$2,$3)`,
		idOrName, model.Slugify(idOrName), tenant).Scan(&workspace.ID, &workspace.TenantID, &workspace.ProjectID, &workspace.Name, &workspace.StorageBackendID)
	return workspace, backuppg.MapError(err)
}

const backupWorkspaceSnapshotColumns = `id,COALESCE(tenant_id,''),project_id,workspace_id,version,message,manifest_digest,manifest_json,
asset_count,file_count,total_bytes,created_by,created_at,deleted_at`

func (w *BackupExecutionWorker) ResolveWorkspaceSnapshot(ctx context.Context, workspace model.DataWorkspace, run model.BackupRun) (model.DataSnapshot, error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	lookup := func(version string) (model.DataSnapshot, error) {
		return workspacetransfer.ScanSnapshot(w.db.QueryRowContext(ctx, `SELECT `+backupWorkspaceSnapshotColumns+`
FROM fugue_backup_execution.workspace_snapshot_v1($1,$2,$3,$4)`, run.ID, run.LeaseOwner, workspace.ID, version))
	}
	version := strings.TrimSpace(run.Version)
	if version != "" {
		current, err := lookup(version)
		if !errors.Is(err, contract.ErrNotFound) {
			return current, err
		}
	}
	source, err := lookup("latest")
	if err != nil && !errors.Is(err, contract.ErrNotFound) {
		return model.DataSnapshot{}, err
	}
	if version == "" {
		if source.ID != "" {
			return source, nil
		}
		version = "v" + time.Now().UTC().Format("20060102-150405")
	}
	if strings.EqualFold(version, "latest") {
		return model.DataSnapshot{}, contract.ErrInvalidInput
	}
	id := model.NewID("data_snap")
	manifest := model.NormalizeDataManifest(source.Manifest)
	manifest.WorkspaceID, manifest.SnapshotID = workspace.ID, id
	manifest.Digest = workspacetransfer.ManifestDigest(manifest)
	raw, err := json.Marshal(manifest)
	if err != nil {
		return model.DataSnapshot{}, err
	}
	created, err := workspacetransfer.ScanSnapshot(w.db.QueryRowContext(ctx, `SELECT `+backupWorkspaceSnapshotColumns+`
FROM fugue_backup_execution.create_workspace_snapshot_v1($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
		run.ID, run.LeaseOwner, workspace.ID, id, version, source.ID, manifest.Digest, raw,
		workspacetransfer.ManifestAssetCount(manifest), manifest.FileCount, manifest.TotalBytes))
	if errors.Is(err, contract.ErrNotFound) {
		return model.DataSnapshot{}, contract.ErrConflict
	}
	return created, err
}

func (w *BackupExecutionWorker) BackupAppPostgresPassword(ctx context.Context, run model.BackupRun) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	var password sql.NullString
	if err := w.db.QueryRowContext(ctx, `SELECT fugue_backup_execution.claim_postgres_password_v1($1,$2)`, run.ID, run.LeaseOwner).Scan(&password); err != nil {
		return "", errors.New("read managed Postgres password for active backup claim")
	}
	if !password.Valid {
		return "", contract.ErrNotFound
	}
	return password.String, nil
}

func (w *BackupExecutionWorker) ListUnpublishedBackupRetries(ctx context.Context, limit int) ([]model.BackupRun, error) {
	return w.listRuns(ctx, `FROM fugue_backup_execution.retries_to_publish_v1($1)`, limit)
}

func (w *BackupExecutionWorker) ListDueBackupPolicies(now time.Time, limit int) ([]model.BackupPolicy, error) {
	missing, err := w.listPolicies("needs-schedule", limit)
	if err != nil {
		return nil, err
	}
	for _, policy := range missing {
		repaired, changed := backuppg.RepairPolicySchedule(policy, now)
		if !changed {
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		var applied bool
		err := w.db.QueryRowContext(ctx, `SELECT fugue_backup_execution.repair_schedule_v1($1,$2,$3,$4,$5,$6,$7,$8)`,
			repaired.ID, repaired.Schedule, repaired.Status, repaired.DisabledReason, repaired.NextRunAt,
			policy.Schedule, policy.NextRunAt, policy.LastRunAt).Scan(&applied)
		cancel()
		if err != nil {
			return nil, err
		}
	}
	return w.listPolicies("due", limit)
}

func (w *BackupExecutionWorker) CreateScheduledBackupRun(run model.BackupRun) (model.BackupRun, error) {
	if run.PolicyID == "" || run.Trigger != model.BackupRunTriggerScheduled || run.NextRetryAt != nil {
		return model.BackupRun{}, contract.ErrInvalidInput
	}
	return w.enqueue(run, "")
}

func (w *BackupExecutionWorker) CreateBackupRetryRun(run model.BackupRun, failedRunID string) (model.BackupRun, error) {
	if run.PolicyID == "" || failedRunID == "" || run.Trigger != model.BackupRunTriggerRetry || run.NextRetryAt == nil {
		return model.BackupRun{}, contract.ErrInvalidInput
	}
	return w.enqueue(run, failedRunID)
}

func (w *BackupExecutionWorker) enqueue(run model.BackupRun, retryOf string) (model.BackupRun, error) {
	policy, err := w.GetBackupPolicy(run.PolicyID, "", true)
	if err != nil {
		return model.BackupRun{}, err
	}
	next, err := backuppg.NextRunAfter(policy.Schedule, time.Now().UTC())
	if err != nil {
		return model.BackupRun{}, fmt.Errorf("%w: invalid backup schedule: %v", contract.ErrInvalidInput, err)
	}
	if run.ID == "" {
		run.ID = model.NewID("backup_run")
	}
	if !policy.AuthorizesRun(run) {
		return model.BackupRun{}, contract.ErrConflict
	}
	target, _ := backuppg.TargetForPolicy(policy, run)
	raw, err := json.Marshal(target)
	if err != nil {
		return model.BackupRun{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	created, err := backuppg.ScanRun(w.db.QueryRowContext(ctx, `SELECT `+backuppg.RunColumns()+` FROM fugue_backup_execution.enqueue_v1($1,$2,$3,$4,$5,$6,$7,$8,$9)`,
		run.ID, policy.ID, retryOf, run.Trigger, raw, policy.Schedule, policy.UpdatedAt, next, run.NextRetryAt))
	if errors.Is(err, contract.ErrNotFound) {
		return model.BackupRun{}, contract.ErrConflict
	}
	return created, err
}

func (w *BackupExecutionWorker) listPolicies(lane string, limit int) ([]model.BackupPolicy, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rows, err := w.db.QueryContext(ctx, `SELECT `+backuppg.PolicyColumns()+` FROM fugue_backup_execution.policies_v1($1,$2)`, lane, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var policies []model.BackupPolicy
	for rows.Next() {
		policy, err := backuppg.ScanPolicy(rows)
		if err != nil {
			return nil, err
		}
		policies = append(policies, policy)
	}
	return policies, rows.Err()
}

func (w *BackupExecutionWorker) BackupBackendForClaim(ctx context.Context, run model.BackupRun, tenantID string, platformAdmin bool) (model.BackupBackend, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	row := w.db.QueryRowContext(ctx, `SELECT backend, secret_id, credential_revision, sealed_credential, needs_envelope
FROM fugue_backup_execution.claim_backend_v1($1,$2)`, run.ID, run.LeaseOwner)
	return w.decodeBackendCredential(row, run.BackendID, tenantID, platformAdmin)
}

func (w *BackupExecutionWorker) decodeBackendCredential(row *sql.Row, backendID, tenantID string, platformAdmin bool) (model.BackupBackend, error) {
	var raw []byte
	var secretID, revision, sealed sql.NullString
	var needsEnvelope bool
	err := row.Scan(&raw, &secretID, &revision, &sealed, &needsEnvelope)
	if errors.Is(err, sql.ErrNoRows) {
		return model.BackupBackend{}, contract.ErrNotFound
	}
	if err != nil {
		return model.BackupBackend{}, fmt.Errorf("read backup backend capability: %w", err)
	}
	var backend model.BackupBackend
	if err := json.Unmarshal(raw, &backend); err != nil {
		return model.BackupBackend{}, errors.New("invalid backup backend projection")
	}
	backend = model.NormalizeBackupBackend(backend)
	if backend.ID != backendID || !platformAdmin && backend.TenantID != "" && backend.TenantID != tenantID {
		return model.BackupBackend{}, contract.ErrNotFound
	}
	if needsEnvelope {
		if !secretID.Valid || !revision.Valid || !sealed.Valid {
			return model.BackupBackend{}, errors.New("current backup backend credential needs migration")
		}
		binding := backupcredential.Binding{SecretID: secretID.String, TenantID: backend.TenantID, BackendID: backend.ID, Revision: revision.String}
		backend.Credentials, err = w.envelope.Open(binding, sealed.String)
		if err != nil {
			return model.BackupBackend{}, err
		}
		backend.CredentialSecretID = secretID.String
	}
	return backend, nil
}
