package store

import (
	"context"
	"database/sql"
	"errors"
	"fugue/internal/backuprestore"
	"fugue/internal/store/internal/backuppg"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
)

// The caller holds the transaction until publication of the corresponding
// resource. Rollback leaves no dangling key. A concurrent insert waits for
// its winner and reads the committed resource at READ COMMITTED.
func bindBackupRequest(ctx context.Context, tx *sql.Tx, key, hash, id string) (string, error) {
	if key == "" || hash == "" || id == "" {
		return "", ErrInvalidInput
	}
	result, err := tx.ExecContext(ctx, `INSERT INTO fugue_backup_requests(request_key,request_hash,resource_id)
    VALUES($1,$2,$3) ON CONFLICT(request_key) DO NOTHING`, key, hash, id)
	if err != nil {
		return "", mapDBErr(err)
	}
	rows, err := result.RowsAffected()
	if err != nil || rows == 1 {
		return "", err
	}
	var existing, request string
	if err := tx.QueryRowContext(ctx, `SELECT resource_id,request_hash FROM fugue_backup_requests WHERE request_key=$1`, key).Scan(&existing, &request); err != nil {
		return "", mapDBErr(err)
	}
	if request != hash {
		return "", ErrConflict
	}
	return existing, nil
}

func (s *Store) GetBackupRestoreRun(id, tenantID string, admin bool) (model.BackupRestoreRun, error) {
	if strings.TrimSpace(id) == "" {
		return model.BackupRestoreRun{}, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	return scanBackupRestoreRun(s.db.QueryRowContext(ctx, backupRestoreRunSelectSQL()+` WHERE id=$1 AND ($2 OR tenant_id=$3)`, id, admin, tenantID))
}

var ErrRestorePlanStale = errors.New("restore_plan_stale")
var ErrRestoreOverlapCapacity = errors.New("restore_overlap_capacity_required")

// Admit only the reviewed artifact and the exact authorized target. Pinning,
// budget reservation and queue publication share one transaction.
func (s *Store) admitDrill(ctx context.Context, tx *sql.Tx, plan model.BackupRestorePlan, run *model.BackupRestoreRun) (int64, error) {
	if plan.ExecutionVersion != backuprestore.Version || run.ExecutionVersion != backuprestore.Version ||
		run.Mode != model.BackupRestoreModeClone || plan.Mode != run.Mode || run.RequestKey == "" ||
		run.PlanDigest == "" || plan.PlanDigest != run.PlanDigest || plan.Status != model.BackupRestoreStatusPlanned ||
		run.RequestedByType != plan.CreatedByType || run.RequestedByID != plan.CreatedByID ||
		plan.Executable == nil || !*plan.Executable || plan.ExpiresAt == nil || !plan.ExpiresAt.After(time.Now()) ||
		len(plan.Blockers) > 0 {
		return 0, ErrRestorePlanStale
	}
	a, err := backuppg.ScanArtifact(tx.QueryRowContext(ctx, backupArtifactSelectSQL()+` WHERE id=$1 FOR UPDATE`, plan.ArtifactID))
	if err != nil {
		return 0, mapDBErr(err)
	}
	app, err := s.pgGetAppTx(ctx, tx, plan.AppID, true)
	if err != nil {
		return 0, mapDBErr(err)
	}
	if isDeletedApp(app) || app.TenantID != plan.TenantID || app.ProjectID != plan.ProjectID ||
		backuprestore.Revision(app) != plan.ExpectedRevision || !backuprestore.Eligible(a, app) ||
		a.Target != plan.Target || plan.PlanDigest != backuprestore.PlanDigest(plan, a) ||
		plan.TemporaryBytes != strconv.FormatInt(a.LogicalBytes, 10) {
		return 0, ErrRestorePlanStale
	}
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtext('fugue.backup.drill.budget'))`); err != nil {
		return 0, err
	}
	var enough bool
	if err = tx.QueryRowContext(ctx, `SELECT COALESCE(sum(temporary_bytes),0)+$1::bigint<=$2::bigint
        FROM fugue_backup_restore_runs WHERE execution_version=2 AND status IN ('ready','running')`, a.LogicalBytes, run.BudgetBytes).Scan(&enough); err != nil {
		return 0, err
	}
	if !enough {
		return 0, ErrRestoreOverlapCapacity
	}
	run.Status = model.BackupRestoreStatusReady
	run.Stage = "verify_remote"
	return a.LogicalBytes, nil
}
