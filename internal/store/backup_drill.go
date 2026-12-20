package store

import (
	"context"
	"database/sql"
	"errors"
	"time"

	"fugue/internal/backuprestore"
	"fugue/internal/model"
	"fugue/internal/store/internal/backuppg"
)

// One observation per claim. SKIP LOCKED supports overlapping leader
// transitions. All external mutations and publication require a live token.
func (s *Store) ClaimBackupDrill(ctx context.Context, accept bool) (*backuprestore.Claim, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	c := &backuprestore.Claim{Token: model.NewID("drill_lease")}
	var raw []byte
	var id string
	err = tx.QueryRowContext(ctx, `SELECT id,receipt_json FROM fugue_backup_restore_runs
        WHERE execution_version=2 AND mode='clone' AND status IN ('ready','running')
        AND (status='running' OR $1) AND (lease_until IS NULL OR lease_until<now())
        ORDER BY updated_at,id LIMIT 1 FOR UPDATE SKIP LOCKED`, accept).Scan(&id, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if len(raw) > 0 {
		if c.Receipt, err = decodeJSONValue[backuprestore.Receipt](raw); err != nil {
			return nil, err
		}
	}
	c.Run, err = scanBackupRestoreRun(tx.QueryRowContext(ctx, `UPDATE fugue_backup_restore_runs
        SET status='running',lease_token=$2,lease_until=now()+interval '90 seconds',
        started_at=COALESCE(started_at,now()),updated_at=now() WHERE id=$1 RETURNING `+backupRestoreRunReturningColumns(), id, c.Token))
	if err != nil {
		return nil, err
	}
	c.Plan, err = scanBackupRestorePlan(tx.QueryRowContext(ctx, backupRestorePlanSelectSQL()+` WHERE id=$1`, c.Run.PlanID))
	if err != nil {
		return nil, err
	}
	c.Artifact, err = backuppg.ScanArtifact(tx.QueryRowContext(ctx, backupArtifactSelectSQL()+` WHERE id=$1`, c.Run.ArtifactID))
	if err != nil {
		return nil, err
	}
	if c.Plan.ExecutionVersion != 2 || c.Plan.Mode != c.Run.Mode || c.Plan.ArtifactID != c.Run.ArtifactID ||
		c.Run.TenantID != c.Artifact.TenantID || c.Run.ProjectID != c.Artifact.ProjectID || c.Run.AppID != c.Artifact.AppID ||
		c.Plan.PlanDigest != backuprestore.PlanDigest(c.Plan, c.Artifact) {
		return nil, ErrRestorePlanStale
	}
	if c.Run.Stage != "cleanup" {
		app, err := s.pgGetAppTx(ctx, tx, c.Run.AppID, false)
		if err != nil && !errors.Is(err, ErrNotFound) {
			return nil, err
		}
		if err != nil || isDeletedApp(app) || !backuprestore.Eligible(c.Artifact, app) ||
			backuprestore.Revision(app) != c.Plan.ExpectedRevision {
			c.Fail("restore_plan_stale", time.Now().UTC())
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return c, nil
}

func (s *Store) RenewBackupDrill(ctx context.Context, c *backuprestore.Claim) error {
	result, err := s.db.ExecContext(ctx, `UPDATE fugue_backup_restore_runs SET lease_until=now()+interval '90 seconds'
        WHERE id=$1 AND status='running' AND execution_version=2 AND lease_token=$2 AND lease_until>now()`, c.Run.ID, c.Token)
	if err != nil {
		return err
	}
	n, err := result.RowsAffected()
	if err != nil || n != 1 {
		return ErrConflict
	}
	return nil
}

func (s *Store) SaveBackupDrill(ctx context.Context, c *backuprestore.Claim) error {
	r := c.Run
	terminal := r.Status == model.BackupRestoreStatusSucceeded || r.Status == model.BackupRestoreStatusFailed
	if r.ExecutionVersion != 2 || r.Mode != "clone" || r.Stage == "" ||
		terminal != (r.Stage == "finished") || !terminal && r.Status != model.BackupRestoreStatusRunning ||
		r.Status == model.BackupRestoreStatusSucceeded && (r.VerifiedAt == nil || r.Verification != "remote_block_map_verified" || r.ErrorCode != "") {
		return ErrInvalidInput
	}
	receipt, err := marshalJSON(c.Receipt)
	if err != nil {
		return err
	}
	phases, err := marshalJSON(r.Phases)
	if err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE fugue_backup_restore_runs
        SET status=$3,stage=$4,receipt_json=$5,phases_json=$6,verified_at=$7,verification=$8,
            error_code=$9,error_message=$10,updated_at=now(),finished_at=$11,lease_until=NULL,lease_token=NULL
        WHERE id=$1 AND lease_token=$2 AND lease_until>now() AND execution_version=2 AND mode='clone'
        AND status='running' AND plan_id=$12 AND artifact_id=$13`,
		r.ID, c.Token, r.Status, r.Stage, receipt, phases, r.VerifiedAt, r.Verification, r.ErrorCode, r.ErrorMessage, r.FinishedAt, r.PlanID, r.ArtifactID)
	if err != nil {
		return err
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		return ErrConflict
	}
	if terminal {
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_backup_restore_plans SET status=$2,updated_at=now() WHERE id=$1 AND status='running'`, r.PlanID, r.Status); err != nil {
			return err
		}
	}
	return tx.Commit()
}
