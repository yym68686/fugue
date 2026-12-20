package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/backuppg"
)

// ReconcileBackupRetention retries retention independently of new successful
// backups. Disabled policies keep their history unless an administrator
// explicitly reconciles that policy. Manual backups have no implicit expiry.
func (s *Store) ReconcileBackupRetention(policyID string) error {
	return s.reconcileBackupRetention(context.Background(), s.db, policyID, false)
}

func (s *Store) reconcileBackupRetention(ctx context.Context, db backupTransactionDB, policyID string, enabledOnly bool) error {
	p, err := s.pgGetBackupPolicy(policyID, "", true)
	if err != nil {
		return err
	}
	return reconcileRetentionCandidates(ctx, db, p, enabledOnly)
}

func (s *Store) ReconcileEnabledBackupRetention() error {
	return s.reconcileEnabledBackupRetention(context.Background(), s.db)
}

func (s *Store) reconcileEnabledBackupRetention(ctx context.Context, db backupTransactionDB) error {
	policies, err := s.ListBackupPolicies(BackupPolicyFilter{PlatformAdmin: true, Limit: 10001})
	if err != nil {
		return err
	}
	if len(policies) >= 10001 {
		return errors.New("policy retention inventory exceeds safety bound")
	}
	var failures []error
	for _, p := range policies {
		if err := ctx.Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if err := s.reconcileBackupRetention(ctx, db, p.ID, true); err != nil {
			failures = append(failures, err)
		}
	}
	return errors.Join(failures...)
}

func retentionExpired(policy model.BackupPolicy, rank int, created, now time.Time) bool {
	keep := policy.Retention.ProtectLatest
	if rank < keep {
		return false
	}
	count := policy.RetainCount
	if count <= 0 {
		count = policy.Retention.RetainCount
	}
	return (count > 0 && rank >= count) || (policy.Retention.RetainDays > 0 && created.Before(now.Add(-time.Duration(policy.Retention.RetainDays)*24*time.Hour)))
}

// Restore creation also locks the artifact row, so it cannot race an expiry.
const retentionEligibleSQL = `status='active' AND protected=FALSE
 AND NOT EXISTS (SELECT 1 FROM fugue_backup_restore_plans p WHERE p.artifact_id=fugue_backup_artifacts.id AND p.status NOT IN ('succeeded','failed','canceled') AND p.preview_json IS NULL)
 AND NOT EXISTS (SELECT 1 FROM fugue_backup_restore_runs r WHERE r.artifact_id=fugue_backup_artifacts.id AND r.status NOT IN ('succeeded','failed','canceled'))`

func (s *Store) PreviewBackupRetention(policyID string) ([]string, error) {
	ids := []string{}
	p, err := s.pgGetBackupPolicy(policyID, "", true)
	if err != nil {
		return nil, err
	}
	return withTimeoutValue(s, 30*time.Second, func(ctx context.Context) ([]string, error) {
		err := visitRetentionCandidates(ctx, s.db, p, time.Now().UTC(), func(id string, rank int, created time.Time) {
			ids = append(ids, id)
		})
		return ids, err
	})
}

type retentionReader interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

// Rank all eligible points the same way for review and execution. The
// callback can stream a digest without retaining the entire history.
func visitRetentionCandidates(ctx context.Context, db retentionReader, policy model.BackupPolicy, now time.Time, visit func(string, int, time.Time)) error {
	rows, err := db.QueryContext(ctx, `SELECT id,created_at FROM fugue_backup_artifacts WHERE policy_id=$1 AND `+retentionEligibleSQL+` ORDER BY created_at DESC,id DESC`, policy.ID)
	if err != nil {
		return mapDBErr(err)
	}
	defer rows.Close()
	for rank := 0; rows.Next(); rank++ {
		var id string
		var created time.Time
		if err := rows.Scan(&id, &created); err != nil {
			return err
		}
		if retentionExpired(policy, rank, created, now) {
			visit(id, rank, created)
		}
	}
	return mapDBErr(rows.Err())
}

var ErrRetentionReview = errors.New("backup_retention_review_required")

func (s *Store) ReviewBackupRetention(ctx context.Context, current model.BackupPolicy, proposed model.BackupRetentionPolicy) (model.BackupRetentionReview, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return reviewRetention(ctx, s.db, current, proposed)
}

func reviewRetention(ctx context.Context, db retentionReader, current model.BackupPolicy, proposed model.BackupRetentionPolicy) (model.BackupRetentionReview, error) {
	result := model.BackupRetentionReview{PolicyID: current.ID, Retention: proposed, ArtifactIDs: []string{}, BillingEffect: "unchanged_until_verified_cleanup"}
	next := current
	next.Retention, next.RetainCount = proposed, proposed.RetainCount
	h := sha256.New()
	enc := json.NewEncoder(h)
	_ = enc.Encode([]any{current.ID, current.TenantID, current.ProjectID, current.AppID, current.Target, current.Retention, current.RetainCount, proposed})
	now := time.Now().UTC()
	err := visitRetentionCandidates(ctx, db, next, now, func(id string, rank int, created time.Time) {
		if retentionExpired(current, rank, created, now) {
			return
		}
		result.NewlyExpiring++
		_ = enc.Encode(id)
		if len(result.ArtifactIDs) < 25 {
			result.ArtifactIDs = append(result.ArtifactIDs, id)
		}
	})
	result.RetentionDigest = hex.EncodeToString(h.Sum(nil))
	return result, err
}

// Check the exact policy that was authorized, then review the retention
// change under the lock used by cleanup. A stale edit must not undo a pause.
func verifyPolicyChange(ctx context.Context, tx *sql.Tx, next model.BackupPolicy) error {
	current, err := backuppg.ScanPolicy(tx.QueryRowContext(ctx, backupPolicySelectSQL()+` WHERE id=$1 FOR UPDATE`, next.ID))
	if errors.Is(err, ErrNotFound) && next.RetentionDigest == "" && next.Target.PolicyRevision == "" {
		return nil
	}
	if err != nil {
		return mapDBErr(err)
	}
	if current.TenantID != next.TenantID || current.ProjectID != next.ProjectID || current.AppID != next.AppID ||
		current.Target.PolicyRevision != next.Target.PolicyRevision {
		return ErrConflict
	}
	if current.Retention == next.Retention && current.RetainCount == next.RetainCount && next.RetentionDigest == "" {
		return nil
	}
	if next.Retention.Mode == "" {
		if current.Retention.Mode != "" || next.RetentionDigest != "" {
			return ErrRetentionReview
		}
		return nil
	}
	impact, err := reviewRetention(ctx, tx, current, next.Retention)
	if err != nil {
		return err
	}
	if (impact.NewlyExpiring > 0 || next.RetentionDigest != "") && impact.RetentionDigest != next.RetentionDigest {
		return ErrRetentionReview
	}
	return nil
}

type backupTransactionDB interface {
	BeginTx(context.Context, *sql.TxOptions) (*sql.Tx, error)
}

func reconcileRetentionCandidates(parent context.Context, db backupTransactionDB, policy model.BackupPolicy, enabledOnly bool) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	// Policy writers take an exclusive row lock. Keep the retention decision
	// consistent with the policy until all expiry transitions commit.
	policy, err = backuppg.ScanPolicy(tx.QueryRowContext(ctx, backupPolicySelectSQL()+` WHERE id=$1 FOR SHARE`, policy.ID))
	if err != nil {
		return mapDBErr(err)
	}
	if enabledOnly && (!policy.Enabled || policy.Status == model.BackupPolicyStatusDisabled) {
		return nil
	}
	ids := []string{}
	now := time.Now().UTC()
	err = visitRetentionCandidates(ctx, tx, policy, now, func(id string, rank int, created time.Time) { ids = append(ids, id) })
	if err != nil {
		return err
	}
	for _, id := range ids {
		var lockedID string
		if err := tx.QueryRowContext(ctx, `SELECT id FROM fugue_backup_artifacts WHERE id=$1 FOR UPDATE`, id).Scan(&lockedID); err != nil {
			return mapDBErr(err)
		}
		if _, err := tx.ExecContext(ctx, `UPDATE fugue_backup_artifacts SET status='expired',deleted_at=$2 WHERE id=$1 AND `+retentionEligibleSQL, id, now); err != nil {
			return mapDBErr(err)
		}
	}
	return tx.Commit()
}
