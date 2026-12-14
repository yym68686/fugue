package apprelease

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"fugue/internal/model"
	releasevalues "fugue/internal/releaseflow/contract"
)

// Locate a candidate from any durable identity, including pre-receipt and
// legacy non-deterministic IDs. Read all matching receipts so a newer attempt
// cannot hide an earlier conflict. No execution or spec payload crosses the
// connection until ownership has been resolved.
func recoveryIDs(ctx context.Context, tx *sql.Tx, op model.Operation) (string, string, error) {
	var foreign bool
	err := tx.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM fugue_release_attempts a
		WHERE (a.source_operation_id=$1 OR a.root_operation_id=$1 OR a.failure_operation_id=$1)
		  AND (a.tenant_id<>$2 OR a.app_id<>$3)
		UNION ALL
		SELECT 1 FROM fugue_release_steps s JOIN fugue_release_attempts a ON a.id=s.release_attempt_id
		WHERE s.operation_id=$1 AND (a.tenant_id<>$2 OR a.app_id<>$3 OR s.tenant_id<>$2)
	)`, op.ID, op.TenantID, op.AppID).Scan(&foreign)
	if err != nil {
		return "", "", err
	}
	if foreign {
		return "", "", errors.New("rollout attempt owner differs")
	}

	var count int
	var candidateID, rollbackID string
	var conflictingRollback, incompleteReceipt bool
	err = tx.QueryRowContext(ctx, `
		WITH identities AS (
			SELECT id AS candidate_id, rollback_target_release_id AS rollback_id, false AS receipt
			FROM fugue_app_releases
			WHERE app_id=$1 AND tenant_id=$2 AND (id=$3 OR revision_workload_json->>'operation_id'=$4)
			UNION ALL
			SELECT CASE WHEN jsonb_typeof(s.payload_json->'candidate_release_id')='string' THEN s.payload_json->>'candidate_release_id' ELSE '' END,
			       CASE WHEN jsonb_typeof(s.payload_json->'stable_release_id')='string' THEN s.payload_json->>'stable_release_id' ELSE '' END,true
			FROM fugue_release_steps s JOIN fugue_release_attempts a ON a.id=s.release_attempt_id
			WHERE a.app_id=$1 AND a.tenant_id=$2 AND s.tenant_id=$2 AND s.operation_id=$4
			  AND s.status=$5 AND s.payload_json->>'phase'='candidate_create'
		), candidates AS (
			SELECT candidate_id,
			       COUNT(DISTINCT NULLIF(rollback_id,'')) AS rollback_count,
			       MIN(NULLIF(rollback_id,'')) AS rollback_id,
			       BOOL_OR(receipt AND (candidate_id='' OR rollback_id='')) AS incomplete_receipt
			FROM identities GROUP BY candidate_id
		)
		SELECT COUNT(*)::integer,
		       COALESCE(MIN(candidate_id),''),
		       COALESCE(MIN(rollback_id),''),
		       COALESCE(BOOL_OR(rollback_count > 1),false),
		       COALESCE(BOOL_OR(incomplete_receipt),false)
		FROM candidates`, op.AppID, op.TenantID, releasevalues.CandidateID(op), op.ID, model.ReleaseStepStatusCompleted).
		Scan(&count, &candidateID, &rollbackID, &conflictingRollback, &incompleteReceipt)
	if err != nil {
		return "", "", err
	}
	if incompleteReceipt {
		return "", "", errors.New("rollout creation receipt has incomplete identity")
	}
	if count > 1 {
		return "", "", errors.New("operation has multiple candidate releases")
	}
	if conflictingRollback {
		return "", "", errors.New("rollout rollback identity differs")
	}
	return candidateID, rollbackID, nil
}

func (s Repository) ReadRecovery(ctx context.Context, op model.Operation) (*releasevalues.RolloutRecovery, error) {
	if op.ID == "" || op.AppID == "" || op.TenantID == "" {
		return nil, s.invalidInput
	}
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true, Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	id, stable, err := recoveryIDs(ctx, tx, op)
	if err != nil || id == "" {
		return nil, err
	}
	if stable == "" || stable == id {
		return nil, fmt.Errorf("rollout release or rollback target is unavailable")
	}
	candidate, err := s.releaseForApp(ctx, tx, op.AppID, op.TenantID, id)
	if err != nil {
		return nil, fmt.Errorf("rollout candidate is unavailable: %w", err)
	}
	if candidate.RevisionWorkload != nil && candidate.RevisionWorkload.OperationID != op.ID {
		return nil, fmt.Errorf("revision belongs to another operation")
	}
	rollback, err := s.releaseForApp(ctx, tx, op.AppID, op.TenantID, stable)
	if err != nil {
		return nil, fmt.Errorf("rollout rollback target is unavailable: %w", err)
	}
	policy, err := s.trafficForApp(ctx, tx, op.AppID, op.TenantID)
	if err != nil {
		return nil, err
	}
	result, err := releasevalues.RecoverSelection(candidate, rollback, policy)
	if err != nil {
		return nil, err
	}
	return result, tx.Commit()
}
