// Package billingpausepg owns PostgreSQL billing pause episode transitions.
package billingpausepg

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"fugue/internal/model"
)

// Evidence is the only pause state the workload reconciler can supply. The
// repository owns the identity, generation, and commit of the locked episode.
type Evidence struct {
	Nodes []string
}

type LedgerOperation func(context.Context, *sql.Tx, string) error

// Reconcile preserves the ledger-before-episode lock order used by resume and
// operation admission. Keep the episode locked across the caller's bounded
// Kubernetes write so resume cannot race with an obsolete scale-down.
func Reconcile(ctx context.Context, db *sql.DB, tenantID, id string, lockLedger, accrue LedgerOperation, observe func(*Evidence) (bool, error)) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if err := lockLedger(ctx, tx, tenantID); err != nil {
		return false, err
	}
	var evidence Evidence
	var generation time.Time
	var kind string
	var nodesJSON []byte
	var stopped sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT paused_at,to_json(nodes),stopped_at,kind FROM fugue_billing_workload_pauses WHERE tenant_id=$1 AND workload_id=$2 FOR UPDATE`, tenantID, id).Scan(&generation, &nodesJSON, &stopped, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(nodesJSON, &evidence.Nodes); err != nil {
		return true, err
	}
	quiescent, err := observe(&evidence)
	if err != nil {
		return true, err
	}
	if quiescent && !stopped.Valid {
		// Charge through the last running observation before recording the stop.
		if err := accrue(ctx, tx, tenantID); err != nil {
			return true, err
		}
		if kind == model.BillingWorkloadApp {
			_, err = tx.ExecContext(ctx, `
UPDATE fugue_apps
SET status_json=(status_json-'current_release_started_at'-'current_release_ready_at') ||
  jsonb_build_object('current_replicas',0,'phase','disabled','observed_at',clock_timestamp(),'last_message','Workload paused for billing')
WHERE tenant_id=$1 AND id=$2 AND status_json->>'phase'<>'deleted'`, tenantID, id)
			if err != nil {
				return true, err
			}
		}
	}
	_, err = tx.ExecContext(ctx, `
UPDATE fugue_billing_workload_pauses
SET stopped_at=CASE WHEN $4 THEN COALESCE(stopped_at,clock_timestamp()) ELSE NULL END,nodes=$5::text[]
WHERE tenant_id=$1 AND workload_id=$2 AND paused_at=$3
  AND ((stopped_at IS NOT NULL)<>$4 OR nodes IS DISTINCT FROM $5::text[])`, tenantID, id, generation, quiescent, evidence.Nodes)
	if err != nil {
		return true, err
	}
	return true, tx.Commit()
}
