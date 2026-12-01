package billingpausepg

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

// Begin serializes with top-ups, reconciliation and resume. The ledger and
// placement checks use the same transaction as the episode insert.
func Begin(ctx context.Context, db *sql.DB, target contract.BillingPauseTarget, nodes []string,
	lockBalance func(context.Context, *sql.Tx, string) (int64, error),
	checkPlacement func(context.Context, *sql.Tx, contract.BillingPauseTarget) (bool, error),
) (bool, error) {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	balance, err := lockBalance(ctx, tx, target.TenantID)
	if err != nil || balance > 0 {
		return false, err
	}
	var active bool
	if err := tx.QueryRowContext(ctx, `
SELECT EXISTS(SELECT 1 FROM fugue_operations
WHERE tenant_id=$1 AND (app_id=$2 OR service_id=$2)
  AND status IN ($3,$4,$5))`, target.TenantID, target.ID,
		model.OperationStatusPending, model.OperationStatusRunning, model.OperationStatusWaitingAgent).Scan(&active); err != nil || active {
		return false, err
	}
	validPlacement, err := checkPlacement(ctx, tx, target)
	if err != nil || !validPlacement {
		return false, err
	}
	if nodes == nil {
		nodes = []string{}
	}
	result, err := tx.ExecContext(ctx, `
INSERT INTO fugue_billing_workload_pauses (tenant_id, workload_id, kind, name, paused_at, nodes)
SELECT $1,$2,$3,$4,clock_timestamp(),$5::text[]
WHERE ($3='app' AND EXISTS(SELECT 1 FROM fugue_apps WHERE id=$2 AND tenant_id=$1 AND project_id=$6 AND status_json->>'phase'<>'deleted'))
   OR ($3='postgres' AND EXISTS(SELECT 1 FROM fugue_backing_services WHERE id=$2 AND tenant_id=$1 AND project_id=$6 AND status<>'deleted'))
ON CONFLICT (workload_id) DO NOTHING`, target.TenantID, target.ID, target.Kind, target.Name, nodes, target.ProjectID)
	if err != nil {
		return false, err
	}
	created, err := result.RowsAffected()
	if err != nil {
		return false, err
	}
	return created == 1, tx.Commit()
}

// Resume checks the current actor and shutdown evidence under the episode lock.
// The ledger adapter settles first and returns a capacity check bound to that
// settlement snapshot.
func Resume(ctx context.Context, db *sql.DB, tenantID, id string, principal model.Principal,
	settle func(context.Context, *sql.Tx, string) (balance int64, checkAppCapacity func(string) error, err error),
) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	balance, checkAppCapacity, err := settle(ctx, tx, tenantID)
	if err != nil {
		return err
	}
	var kind, projectID string
	var stopped sql.NullTime
	err = tx.QueryRowContext(ctx, `
SELECT p.kind,p.stopped_at,COALESCE(a.project_id,b.project_id)
FROM fugue_billing_workload_pauses p
LEFT JOIN fugue_apps a ON p.kind='app' AND a.id=p.workload_id AND a.tenant_id=p.tenant_id
LEFT JOIN fugue_backing_services b ON p.kind='postgres' AND b.id=p.workload_id AND b.tenant_id=p.tenant_id
WHERE p.tenant_id=$1 AND p.workload_id=$2 AND COALESCE(a.status_json->>'phase',b.status,'deleted')<>'deleted'
FOR UPDATE OF p`, tenantID, id).Scan(&kind, &stopped, &projectID)
	if errors.Is(err, sql.ErrNoRows) {
		return contract.ErrNotFound
	}
	if err != nil {
		return err
	}
	if !principal.IsPlatformAdmin() &&
		(principal.TenantID != tenantID || !principal.AllowsProject(projectID) ||
			principal.AppID != "" && (kind != model.BillingWorkloadApp || principal.AppID != id) ||
			kind == model.BillingWorkloadApp && !principal.HasScope("app.scale") ||
			kind == model.BillingWorkloadPostgres && !principal.HasScope("app.write") && !principal.HasScope("app.deploy")) {
		return contract.ErrBillingResumeForbidden
	}
	if !stopped.Valid {
		return fmt.Errorf("%w: workload shutdown is not verified", contract.ErrConflict)
	}
	if balance <= 0 {
		return contract.ErrBillingBalanceDepleted
	}
	if kind == model.BillingWorkloadApp {
		if err := checkAppCapacity(id); err != nil {
			return err
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_billing_workload_pauses WHERE tenant_id=$1 AND workload_id=$2`, tenantID, id); err != nil {
		return err
	}
	return tx.Commit()
}
