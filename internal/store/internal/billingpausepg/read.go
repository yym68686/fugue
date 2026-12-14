package billingpausepg

import (
	"context"
	"database/sql"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

// Targets returns the active episodes the controller may reconcile.
func Targets(ctx context.Context, db *sql.DB) ([]contract.BillingPauseTarget, error) {
	rows, err := db.QueryContext(ctx, `
SELECT p.workload_id,p.kind,COALESCE(a.name,b.name,p.name),p.tenant_id,COALESCE(a.project_id,b.project_id)
FROM fugue_billing_workload_pauses p
LEFT JOIN fugue_apps a ON p.kind='app' AND a.id=p.workload_id AND a.tenant_id=p.tenant_id
LEFT JOIN fugue_backing_services b ON p.kind='postgres' AND b.id=p.workload_id AND b.tenant_id=p.tenant_id
WHERE COALESCE(a.status_json->>'phase', b.status, 'deleted') <> 'deleted'
ORDER BY p.kind,p.tenant_id,p.workload_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var targets []contract.BillingPauseTarget
	for rows.Next() {
		var target contract.BillingPauseTarget
		if err := rows.Scan(&target.ID, &target.Kind, &target.Name, &target.TenantID, &target.ProjectID); err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, rows.Err()
}

// List emits the tenant-scoped presentation state without exposing the hold
// generation or the write path.
func List(ctx context.Context, db *sql.DB, tenantID, projectID, appID string) ([]model.BillingWorkloadPause, error) {
	rows, err := db.QueryContext(ctx, `
SELECT p.workload_id,p.kind,COALESCE(a.name,b.name,p.name),p.paused_at,p.stopped_at
FROM fugue_billing_workload_pauses p
LEFT JOIN fugue_apps a ON p.kind='app' AND a.id=p.workload_id AND a.tenant_id=p.tenant_id
LEFT JOIN fugue_backing_services b ON p.kind='postgres' AND b.id=p.workload_id AND b.tenant_id=p.tenant_id
WHERE p.tenant_id=$1 AND (COALESCE(a.status_json->>'phase', b.status, 'deleted') <> 'deleted')
  AND ($2='' OR COALESCE(a.project_id,b.project_id)=$2)
  AND ($3='' OR p.workload_id=$3 OR b.owner_app_id=$3)
ORDER BY p.kind,p.name,p.workload_id`, tenantID, projectID, appID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pauses []model.BillingWorkloadPause
	for rows.Next() {
		var pause model.BillingWorkloadPause
		var stopped sql.NullTime
		if err := rows.Scan(&pause.ID, &pause.Kind, &pause.Name, &pause.PausedAt, &stopped); err != nil {
			return nil, err
		}
		pause.Phase = model.BillingWorkloadPausing
		if stopped.Valid {
			pause.Phase = model.BillingWorkloadPaused
		}
		pauses = append(pauses, pause)
	}
	return pauses, rows.Err()
}

type AppControlState struct {
	BillingPausePhase string
	TenantAccessHeld  bool
}

func (c AppControlState) Held() bool {
	return c.TenantAccessHeld || c.BillingPausePhase != ""
}

// AppControlStates reads tenant holds and billing intent independently of
// cached Kubernetes evidence, scoped to the app and tenant identities supplied
// by the caller.
func AppControlStates(ctx context.Context, db *sql.DB, apps []model.App) (map[string]AppControlState, error) {
	tenants := make(map[string]string, len(apps))
	ids := make([]string, 0, len(apps))
	for i := range apps {
		if apps[i].ID != "" && apps[i].TenantID != "" {
			tenants[apps[i].ID] = apps[i].TenantID
			ids = append(ids, apps[i].ID)
		}
	}
	if len(ids) == 0 {
		return nil, nil
	}
	rows, err := db.QueryContext(ctx, `
SELECT a.id,a.tenant_id,t.status=$2,p.workload_id IS NOT NULL,p.stopped_at IS NOT NULL
FROM fugue_apps a
JOIN fugue_tenants t ON t.id=a.tenant_id
LEFT JOIN fugue_billing_workload_pauses p
  ON p.tenant_id=a.tenant_id AND p.workload_id=a.id AND p.kind='app'
WHERE a.id=ANY($1::text[])`, ids, model.TenantStatusAccessHeld)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make(map[string]AppControlState)
	for rows.Next() {
		var id, tenant string
		var accessHeld, billingPaused, stopped bool
		if err := rows.Scan(&id, &tenant, &accessHeld, &billingPaused, &stopped); err != nil {
			return nil, err
		}
		if tenants[id] != tenant {
			continue
		}
		state := AppControlState{TenantAccessHeld: accessHeld}
		if billingPaused {
			state.BillingPausePhase = model.BillingWorkloadPausing
			if stopped {
				state.BillingPausePhase = model.BillingWorkloadPaused
			}
		}
		states[id] = state
	}
	return states, rows.Err()
}

// Held accepts a DB or the caller's open transaction. Admission decisions
// remain in the same transaction as their existing operation writes.
func Held(ctx context.Context, query interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}, tenantID, id string) (bool, error) {
	var held bool
	err := query.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_billing_workload_pauses WHERE tenant_id=$1 AND workload_id=$2)`, tenantID, id).Scan(&held)
	return held, err
}
