package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/model"
)

// BillingPauseTarget carries only the resource identity and placement needed
// by the Controller. Desired workload configuration is kept in its own store.
type BillingPauseTarget struct {
	model.BillingWorkloadPause
	TenantID  string
	ProjectID string
	RuntimeID string
}

func billingPaidAppRuntime(index billingStateIndex, app model.App, runtimeID string) bool {
	if isBillableManagedRuntimeType(index.runtimeType(runtimeID)) {
		return true
	}
	_, paid := publicRuntimeChargeComponentForResourcesWithIndex(index, app.TenantID, runtimeID, appEffectiveResources(app.Spec))
	return paid
}

func billingPaidPostgresRuntime(index billingStateIndex, service model.BackingService, runtimeID string) bool {
	if !isBillableManagedBackingService(service) || service.Spec.Postgres == nil {
		return false
	}
	if isBillableManagedRuntimeType(index.runtimeType(runtimeID)) {
		return true
	}
	_, paid := publicRuntimeChargeComponentForResourcesWithIndex(index, service.TenantID, runtimeID, backingServiceResources(service))
	return paid
}

func (snapshot TenantBillingSnapshot) BillingPauseTargets() []BillingPauseTarget {
	index := newBillingStateIndex(&storeProjection{Runtimes: snapshot.Runtimes})
	depleted := make(map[string]bool, len(snapshot.Billings))
	for _, record := range snapshot.Billings {
		depleted[record.TenantID] = record.BalanceMicroCents <= 0
	}
	appRuntimes := make(map[string]string, len(snapshot.Apps))
	var targets []BillingPauseTarget
	for _, app := range snapshot.Apps {
		runtimeID := strings.TrimSpace(app.Status.CurrentRuntimeID)
		if runtimeID == "" {
			runtimeID = app.Spec.RuntimeID
		}
		appRuntimes[app.ID] = runtimeID
		if !depleted[app.TenantID] || !billingPaidAppRuntime(index, app, runtimeID) {
			continue
		}
		targets = append(targets, BillingPauseTarget{
			BillingWorkloadPause: model.BillingWorkloadPause{ID: app.ID, Name: app.Name, Kind: model.BillingWorkloadApp},
			TenantID:             app.TenantID, ProjectID: app.ProjectID, RuntimeID: runtimeID,
		})
	}
	for _, db := range snapshot.BackingServices {
		runtimeID := backingServiceRuntimeID(db, appRuntimes[db.OwnerAppID])
		if !depleted[db.TenantID] || !billingPaidPostgresRuntime(index, db, runtimeID) || db.Spec.Postgres.Suspended {
			continue
		}
		targets = append(targets, BillingPauseTarget{
			BillingWorkloadPause: model.BillingWorkloadPause{ID: db.ID, Name: db.Name, Kind: model.BillingWorkloadPostgres},
			TenantID:             db.TenantID, ProjectID: db.ProjectID, RuntimeID: runtimeID,
		})
	}
	return targets
}

func (s *Store) BillingPauseTargets(ctx context.Context) ([]BillingPauseTarget, error) {
	rows, err := s.db.QueryContext(ctx, `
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
	var targets []BillingPauseTarget
	for rows.Next() {
		var target BillingPauseTarget
		if err := rows.Scan(&target.ID, &target.Kind, &target.Name, &target.TenantID, &target.ProjectID); err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, rows.Err()
}

func (s *Store) BillingWorkloadPauses(ctx context.Context, tenantID, projectID, appID string) ([]model.BillingWorkloadPause, error) {
	rows, err := s.db.QueryContext(ctx, `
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

// BeginBillingPause serializes with top-ups and resume. A preview or stale
// settlement result cannot write a hold after a top-up has cleared the debt.
func (s *Store) BeginBillingPause(ctx context.Context, target BillingPauseTarget, nodes []string) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	ledger, err := s.pgGetTenantBillingRecordTx(ctx, tx, target.TenantID, true)
	if err != nil || ledger.BalanceMicroCents > 0 {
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
	state, err := s.pgLoadTenantBillingStateTx(ctx, tx, target.TenantID)
	if err != nil {
		return false, err
	}
	index := newBillingStateIndex(&state)
	validPlacement := false
	switch target.Kind {
	case model.BillingWorkloadApp:
		for _, app := range state.Apps {
			if app.ID == target.ID && !isDeletedApp(app) && app.Spec.RuntimeID == target.RuntimeID &&
				(app.Status.CurrentRuntimeID == "" || app.Status.CurrentRuntimeID == target.RuntimeID) {
				validPlacement = billingPaidAppRuntime(index, app, target.RuntimeID)
				break
			}
		}
	case model.BillingWorkloadPostgres:
		if db, found := index.service(target.ID); found && db.Spec.Postgres != nil && !db.Spec.Postgres.Suspended {
			var fallback string
			for _, app := range state.Apps {
				if app.ID == db.OwnerAppID && app.Spec.RuntimeID != "" &&
					(app.Status.CurrentRuntimeID == "" || app.Status.CurrentRuntimeID == app.Spec.RuntimeID) {
					fallback = app.Spec.RuntimeID
					break
				}
			}
			validPlacement = backingServiceRuntimeID(db, fallback) == target.RuntimeID && billingPaidPostgresRuntime(index, db, target.RuntimeID)
		}
	}
	if !validPlacement {
		return false, nil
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

type BillingPauseEvidence struct {
	Generation time.Time
	Nodes      []string
}

// RunBillingPause holds the episode row lock across a bounded Kubernetes
// reconciliation. Resume cannot race with an obsolete scale-down write.
func (s *Store) RunBillingPause(ctx context.Context, tenantID, id string, reconcile func(*BillingPauseEvidence) (bool, error)) (bool, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	// Preserve charge through the last running observation, and keep the lock
	// order identical to resume and operation admission (ledger, then pause).
	if _, err := s.pgGetTenantBillingRecordTx(ctx, tx, tenantID, true); err != nil {
		return false, err
	}
	var evidence BillingPauseEvidence
	var kind string
	var nodesJSON []byte
	var stopped sql.NullTime
	err = tx.QueryRowContext(ctx, `SELECT paused_at,to_json(nodes),stopped_at,kind FROM fugue_billing_workload_pauses WHERE tenant_id=$1 AND workload_id=$2 FOR UPDATE`, tenantID, id).Scan(&evidence.Generation, &nodesJSON, &stopped, &kind)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if err := json.Unmarshal(nodesJSON, &evidence.Nodes); err != nil {
		return true, err
	}
	quiescent, err := reconcile(&evidence)
	if err != nil {
		return true, err
	}
	if quiescent && !stopped.Valid {
		if _, _, _, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, time.Now().UTC()); err != nil {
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
  AND ((stopped_at IS NOT NULL)<>$4 OR nodes IS DISTINCT FROM $5::text[])`, tenantID, id, evidence.Generation, quiescent, evidence.Nodes)
	if err != nil {
		return true, err
	}
	return true, tx.Commit()
}

func (s *Store) BillingWorkloadHeld(ctx context.Context, tenantID, id string) (bool, error) {
	return billingWorkloadHeld(ctx, s.db, tenantID, id)
}

type billingPauseQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func billingWorkloadHeld(ctx context.Context, query billingPauseQueryer, tenantID, id string) (bool, error) {
	var held bool
	err := query.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM fugue_billing_workload_pauses WHERE tenant_id=$1 AND workload_id=$2)`, tenantID, id).Scan(&held)
	return held, err
}

func (s *Store) ResumeBillingWorkload(ctx context.Context, tenantID, id string, principal model.Principal) error {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	record, state, index, err := s.pgAccrueTenantBillingTx(ctx, tx, tenantID, time.Now().UTC())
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
		return ErrNotFound
	}
	if err != nil {
		return err
	}
	if !principal.IsPlatformAdmin() &&
		(principal.TenantID != tenantID || !principal.AllowsProject(projectID) ||
			principal.AppID != "" && (kind != model.BillingWorkloadApp || principal.AppID != id) ||
			kind == model.BillingWorkloadApp && !principal.HasScope("app.scale") ||
			kind == model.BillingWorkloadPostgres && !principal.HasScope("app.write") && !principal.HasScope("app.deploy")) {
		return ErrBillingResumeForbidden
	}
	if !stopped.Valid {
		return fmt.Errorf("%w: workload shutdown is not verified", ErrConflict)
	}
	if record.BalanceMicroCents <= 0 {
		return ErrBillingBalanceDepleted
	}
	if kind == model.BillingWorkloadApp {
		for _, app := range state.Apps {
			if app.ID != id || app.Spec.Replicas <= 0 || !isBillableManagedRuntimeType(index.runtimeType(app.Spec.RuntimeID)) {
				continue
			}
			current := addResourceSpec(tenantManagedCommittedResourcesForBillingWithIndex(&state, index, record), tenantRecoveryReservedResources(&state, tenantID))
			additional := multiplyResourceSpec(appEffectiveResources(app.Spec), int64(max(0, app.Spec.Replicas-app.Status.CurrentReplicas)))
			if err := validateTenantManagedCapacityIncrease(record, current, addResourceSpec(current, additional)); err != nil {
				return err
			}
		}
	}
	if _, err := tx.ExecContext(ctx, `DELETE FROM fugue_billing_workload_pauses WHERE tenant_id=$1 AND workload_id=$2`, tenantID, id); err != nil {
		return err
	}
	return tx.Commit()
}

var (
	ErrBillingResumeForbidden = errors.New("workload resume requires write access")
	ErrBillingWorkloadPaused  = errors.New("workload paused for billing; replenish the balance and resume it explicitly")
)
