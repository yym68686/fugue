package store

import (
	"context"
	"database/sql"

	"fugue/internal/model"
	"fugue/internal/workloadidentity"
)

func (s *Store) ReadWorkloadIdentity(ctx context.Context, appID string) (workloadidentity.Claims, error) {
	var out workloadidentity.Claims
	err := s.db.QueryRowContext(ctx, `
SELECT a.tenant_id, a.project_id, a.id, p.mode, p.generation
FROM fugue_apps a JOIN fugue_app_identity_policies p ON p.app_id = a.id
WHERE a.id = $1 AND lower(trim(COALESCE(a.status_json->>'phase', ''))) NOT IN ('deleted', 'deleting', 'disabled')
`, appID).Scan(&out.TenantID, &out.ProjectID, &out.AppID, &out.Mode, &out.Generation)
	return out, mapDBErr(err)
}

func (s *Store) SetWorkloadIdentity(ctx context.Context, app model.App, actor model.Principal, mode string) error {
	if mode != workloadidentity.ModeDisabled && mode != workloadidentity.ModeSelf && mode != workloadidentity.ModeChildManager {
		return ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var appID string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM fugue_apps WHERE id=$1 AND tenant_id=$2 AND project_id=$3
		AND lower(trim(COALESCE(status_json->>'phase', ''))) NOT IN ('deleted', 'deleting') FOR SHARE`,
		app.ID, app.TenantID, app.ProjectID).Scan(&appID); err != nil {
		return mapDBErr(err)
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_app_identity_policies (app_id, mode, generation)
		VALUES ($1, $2, $3) ON CONFLICT (app_id) DO UPDATE SET mode = EXCLUDED.mode, generation = EXCLUDED.generation`,
		appID, mode, model.NewID("wkgen")); err != nil {
		return err
	}
	if err := s.pgAppendAuditEventTx(ctx, tx, model.AuditEvent{
		TenantID: app.TenantID, ActorType: actor.ActorType, ActorID: actor.ActorID,
		Action: "app.workload_identity.set", TargetType: "app", TargetID: appID,
		Metadata: map[string]string{"mode": mode},
	}); err != nil {
		return err
	}
	return tx.Commit()
}

func (s *Store) WorkloadControlsChild(ctx context.Context, principal model.Principal, childID string) (bool, error) {
	if principal.WorkloadMode != workloadidentity.ModeChildManager || childID == "" || childID == principal.AppID {
		return false, nil
	}
	var allowed bool
	err := s.db.QueryRowContext(ctx, `
SELECT EXISTS (
 SELECT 1 FROM fugue_workload_children c
 JOIN fugue_apps a ON a.id = c.child_app_id
 WHERE c.parent_app_id=$1 AND c.child_app_id=$2 AND a.tenant_id=$3 AND a.project_id=$4
)`, principal.AppID, childID, principal.TenantID, principal.ProjectID).Scan(&allowed)
	return allowed, err
}

func (s *Store) WorkloadChildIDs(ctx context.Context, principal model.Principal) ([]string, error) {
	if principal.WorkloadMode != workloadidentity.ModeChildManager {
		return nil, nil
	}
	rows, err := s.db.QueryContext(ctx, `
SELECT a.id FROM fugue_workload_children c JOIN fugue_apps a ON a.id = c.child_app_id
WHERE c.parent_app_id=$1 AND a.tenant_id=$2 AND a.project_id=$3
AND lower(trim(COALESCE(a.status_json->>'phase', ''))) NOT IN ('deleted', 'deleting')
ORDER BY a.created_at, a.id`, principal.AppID, principal.TenantID, principal.ProjectID)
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

// The child relation is established in the same transaction as the app row.
// Lock the live policy so creation cannot commit after a completed revocation.
func insertWorkloadChild(ctx context.Context, tx *sql.Tx, principal model.Principal, child model.App) error {
	if principal.ActorType != model.ActorTypeWorkload || principal.WorkloadMode != workloadidentity.ModeChildManager ||
		principal.AppID == "" || principal.WorkloadGeneration == "" || principal.TenantID != child.TenantID ||
		principal.ProjectID != child.ProjectID {
		return ErrInvalidInput
	}
	var parent string
	err := tx.QueryRowContext(ctx, `
SELECT p.app_id FROM fugue_app_identity_policies p JOIN fugue_apps a ON a.id=p.app_id
WHERE p.app_id=$1 AND p.mode='child_manager' AND p.generation=$2
AND a.tenant_id=$3 AND a.project_id=$4
AND lower(trim(COALESCE(a.status_json->>'phase', ''))) NOT IN ('deleted', 'deleting', 'disabled')
FOR SHARE OF p,a`, principal.AppID, principal.WorkloadGeneration, child.TenantID, child.ProjectID).Scan(&parent)
	if err != nil {
		return mapDBErr(err)
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO fugue_workload_children (child_app_id,parent_app_id) VALUES ($1,$2)`, child.ID, parent)
	return err
}
