package store

import (
	"context"
	"database/sql"
	"errors"

	"fugue/internal/model"
	"fugue/internal/store/internal/backuppg"
)

// Keep app-scoped policy ownership and its target in the same transaction as
// the project move. Never relabel historical artifacts or execution records.
const moveDatabaseBackupProjectSQL = `
UPDATE fugue_backup_policies SET project_id=$4, target_project_id=$4,
 target_json=jsonb_set(target_json,'{project_id}',to_jsonb($4::text)),updated_at=now()
WHERE tenant_id=$1 AND target_tenant_id=$1 AND target_json->>'tenant_id'=$1
 AND app_id=$2 AND target_app_id=$2 AND target_json->>'app_id'=$2
 AND project_id=$3 AND target_project_id=$3 AND target_json->>'project_id'=$3
 AND scope='app' AND target_type='app-database' AND target_json->>'type'='app-database'`

// ReconcileDatabaseBackupProject repairs a pre-existing split after a move.
// Only the same app's currently owned database can qualify. The caller cannot
// supply a different database, tenant, backend, schedule or retention policy.
func (s *Store) ReconcileDatabaseBackupProject(ctx context.Context, actor model.Principal, appID, policyID, previous, current string) (model.BackupPolicy, error) {
	if !actor.IsPlatformAdmin() || previous == "" || current == "" || previous == current || policyID == "" || appID == "" {
		return model.BackupPolicy{}, ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return model.BackupPolicy{}, err
	}
	defer tx.Rollback()
	app, err := s.pgGetAppTx(ctx, tx, appID, true)
	if err != nil {
		return model.BackupPolicy{}, err
	}
	db, found, err := s.pgGetOwnedBackingServiceByAppAndTypeTx(ctx, tx, appID, model.BackingServiceTypePostgres, true)
	if err != nil {
		return model.BackupPolicy{}, err
	}
	if !found || app.ProjectID != current || db.ProjectID != current || db.TenantID != app.TenantID || db.Status != model.BackingServiceStatusActive || db.Provisioner != model.BackingServiceProvisionerManaged || db.Spec.Postgres == nil || db.Spec.Postgres.ServiceName == "" || db.Spec.Postgres.Database == "" {
		return model.BackupPolicy{}, ErrConflict
	}
	bound := false
	for _, b := range app.Bindings {
		if b.ServiceID == db.ID && b.AppID == app.ID && b.TenantID == app.TenantID {
			bound = true
		}
	}
	if !bound {
		return model.BackupPolicy{}, ErrConflict
	}
	query := moveDatabaseBackupProjectSQL + `
 AND id=$5 AND target_json->>'service_name'=$6 AND target_json->>'database'=$7
 AND EXISTS (SELECT 1 FROM fugue_projects WHERE id=$3 AND tenant_id=$1)
 AND NOT EXISTS (SELECT 1 FROM fugue_backup_runs WHERE policy_id=$5 AND status IN ('pending','running'))
 RETURNING ` + backuppg.PolicyColumns()
	policy, err := backuppg.ScanPolicy(tx.QueryRowContext(ctx, query, app.TenantID, appID, previous, current, policyID, db.Spec.Postgres.ServiceName, db.Spec.Postgres.Database))
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, ErrNotFound) {
		return model.BackupPolicy{}, ErrConflict
	}
	if err != nil {
		return model.BackupPolicy{}, err
	}
	event := mutationEvent([]model.Principal{actor}, "backup.policy.project.reconciled", "backup_policy", policyID, app.TenantID)
	event.Metadata["app_id"] = appID
	event.Metadata["previous_project_id"] = previous
	event.Metadata["project_id"] = current
	if err := s.commitMutation(ctx, tx, event); err != nil {
		return model.BackupPolicy{}, err
	}
	return policy, nil
}
