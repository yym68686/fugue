package apprelease

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	"fugue/internal/model"
	retirement "fugue/internal/releaseretirement/contract"
)

type RetirementTarget = retirement.Target

func (s Repository) RetirementTargets(ctx context.Context) ([]RetirementTarget, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT DISTINCT tenant_id, app_id FROM fugue_app_releases
			WHERE (role='candidate' AND status='failed') OR (role='previous' AND status='draining')
			OR (status='retired' AND revision_workload_json IS NOT NULL)
			OR (role='stable' AND status='serving' AND deployment_name<>'' AND service_name<>''
				AND COALESCE(revision_workload_json->>'deployment_name','')<>''
				AND COALESCE(revision_workload_json->>'service_name','')<>''
				AND deployment_name<>(revision_workload_json->>'deployment_name')
				AND service_name<>(revision_workload_json->>'service_name')) ORDER BY tenant_id, app_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var targets []RetirementTarget
	for rows.Next() {
		var target RetirementTarget
		if err := rows.Scan(&target.TenantID, &target.AppID); err != nil {
			return nil, err
		}
		targets = append(targets, target)
	}
	return targets, rows.Err()
}

// WriteWorkloadBindingTx follows the caller's lock and operation checks.
// Retirement sets the event time through its subsequent release update.
func (s Repository) WriteWorkloadBindingTx(ctx context.Context, tx *sql.Tx, releaseID string, binding *model.AppReleaseWorkload, updatedAt *time.Time) error {
	data, err := json.Marshal(binding)
	if err != nil {
		return err
	}
	if updatedAt == nil {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_app_releases SET revision_workload_json=$2 WHERE id=$1`, releaseID, data)
	} else {
		_, err = tx.ExecContext(ctx, `UPDATE fugue_app_releases SET revision_workload_json=$2,updated_at=$3 WHERE id=$1`, releaseID, data, *updatedAt)
	}
	return s.mapDBErr(err)
}

func marshalReleaseWorkload(workload *model.AppReleaseWorkload) ([]byte, error) {
	if workload == nil {
		return nil, nil
	}
	return json.Marshal(workload)
}
