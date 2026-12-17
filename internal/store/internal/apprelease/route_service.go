package apprelease

import (
	"context"
	"database/sql"
	"encoding/json"
)

// A promoted release keeps its identity when it moves to the canonical
// Service. Match the concrete original Service even in unweighted artifacts.
type RouteServiceTarget struct {
	TenantID string `json:"tenant_id"`
	AppID    string `json:"app_id"`
	Hostname string `json:"hostname"`
}

// Hold matching release rows through the publication commit so a rebind
// cannot overtake an admission decision about the original Service.
func LockReboundRouteServiceTargets(ctx context.Context, tx *sql.Tx, targets []RouteServiceTarget) (string, error) {
	return reboundRouteService(ctx, tx, targets, true)
}

// ReadReboundRouteService is advisory only. A rollback or admission must
// recheck under LockReboundRouteServiceTargets before changing either lane.
func ReadReboundRouteService(ctx context.Context, db *sql.DB, targets []RouteServiceTarget) (string, error) {
	return reboundRouteService(ctx, db, targets, false)
}

func reboundRouteService(ctx context.Context, db rowsQueryer, targets []RouteServiceTarget, lock bool) (string, error) {
	if len(targets) == 0 {
		return "", nil
	}
	raw, err := json.Marshal(targets)
	if err != nil {
		return "", err
	}
	query := `
SELECT r.id,r.service_name,r.deployment_name,r.revision_workload_json->>'service_name',r.revision_workload_json->>'deployment_name'
FROM jsonb_to_recordset($1::jsonb) AS t(tenant_id text,app_id text,hostname text)
JOIN fugue_app_releases r ON r.tenant_id=t.tenant_id AND r.app_id=t.app_id
WHERE t.hostname=(r.revision_workload_json->>'service_name')||'.'||(r.revision_workload_json->>'namespace')||'.svc.cluster.local'
ORDER BY r.id`
	if lock {
		query += " FOR SHARE OF r"
	}
	rows, err := db.QueryContext(ctx, query, string(raw))
	if err != nil {
		return "", err
	}
	defer rows.Close()
	for rows.Next() {
		var id, service, deployment, originalService, originalDeployment string
		if err := rows.Scan(&id, &service, &deployment, &originalService, &originalDeployment); err != nil {
			return "", err
		}
		if service != originalService || deployment != originalDeployment {
			return id, nil
		}
	}
	return "", rows.Err()
}
