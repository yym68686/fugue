package store

import (
	"context"
	"encoding/json"
	"time"

	"fugue/internal/model"
)

// The history limit is a presentation choice, never a protection or usage
// boundary. Keep object totals separate from incremental shared blocks,
// whose billable storage is known only from the repository inventory.
func (s *Store) AppBackupEvidence(parent context.Context, app model.App, policies []model.BackupPolicy) (map[string]model.BackupPosture, error) {
	ctx, cancel := context.WithTimeout(parent, 5*time.Second)
	defer cancel()
	// Bind all visible policy IDs in one statement. Never combine a dump
	// success with the point or verification time of a different policy.
	type target struct {
		Kind   string `json:"kind"`
		Policy string `json:"policy"`
	}
	targets := make([]target, len(policies))
	for i, p := range policies {
		targets[i] = target{p.Target.Type, p.ID}
	}
	input, err := json.Marshal(targets)
	if err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `
WITH targets AS (SELECT * FROM jsonb_to_recordset($4::jsonb) AS t(kind text,policy text)),
 totals AS (
   SELECT target_type,coalesce(sum(size_bytes) FILTER (WHERE kind<>'longhorn-snapshot' AND billable),0) AS billable_bytes,
       bool_or(kind='longhorn-snapshot') AS shared
   FROM fugue_backup_artifacts WHERE tenant_id=$1 AND project_id=$2 AND app_id=$3
     AND billable AND physical_deleted_at IS NULL
   GROUP BY target_type
 )
SELECT coalesce(nullif(t.policy,''),t.kind),COALESCE(m.billable_bytes,0),COALESCE(m.shared,false),
       COALESCE(a.id,''),coalesce(a.manifest_json->'metadata'->>'recovery_point_at',''),
       coalesce(a.manifest_json->'metadata'->>'remote_verified_at',''),
       coalesce(a.manifest_json->'metadata'->>'consistency',''),coalesce(last_run.error_code,''),
       coalesce(a.logical_bytes::text,''), coalesce(a.manifest_json->'metadata'->>'uploaded_bytes',''),
       coalesce(d.artifact_id,''),coalesce(d.status,''),d.verified_at
FROM targets t LEFT JOIN totals m ON m.target_type=t.kind
LEFT JOIN LATERAL (
 SELECT a.id,a.manifest_json,a.logical_bytes FROM fugue_backup_artifacts a
 WHERE a.tenant_id=$1 AND a.project_id=$2 AND a.app_id=$3 AND a.target_type=t.kind
   AND (t.policy='' OR a.policy_id=t.policy) AND a.status='active'
   AND a.manifest_json->'metadata'->>'remote_verified_at' IS NOT NULL
   AND a.kind='longhorn-snapshot' AND a.physical_deleted_at IS NULL
   AND a.manifest_json->'metadata'->>'repository_verification' IN ('config_verified','referenced_objects_present')
   AND a.manifest_json->>'artifact_id'=a.id AND a.manifest_json->>'run_id'=a.run_id
   AND (a.manifest_json->'metadata'->>'config_sha256') ~ '^[0-9a-f]{64}$'
   AND (t.kind<>'persistent-storage' OR (
        a.manifest_json->'metadata'->>'manifest_version'='2' AND a.manifest_json->'metadata'->>'source_scope'='service_volume'
        AND (t.policy='' OR EXISTS (SELECT 1 FROM fugue_backup_policies p WHERE p.id=t.policy
            AND p.target_json->>'source_revision'=a.target_json->>'source_revision'
            AND p.target_json->>'source_id'=a.target_json->>'source_id' AND p.backend_id=a.backend_id))))
 ORDER BY a.created_at DESC,a.id DESC LIMIT 1
) a ON true
LEFT JOIN LATERAL (
 SELECT r.error_code FROM fugue_backup_runs r
 WHERE r.tenant_id=$1 AND r.project_id=$2 AND r.app_id=$3 AND r.target_type=t.kind AND (t.policy='' OR r.policy_id=t.policy)
 ORDER BY r.created_at DESC,r.id DESC LIMIT 1
) last_run ON true
LEFT JOIN LATERAL (
 SELECT r.artifact_id,r.status,r.verified_at FROM fugue_backup_restore_runs r
 JOIN fugue_backup_artifacts b ON b.id=r.artifact_id
 WHERE r.tenant_id=$1 AND r.project_id=$2 AND r.app_id=$3 AND b.target_type=t.kind
   AND (t.policy='' OR b.policy_id=t.policy) AND r.execution_version=2 AND r.mode='clone'
 ORDER BY r.created_at DESC,r.id DESC LIMIT 1
) d ON true`, app.TenantID, app.ProjectID, app.ID, string(input))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[string]model.BackupPosture, len(policies))
	for rows.Next() {
		var p model.BackupPosture
		var key, point, verified string
		var shared bool
		if err := rows.Scan(&key, &p.BillableBytes, &shared, &p.RecoveryArtifactID, &point, &verified, &p.Consistency, &p.LatestErrorCode, &p.RecoveryLogicalBytes, &p.RecoveryUploadedBytes, &p.DrillArtifactID, &p.RestoreDrillStatus, &p.DrillAt); err != nil {
			return nil, err
		}
		p.MeteringScope = "exclusive_objects"
		if shared {
			p.MeteringScope = "shared_repository"
		}
		if t, err := time.Parse(time.RFC3339Nano, point); err == nil {
			p.RecoveryPointAt = &t
		}
		if t, err := time.Parse(time.RFC3339Nano, verified); err == nil {
			p.RemoteVerifiedAt = &t
		}
		if p.RestoreDrillStatus == "" {
			p.RestoreDrillStatus = "untested"
		} else if p.RestoreDrillStatus == model.BackupRestoreStatusReady {
			p.RestoreDrillStatus = model.BackupRestoreStatusRunning
		}
		out[key] = p
	}
	return out, rows.Err()
}
