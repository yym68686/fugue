package schemamigrate

import "context"

// VerifiedSnapshotPredicate defines the active recovery points that can
// provide evidence for a policy. Share it with the status query so PostgreSQL
// can seek in creation order without parsing every historical manifest.
// IS TRUE keeps the entire proof as a single index predicate. Absent fields
// evaluate to NULL and do not qualify. Check current bindings at read time.
const VerifiedSnapshotPredicate = `(
    status='active' AND physical_deleted_at IS NULL AND kind='longhorn-snapshot'
    AND manifest_json->>'artifact_id'=id AND manifest_json->>'run_id'=run_id
    AND manifest_json->>'policy_id'=policy_id AND manifest_json->>'kind'=kind
    AND manifest_json->'metadata'->>'recovery_point_at'<>''
    AND manifest_json->'metadata'->>'remote_verified_at'<>''
    AND manifest_json->'metadata'->>'repository_verification' IN ('config_verified','referenced_objects_present')
    AND (manifest_json->'metadata'->>'config_sha256') ~ '^[0-9a-f]{64}$'
    AND ((target_type='persistent-storage' AND manifest_json->'metadata'->>'manifest_version'='2'
            AND manifest_json->'metadata'->>'source_scope'='service_volume')
      OR (target_type='app-database' AND manifest_json->'metadata'->>'source_scope'='managed_postgres'))
) IS TRUE`

// V1 plans/runs deliberately keep a null protocol. No inference or backfill
// from a historical mode or status may make one of them executable.
const BackupProtectionSQL = `
CREATE TABLE IF NOT EXISTS fugue_backup_requests (
    request_key text PRIMARY KEY, request_hash text NOT NULL,
    resource_id text NOT NULL, created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE IF EXISTS fugue_backup_restore_plans
    ADD COLUMN IF NOT EXISTS preview_json jsonb,
    ADD COLUMN IF NOT EXISTS expires_at timestamptz;
ALTER TABLE IF EXISTS fugue_backup_restore_runs
    ADD COLUMN IF NOT EXISTS execution_version integer,
    ADD COLUMN IF NOT EXISTS stage text,
    ADD COLUMN IF NOT EXISTS temporary_bytes bigint,
    ADD COLUMN IF NOT EXISTS verified_at timestamptz,
    ADD COLUMN IF NOT EXISTS verification text,
    ADD COLUMN IF NOT EXISTS receipt_json jsonb,
    ADD COLUMN IF NOT EXISTS lease_token text,
    ADD COLUMN IF NOT EXISTS lease_until timestamptz;
DO $migration$
BEGIN
 IF to_regclass('public.fugue_backup_restore_runs') IS NOT NULL THEN
    CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_isolated_plan ON fugue_backup_restore_runs(plan_id) WHERE execution_version=2;
    CREATE INDEX IF NOT EXISTS idx_fugue_isolated_pending ON fugue_backup_restore_runs(updated_at,id)
        WHERE execution_version=2 AND status IN ('ready','running');
 END IF;
 IF to_regclass('public.fugue_backup_artifacts') IS NOT NULL THEN
    CREATE UNIQUE INDEX IF NOT EXISTS idx_fugue_protected_result ON fugue_backup_artifacts(run_id)
        WHERE target_json->>'source_revision' IS NOT NULL AND kind='longhorn-snapshot';
    CREATE INDEX IF NOT EXISTS idx_fugue_protected_history ON fugue_backup_artifacts(app_id,project_id,target_type,created_at DESC,id DESC)
        WHERE status='active';
    CREATE INDEX IF NOT EXISTS idx_fugue_verified_snapshot_policy
        ON fugue_backup_artifacts(policy_id,created_at DESC,id DESC)
        WHERE ` + VerifiedSnapshotPredicate + `;
 END IF;
END $migration$;
`

func MigrateBackupProtection(ctx context.Context, databaseURL string) error {
	return applyStorageSchema(ctx, databaseURL, "backup protection", BackupProtectionSQL)
}
