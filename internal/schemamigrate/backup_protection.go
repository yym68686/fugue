package schemamigrate

import "context"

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
 END IF;
END $migration$;
`

func MigrateBackupProtection(ctx context.Context, databaseURL string) error {
	return applyStorageSchema(ctx, databaseURL, "backup protection", BackupProtectionSQL)
}
