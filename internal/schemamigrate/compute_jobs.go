package schemamigrate

// Jobs retain their original ownership and receipt independently of app
// history. Pending and running rows share a single capacity reservation.
// There is never a second dispatch for a claimed execution.
const ComputeJobsSQL = `
CREATE TABLE IF NOT EXISTS fugue_compute_jobs (
 id text PRIMARY KEY,
 tenant_id text NOT NULL, project_id text NOT NULL, app_id text NOT NULL,
 runtime_id text NOT NULL, image text NOT NULL, actor_id text NOT NULL,
 request_key text NOT NULL, request_hash text NOT NULL, inputs jsonb,
 cpu_millicores integer NOT NULL CHECK(cpu_millicores BETWEEN 25 AND 4000),
 memory_mebibytes integer NOT NULL CHECK(memory_mebibytes BETWEEN 64 AND 8192),
 ephemeral_storage_mebibytes integer NOT NULL CHECK(ephemeral_storage_mebibytes BETWEEN 64 AND 16384),
 timeout_seconds integer NOT NULL CHECK(timeout_seconds BETWEEN 30 AND 7200),
 status text NOT NULL DEFAULT 'queued'
   CHECK(status IN ('queued','starting','running','unknown','succeeded','failed','timed_out')),
 reason text NOT NULL DEFAULT '', pod_uid text NOT NULL DEFAULT '',
 exit_code integer, started_at timestamptz, finished_at timestamptz,
 log_tail text, log_truncated boolean NOT NULL DEFAULT false,
 next_check timestamptz DEFAULT now(), revision bigint NOT NULL DEFAULT 0,
 created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(tenant_id, project_id, app_id, request_key),
 CHECK((finished_at IS NOT NULL)=(status IN ('succeeded','failed','timed_out'))),
 CHECK(finished_at IS NULL OR inputs IS NULL),
 CHECK(status<>'succeeded' OR (exit_code IS NOT NULL AND exit_code=0 AND started_at IS NOT NULL))
);
CREATE UNIQUE INDEX IF NOT EXISTS fugue_compute_jobs_active_app
 ON fugue_compute_jobs(app_id) WHERE finished_at IS NULL;
CREATE INDEX IF NOT EXISTS fugue_compute_jobs_capacity
 ON fugue_compute_jobs(tenant_id) WHERE finished_at IS NULL;
CREATE INDEX IF NOT EXISTS fugue_compute_jobs_history
 ON fugue_compute_jobs(app_id, created_at DESC, id DESC);
CREATE INDEX IF NOT EXISTS fugue_compute_jobs_due
 ON fugue_compute_jobs(next_check,id) WHERE next_check IS NOT NULL;
CREATE INDEX IF NOT EXISTS fugue_compute_jobs_expiry
 ON fugue_compute_jobs(finished_at) WHERE log_tail IS NOT NULL;
`
