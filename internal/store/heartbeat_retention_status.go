package store

import (
	"context"
	"database/sql"
	"io"
	"os"
	"path/filepath"
	"time"

	"fugue/internal/observationstorage"
)

const heartbeatRetentionStatusSQL = `SELECT owner, completed_at, completed_passes, total_deleted, integrity_failures
FROM fugue_observation_maintenance.heartbeat_retention_worker_progress`

// Project only redacted, committed state for the existing local diagnostics.
// Do not start a scheduler, open a second pool or call a worker mutation.
func (s *Store) heartbeatRetentionObservation(ctx context.Context, storagePolicyPath string) map[string]any {
	status := map[string]any{
		"policy": observationstorage.ObservationRetentionPolicy{}, "last_run_at": time.Time{},
		"policy_read_failed": false, "last_run_failed": false, "last_failure_stage": "",
		"last_failure_categories": []string(nil), "last_deleted_rows": map[string]int64{},
		"process_deleted_rows":       map[string]int64{}, // This API never deletes heartbeats.
		"diagnostic_job_ttl_seconds": 3600, "minimum_heartbeat_history_seconds": 86400,
		"minimum_probe_history_seconds": 604800, "capacity_semantics": "row budgets apply only after minimum protected history; physical bytes need vacuum/reuse",
		"projected_status_available": false,
	}
	if storagePolicyPath == "" {
		return status
	}
	if file, err := os.Open(filepath.Join(filepath.Dir(storagePolicyPath), "observation-retention.json")); err == nil {
		raw, err := io.ReadAll(io.LimitReader(file, 4097))
		file.Close()
		policy, parseErr := observationstorage.ParseObservationRetentionPolicy(raw)
		failed := err != nil || parseErr != nil
		status["policy_read_failed"] = failed
		if !failed {
			status["policy"] = policy
		}
	} else {
		status["policy_read_failed"] = true
	}
	if s.db == nil {
		return status
	}
	ctx, cancel := context.WithTimeout(ctx, 750*time.Millisecond)
	defer cancel()
	var owner string
	var at sql.NullTime
	var passes, deleted, failures int64
	err := s.db.QueryRowContext(ctx, heartbeatRetentionStatusSQL).Scan(&owner, &at, &passes, &deleted, &failures)
	if err != nil || owner != "worker" || passes < 0 || deleted < 0 || failures < 0 || failures > passes || at.Valid != (passes > 0) {
		status["last_run_failed"] = true
		status["last_failure_stage"] = "owner_status_unavailable"
		return status
	}
	status["projected_status_available"] = true
	status["writer_owner"] = owner
	status["last_run_at"] = at.Time.UTC()
	status["completed_passes"] = passes
	status["worker_total_deleted_rows"] = deleted
	status["worker_integrity_failures"] = failures
	return status
}
