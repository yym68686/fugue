package store

import (
	"context"
	"fugue/internal/model"
	"fugue/internal/store/internal/workspacetransfer"
	"time"
)

// Include terminal transfers until runtime resources have been reclaimed.
// Fresh successful caches need only their Job/credential cleanup, then expiry.
func (s *Store) ListDataPrewarmsForReconcile(limit int) ([]model.DataTransfer, error) {
	if limit < 1 || limit > 1000 {
		limit = 100
	}
	out := []model.DataTransfer{}
	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.DataTransfer, error) {
		rows, err := s.db.QueryContext(ctx, `SELECT id, COALESCE(tenant_id, ''), workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json FROM fugue_data_transfers
 WHERE direction='prewarm' AND COALESCE(prewarm_cache_json->>'state','')<>'removed'
 AND NOT (status='completed' AND COALESCE(prewarm_cache_json->>'worker_cleaned','false')='true' AND expires_at>now()) ORDER BY updated_at ASC LIMIT $1`, limit)
		if err != nil {
			return out, err
		}
		defer rows.Close()
		for rows.Next() {
			t, err := workspacetransfer.ScanTransfer(rows)
			if err != nil {
				return out, err
			}
			out = append(out, t)
		}
		return out, rows.Err()
	})
}
