package store

import (
	"context"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/internal/workspacetransfer"
)

func (s *Store) ListIdleDataTransferIDs(ctx context.Context, before, now time.Time) ([]string, error) {
	out := []string{}
	rows, err := s.db.QueryContext(ctx, `SELECT id FROM fugue_data_transfers WHERE
   (status IN ('planned','running') AND direction IN ('upload','download') AND updated_at<$1 AND (expires_at IS NULL OR expires_at<$2))
   OR (status='canceled' AND error_code='idle_retired' AND plan_blobs_json<>'[]'::jsonb)
   ORDER BY updated_at,id LIMIT 20`, before, now)
	if err != nil {
		return nil, mapDBErr(err)
	}
	defer rows.Close()
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, mapDBErr(rows.Err())
}

// CancelIdleDataTransfer only admits the exact version the scheduler observed,
// without exposing arbitrary foreground transfer updates to the executor.
func (q APIStorageMaintenanceQueue) CancelIdleDataTransfer(id string, observed, idleBefore, now time.Time) (model.DataTransfer, error) {
	var transfer model.DataTransfer
	if id == "" || observed.IsZero() || idleBefore.IsZero() || !idleBefore.Before(now) {
		return transfer, ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(q.ctx, 10*time.Second)
	defer cancel()
	locked, err := q.WithDataReferenceLock(ctx, func() error {
		var err error
		transfer, err = workspacetransfer.ScanTransfer(q.conn.QueryRowContext(ctx, `
UPDATE fugue_data_transfers
SET status='canceled', error_code='idle_retired',
    error_message='retired after 30 days without activity; authorization expiry alone does not expire a task',
    updated_at=$4, finished_at=$4
WHERE id=$1 AND updated_at=$2 AND updated_at<$3 AND status IN ('planned','running')
  AND direction IN ('upload','download') AND (expires_at IS NULL OR expires_at<$4)
RETURNING id, COALESCE(tenant_id, ''), workspace_id, snapshot_id, version, message, direction, status, source, target, manifest_json, plan_blobs_json, part_size, expires_at, bytes_total, bytes_done, files_total, files_done, error_code, error_message, created_at, updated_at, started_at, finished_at, prewarm_cache_json
`, id, observed, idleBefore, now))
		if errors.Is(err, ErrNotFound) {
			return ErrConflict
		}
		return err
	})
	if err == nil && !locked {
		err = ErrConflict
	}
	return transfer, err
}

// ClearIdleDataTransferPlan drops provider handles after retirement has
// successfully aborted their uploads. It also accepts historical migrations.
func (q APIStorageMaintenanceQueue) ClearIdleDataTransferPlan(id string, updatedAt time.Time) error {
	if id == "" || updatedAt.IsZero() {
		return ErrInvalidInput
	}
	ctx, cancel := context.WithTimeout(q.ctx, 10*time.Second)
	defer cancel()
	locked, err := q.WithDataReferenceLock(ctx, func() error {
		result, err := q.conn.ExecContext(ctx, `UPDATE fugue_data_transfers SET plan_blobs_json='[]'::jsonb, updated_at=$3
WHERE id=$1 AND updated_at=$2 AND status='canceled' AND error_code='idle_retired'`, id, updatedAt, time.Now().UTC())
		if err != nil {
			return mapDBErr(err)
		}
		rows, err := result.RowsAffected()
		if err == nil && rows != 1 {
			err = ErrConflict
		}
		return err
	})
	if err == nil && !locked {
		err = ErrConflict
	}
	return err
}
