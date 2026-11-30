package store

import (
	"context"
	"time"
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

// ClearIdleDataTransferPlan drops provider handles after retirement has
// successfully aborted their uploads. It also accepts historical migrations.
func (s *Store) ClearIdleDataTransferPlan(id string, updatedAt time.Time) error {
	if id == "" || updatedAt.IsZero() {
		return ErrInvalidInput
	}
	_, err := dataReferenceMutation(s, func() (int64, error) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		result, err := s.db.ExecContext(ctx, `UPDATE fugue_data_transfers SET plan_blobs_json='[]'::jsonb, updated_at=$3
WHERE id=$1 AND updated_at=$2 AND status='canceled' AND error_code='idle_retired'`, id, updatedAt, time.Now().UTC())
		if err != nil {
			return 0, mapDBErr(err)
		}
		rows, err := result.RowsAffected()
		if err == nil && rows != 1 {
			err = ErrConflict
		}
		return rows, err
	})
	return err
}
