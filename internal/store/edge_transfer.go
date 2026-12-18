package store

import (
	"context"
	"encoding/json"

	"fugue/internal/edgetransfer"
)

// Serialize only acknowledgements for the same Edge. One bounded read and
// one write cover a batch, including transactions first observed after a
// restart. Duplicates don't touch the row or advance its retention clock.
func (s *Store) RecordEdgeTransfers(ctx context.Context, batch edgetransfer.Batch) error {
	if !batch.Valid() {
		return ErrInvalidInput
	}
	edge := batch.Receipts[0].Node
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,0))`, "edge-transfer/"+edge); err != nil {
		return err
	}
	pending := make(map[string]edgetransfer.Receipt, len(batch.Receipts))
	ids := make([]string, 0, len(batch.Receipts))
	for _, r := range batch.Receipts {
		ids = append(ids, r.Transaction)
		pending[r.Transaction] = r
	}
	keys, err := json.Marshal(ids)
	if err != nil {
		return err
	}
	rows, err := tx.QueryContext(ctx, `SELECT edge_group_id,receipt FROM fugue_edge_transfer_receipts
 WHERE edge_id=$1 AND transaction_id IN (SELECT jsonb_array_elements_text($2::jsonb))`, edge, string(keys))
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var stored edgetransfer.Receipt
		var group string
		var raw []byte
		if err := rows.Scan(&group, &raw); err != nil {
			return err
		}
		if err := json.Unmarshal(raw, &stored); err != nil {
			return err
		}
		if group != batch.Group || !stored.Valid() {
			return edgetransfer.ErrConflict
		}
		latest, err := edgetransfer.Latest(stored, pending[stored.Transaction])
		if err != nil {
			return err
		}
		if latest.Sequence == stored.Sequence {
			delete(pending, stored.Transaction)
		}
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(pending) > 0 {
		body, err := json.Marshal(pending)
		if err != nil {
			return err
		}
		_, err = tx.ExecContext(ctx, `INSERT INTO fugue_edge_transfer_receipts (edge_id, transaction_id, edge_group_id, receipt)
 SELECT $1, key, $2, value FROM jsonb_each($3::jsonb)
 ON CONFLICT (edge_id, transaction_id) DO UPDATE SET receipt=excluded.receipt, recorded_at=now()`, edge, batch.Group, string(body))
		if err != nil {
			return err
		}
	}
	return tx.Commit()
}
