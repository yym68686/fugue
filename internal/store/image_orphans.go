package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"fugue/internal/imagecachepolicy"
	"fugue/internal/model"
)

func (s *Store) GetImageOrphanPolicy() (model.ImageOrphanPolicy, error) {
	p := imagecachepolicy.DefaultOrphanPolicy()

	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) (model.ImageOrphanPolicy, error) {
		var raw []byte
		err := s.db.QueryRowContext(ctx, `SELECT body FROM fugue_image_orphan_policies ORDER BY generation DESC LIMIT 1`).Scan(&raw)
		if errors.Is(err, sql.ErrNoRows) {
			return p, nil
		}
		if err != nil {
			return p, err
		}
		err = json.Unmarshal(raw, &p)
		return p, err
	})
}
func (s *Store) UpdateImageOrphanPolicy(p model.ImageOrphanPolicy, expected int64, actor string) (model.ImageOrphanPolicy, error) {
	p = imagecachepolicy.NormalizeOrphanPolicy(p)
	if expected < 0 {
		return p, ErrInvalidInput
	}
	if err := imagecachepolicy.ValidateOrphanPolicy(p); err != nil {
		return p, fmt.Errorf("%w: %v", ErrInvalidInput, err)
	}
	p.Generation = expected + 1
	p.UpdatedAt = time.Now().UTC()
	p.UpdatedBy = actor

	return withTxValue(s, 10*time.Second, func(ctx context.Context, tx *sql.Tx) (model.ImageOrphanPolicy, error) {
		var err error
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(315609238744292)`); err != nil {
			return p, err
		}
		var g int64
		if err = tx.QueryRowContext(ctx, `SELECT COALESCE(MAX(generation),0) FROM fugue_image_orphan_policies`).Scan(&g); err != nil {
			return p, err
		}
		if g != expected {
			return p, ErrConflict
		}
		raw, err := json.Marshal(p)
		if err != nil {
			return p, err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO fugue_image_orphan_policies(generation,body) VALUES($1,$2)`, p.Generation, raw); err != nil {
			return p, err
		}
		return p, nil
	})
}
func (s *Store) ListImageOrphanDecisions() ([]model.ImageOrphanDecision, error) {
	out := []model.ImageOrphanDecision{}

	return withTimeoutValue(s, 10*time.Second, func(ctx context.Context) ([]model.ImageOrphanDecision, error) {
		rows, err := s.db.QueryContext(ctx, `SELECT body FROM fugue_image_orphan_decisions ORDER BY id`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var raw []byte
			var d model.ImageOrphanDecision
			if err = rows.Scan(&raw); err != nil {
				return nil, err
			}
			if err = json.Unmarshal(raw, &d); err != nil {
				return nil, err
			}
			out = append(out, d)
		}
		return out, rows.Err()
	})
}

// Persist observations in one transaction; immutable transition events retain
// retirement/revocation evidence even when a current decision is superseded.
func (s *Store) SaveImageOrphanDecisions(items []model.ImageOrphanDecision) error {
	if len(items) == 0 {
		return nil
	}

	raw, err := json.Marshal(items)
	if err != nil {
		return err
	}
	return s.withTx(15*time.Second, func(ctx context.Context, tx *sql.Tx) error {
		if _, err = tx.ExecContext(ctx, `WITH incoming AS (SELECT value body FROM jsonb_array_elements($1::jsonb)) INSERT INTO fugue_image_orphan_events(decision_id,body) SELECT i.body->>'id',i.body FROM incoming i LEFT JOIN fugue_image_orphan_decisions d ON d.id=i.body->>'id' WHERE d.id IS NULL OR d.body->>'state' IS DISTINCT FROM i.body->>'state' OR d.body->>'policy_generation' IS DISTINCT FROM i.body->>'policy_generation'`, raw); err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `INSERT INTO fugue_image_orphan_decisions(id,body) SELECT value->>'id',value FROM jsonb_array_elements($1::jsonb) ON CONFLICT(id) DO UPDATE SET body=EXCLUDED.body`, raw); err != nil {
			return err
		}
		return nil
	})
}
func (s *Store) ImageOrphanContext(now time.Time) (model.ImageOrphanPolicy, map[string]model.ImageOrphanDecision, bool, string, error) {
	p, err := s.GetImageOrphanPolicy()
	if err != nil {
		return p, nil, false, "", err
	}
	items, err := s.ListImageOrphanDecisions()
	if err != nil {
		return p, nil, false, "", err
	}
	byID := map[string]model.ImageOrphanDecision{}
	for _, d := range items {
		byID[d.ID] = d
	}
	nodes, err := s.ListImageCacheNodeInventories(model.ImageCacheNodeInventoryFilter{})
	if err != nil {
		return p, nil, false, "", err
	}
	updaters, err := s.ListNodeUpdaters("", true)
	if err != nil {
		return p, nil, false, "", err
	}
	ok, reason := imagecachepolicy.OrphanCoverage(p, nodes, updaters, now)
	return p, byID, ok, reason, nil
}
