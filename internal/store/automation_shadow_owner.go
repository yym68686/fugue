package store

import (
	"bytes"
	"context"
	"database/sql"
	"fmt"
)

func (s *Store) ReadAutomationShadowCursor(ctx context.Context) ([]byte, error) {
	return s.ReadObservationCheckpoint(ctx, AutomationShadowCursorKey)
}

// CompareAndSwapAutomationShadowCursor updates only the shadow cursor and
// rechecks API ownership inside the same transaction as the write.
func (s *Store) CompareAndSwapAutomationShadowCursor(ctx context.Context, previous, next []byte) (bool, error) {
	return s.updateObservationCheckpoint(ctx, AutomationShadowCursorKey, func(current []byte) ([]byte, error) {
		if !bytes.Equal(previous, current) {
			return nil, ErrConflict
		}
		return next, nil
	}, lockAPIAutomationShadowWrite)
}

const (
	AutomationShadowOwnerKey  = "automation-shadow/owner/v1"
	AutomationShadowActorID   = "automation-shadow-control-loop"
	AutomationShadowCursorKey = "automation-shadow-cursor/v1"
)

// APIOwnsAutomationShadow reports whether the embedded evaluator can start a
// pass. Each evaluation write also checks ownership inside its transaction.
func (s *Store) APIOwnsAutomationShadow(ctx context.Context) (bool, error) {
	return apiOwnsAutomationShadow(ctx, s.db)
}

type automationShadowOwnerQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func apiOwnsAutomationShadow(ctx context.Context, query automationShadowOwnerQuery) (bool, error) {
	var owner string
	if err := query.QueryRowContext(ctx, `SELECT COALESCE((SELECT value FROM fugue_meta WHERE key=$1),'api')`, AutomationShadowOwnerKey).Scan(&owner); err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return true, nil
	case "worker":
		return false, nil
	default:
		return false, fmt.Errorf("invalid automation shadow owner")
	}
}

func lockAPIAutomationShadowWrite(ctx context.Context, tx *sql.Tx) (bool, error) {
	if _, err := tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock_shared(hashtextextended($1,0))`, AutomationShadowOwnerKey); err != nil {
		return false, err
	}
	return apiOwnsAutomationShadow(ctx, tx)
}

func requireAPIAutomationShadowWrite(ctx context.Context, tx *sql.Tx) error {
	owned, err := lockAPIAutomationShadowWrite(ctx, tx)
	if err != nil {
		return err
	}
	if !owned {
		return fmt.Errorf("automation shadow writer changed: %w", ErrConflict)
	}
	return nil
}
