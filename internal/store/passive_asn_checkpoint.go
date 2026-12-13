package store

import (
	"context"
	"database/sql"
	"errors"
)

const (
	passiveASNCheckpointKey = "edge-passive-asn-comparison/v1"
	passiveASNWriterKey     = "edge-passive-asn-writer/v1"
)

// ReadPassiveASNCheckpoint preserves the checkpoint consumed by serving paths
// independently of the process that generated it.
func (s *Store) ReadPassiveASNCheckpoint(ctx context.Context) ([]byte, error) {
	return s.ReadObservationCheckpoint(ctx, passiveASNCheckpointKey)
}

// WithAPIPassiveASNObservation keeps the existing single scheduler while
// avoiding collection when a different process owns the durable checkpoint.
// This preflight is an optimization; it does not authorize a write.
func (s *Store) WithAPIPassiveASNObservation(ctx context.Context, run func() error) (bool, error) {
	scheduled := false
	err := s.WithPassiveForwardingObservation(ctx, func(owned bool) error {
		scheduled = owned
		if !owned {
			return nil
		}
		return run()
	})
	return scheduled, err
}

func (s *Store) WithPassiveForwardingObservation(ctx context.Context, run func(bool) error) error {
	_, err := s.withAdvisoryLock(ctx, passiveASNCheckpointKey, func(ctx context.Context, conn *sql.Conn) error {
		owned, err := apiOwnsPassiveASN(ctx, conn)
		if err != nil {
			return err
		}
		return run(owned)
	})
	return err
}

// UpdateAPIPassiveASNCheckpoint rechecks ownership on the same transaction
// that advances the checkpoint. Any eventual transfer must take the exclusive
// form of this lock before changing the owner row.
func (s *Store) UpdateAPIPassiveASNCheckpoint(ctx context.Context, update func([]byte) ([]byte, error)) (bool, error) {
	return s.updateObservationCheckpoint(ctx, passiveASNCheckpointKey, update, lockAPIPassiveASNWrite)
}

func lockAPIPassiveASNWrite(ctx context.Context, tx *sql.Tx) (bool, error) {
	var locked bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, passiveASNWriterKey).Scan(&locked); err != nil || !locked {
		return false, err
	}
	return apiOwnsPassiveASN(ctx, tx)
}

type passiveASNWriterQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func apiOwnsPassiveASN(ctx context.Context, query passiveASNWriterQuery) (bool, error) {
	var owner string
	if err := query.QueryRowContext(ctx, `SELECT COALESCE((SELECT value FROM fugue_meta WHERE key=$1),'api')`, passiveASNWriterKey).Scan(&owner); err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return true, nil
	case "observation-worker":
		return false, nil
	default:
		return false, errors.New("invalid passive ASN writer")
	}
}
