package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"fugue/internal/qualityrollup/contract"
)

var errBuilderAdmissionCheckpointScope = errors.New("builder admission checkpoint ownership does not match the writer")

// Observation checkpoints contain only rebuildable runtime facts. They never
// change configuration, release authority, backup metadata, or serving LKG.
func (s *Store) ReadObservationCheckpoint(ctx context.Context, key string) ([]byte, error) {
	key = observationCheckpointKey(key)
	var b string
	err := s.db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, key).Scan(&b)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	return []byte(b), err
}

// UpdateObservationCheckpoint serializes one bounded page and its cursor
// across replicas. A canceled/failed update cannot publish partial progress.
func (s *Store) UpdateObservationCheckpoint(ctx context.Context, key string, fn func([]byte) ([]byte, error)) (bool, error) {
	if strings.HasPrefix(key, backupInventoryCheckpointPrefix) || key == backupInventoryOwnerKey {
		return false, fmt.Errorf("%w: backup inventory uses its dedicated checkpoint writer", ErrInvalidInput)
	}
	if isBuilderAdmissionCheckpoint(key) {
		return false, errBuilderAdmissionCheckpointScope
	}
	if key == EdgeQualityRollupWriterCheckpoint {
		return false, fmt.Errorf("%w: edge quality rollups use the dedicated writer handoff", ErrInvalidInput)
	}
	if key == AutomationShadowOwnerKey {
		return false, fmt.Errorf("%w: automation shadow ownership changes require a handoff", ErrInvalidInput)
	}
	if key == AutomationShadowCursorKey {
		return s.updateObservationCheckpoint(ctx, key, fn, lockAPIAutomationShadowWrite)
	}
	if key == passiveASNCheckpointKey || key == passiveASNWriterKey {
		return false, fmt.Errorf("%w: passive ASN uses its dedicated checkpoint writer", ErrInvalidInput)
	}
	return s.updateObservationCheckpoint(ctx, key, fn, nil)
}

type observationWriteGuard func(context.Context, *sql.Tx) (bool, error)

func (s *Store) updateObservationCheckpoint(ctx context.Context, key string, fn func([]byte) ([]byte, error), guard observationWriteGuard) (bool, error) {
	bound := isProducerOfflineRecoveryCheckpoint(ctx, key)
	key = observationCheckpointKey(key)
	release, err := s.holdProducerWriteLane(ctx, bound)
	if err != nil {
		return false, err
	}
	defer release()
	tx, err := s.beginProducerPublicationTx(ctx, bound)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if guard != nil {
		if allowed, err := guard(ctx, tx); err != nil || !allowed {
			return false, err
		}
	}
	var locked bool
	if err = tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, key).Scan(&locked); err != nil || !locked {
		return false, err
	}
	var value string
	err = tx.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, key).Scan(&value)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return true, err
	}
	b, err := fn([]byte(value))
	if err != nil {
		return true, err
	}
	if len(b) > 16<<20 {
		return true, fmt.Errorf("observation checkpoint exceeds size limit")
	}
	if b != nil {
		_, err = tx.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,$2) ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()`, key, string(b))
		if err != nil {
			return true, err
		}
	}
	return true, tx.Commit()
}
func observationCheckpointKey(key string) string {
	return contract.ObservationCheckpointKey(key)
}
