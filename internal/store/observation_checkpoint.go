package store

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"fugue/internal/platformproducer/offlinerecovery/checkpointpg"
	"fugue/internal/platformproducer/writerfence"
	"fugue/internal/qualityrollup/contract"
)

var errBuilderAdmissionCheckpointScope = errors.New("builder admission checkpoint ownership does not match the writer")

// Observation checkpoints contain only rebuildable runtime facts. They never
// change configuration, release authority, backup metadata, or serving LKG.
func (s *Store) ReadObservationCheckpoint(ctx context.Context, key string) ([]byte, error) {
	return readObservationCheckpoint(ctx, s.db, key, s.platformRouteRecoveryCheckpoint)
}

func readObservationCheckpoint(ctx context.Context, db checkpointpg.Reader, key string, routeRecoveryCheckpoint bool) ([]byte, error) {
	if declaration, ok := checkpointpg.Declaration(key); ok && routeRecoveryCheckpoint {
		checkpoint, err := checkpointpg.Read(ctx, db, declaration)
		if checkpoint.Armed || err != nil {
			return checkpoint.Payload, err
		}
	}
	key = observationCheckpointKey(key)
	var b string
	err := db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, key).Scan(&b)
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
	declaration, routeCandidate := checkpointpg.Declaration(key)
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
	if routeCandidate && s.platformRouteRecoveryCheckpoint {
		checkpoint, err := checkpointpg.Read(ctx, tx, declaration)
		if err != nil {
			return false, err
		}
		if checkpoint.Armed {
			session, ok := ctx.Value(producerPublicationSessionKey{}).(producerPublicationSession)
			if !bound || !ok || session.store != s || session.ownerLane != writerfence.OfflineRecovery || session.epoch < 1 {
				return false, writerfence.ErrNotAdmitted
			}
			next, err := fn(checkpoint.Payload)
			if err != nil {
				return true, err
			}
			if next != nil {
				updated, err := checkpointpg.Put(ctx, tx, declaration, session.epoch, checkpoint, next)
				if err != nil || !updated {
					return false, err
				}
			}
			return true, tx.Commit()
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
