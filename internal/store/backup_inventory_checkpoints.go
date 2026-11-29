package store

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
)

const (
	backupInventoryCheckpointPrefix = "backup-inventory/v3/"
	backupInventoryOwnerKey         = "backup-inventory-writer/v1"
)

type backupInventoryWriter string

const (
	backupInventoryAPIWriter    backupInventoryWriter = "api"
	backupInventoryWorkerWriter backupInventoryWriter = "worker"
)

// BackupInventoryCheckpoints is the sole write port for backup inventory.
// Callers supply a namespace digest and cannot select any other checkpoint.
type BackupInventoryCheckpoints struct {
	store  *Store
	writer backupInventoryWriter
}

func (s *Store) BackupInventoryCheckpointWriter() BackupInventoryCheckpoints {
	return BackupInventoryCheckpoints{store: s, writer: backupInventoryAPIWriter}
}

func (s *Store) BackupInventoryWorkerCheckpoints() BackupInventoryCheckpoints {
	return BackupInventoryCheckpoints{store: s, writer: backupInventoryWorkerWriter}
}

func (b BackupInventoryCheckpoints) OwnsExecution(ctx context.Context) (bool, error) {
	owner, err := readBackupInventoryWriter(ctx, b.store.db)
	return owner == b.writer, err
}

func (b BackupInventoryCheckpoints) Read(ctx context.Context, namespace [sha256.Size]byte) (ObservationPages, []byte, error) {
	return b.store.ReadBackupInventoryCheckpoint(ctx, namespace)
}

func (s *Store) ReadBackupInventoryCheckpoint(ctx context.Context, namespace [sha256.Size]byte) (ObservationPages, []byte, error) {
	return s.readObservationPages(ctx, backupInventoryKey(namespace))
}

func (b BackupInventoryCheckpoints) Update(ctx context.Context, namespace [sha256.Size]byte, pages ObservationPageUpdate, legacy func([]byte) ([]byte, error)) (bool, error) {
	return b.store.updateObservationPages(ctx, backupInventoryKey(namespace), pages, legacy, b.admitWriter)
}

// Hold the shared owner fence from before the object listing until the page
// and its cursor commit. Transfer takes the exclusive form of the same lock.
func (b BackupInventoryCheckpoints) admitWriter(ctx context.Context, tx *sql.Tx) (bool, error) {
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, backupInventoryOwnerKey).Scan(&held); err != nil || !held {
		return false, err
	}
	owner, err := readBackupInventoryWriter(ctx, tx)
	return owner == b.writer, err
}

func readBackupInventoryWriter(ctx context.Context, db interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}) (backupInventoryWriter, error) {
	var owner backupInventoryWriter
	err := db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key=$1`, observationCheckpointKey(backupInventoryOwnerKey)).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return backupInventoryAPIWriter, nil
	}
	if err != nil {
		return "", err
	}
	switch owner {
	case backupInventoryAPIWriter, backupInventoryWorkerWriter:
		return owner, nil
	default:
		return "", errors.New("unknown backup inventory writer")
	}
}

// TransferBackupInventoryToWorker atomically drains the API's current page.
// A retry preserves the checkpoint data and leaves an active worker in charge.
func (s *Store) TransferBackupInventoryToWorker(ctx context.Context) (bool, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var held bool
	if err = tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, backupInventoryOwnerKey).Scan(&held); err != nil || !held {
		return false, err
	}
	owner, err := readBackupInventoryWriter(ctx, tx)
	if err != nil {
		return false, err
	}
	if owner == backupInventoryAPIWriter {
		_, err = tx.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,$2)
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()`, observationCheckpointKey(backupInventoryOwnerKey), backupInventoryWorkerWriter)
		if err != nil {
			return false, err
		}
	}
	if err = tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func backupInventoryKey(namespace [sha256.Size]byte) string {
	return backupInventoryCheckpointPrefix + hex.EncodeToString(namespace[:])
}
