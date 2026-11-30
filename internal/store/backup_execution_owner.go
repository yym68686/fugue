package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"time"
)

const (
	backupExecutionOwnerKey     = "backup-execution/owner/v1"
	BackupArtifactGCLock        = "fugue-backup-artifact-physical-gc-v1"
	BackupFailedRunObjectGCLock = "fugue-backup-failed-run-object-gc-v1"
	BackupLonghornErrorGCLock   = "fugue-backup-longhorn-error-gc-v1"
	backupAttemptLockPrefix     = "backup-execution/attempt/"
	backupExecutionConcurrency  = 4
)

// APIOwnsBackupExecution controls compatibility dispatch and synchronous
// waiting. Claim admission checks the same owner under a transaction lock.
func (s *Store) APIOwnsBackupExecution(ctx context.Context) (bool, error) {
	return apiOwnsBackupExecution(ctx, s.db)
}

// WithBackupExecutionAttempt holds the handoff and per-run locks from before
// acquiring a Kubernetes Lease until after releasing it. Recovery takes the
// same per-run lock before it can change the claim. A separate, bounded pool
// leaves connections available for request queries and for the run heartbeat.
func (s *Store) WithBackupExecutionAttempt(ctx context.Context, runID string, execute func()) (bool, error) {
	db, err := s.backupExecutionLockPool()
	if err != nil {
		return false, err
	}
	return withBackupExecutionAttempt(ctx, db, runID, apiOwnsBackupExecution, execute)
}

type backupExecutionOwnerQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func withBackupExecutionAttempt(ctx context.Context, db *sql.DB, runID string, owns func(context.Context, backupExecutionOwnerQuery) (bool, error), execute func()) (bool, error) {
	if strings.TrimSpace(runID) == "" || execute == nil {
		return false, ErrInvalidInput
	}
	admission, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := db.Conn(admission)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var held bool
	if err := conn.QueryRowContext(admission, `SELECT pg_try_advisory_lock_shared(hashtextextended($1,0))`, backupExecutionOwnerKey).Scan(&held); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, err
	}
	if !held {
		return false, nil
	}
	defer releaseBackupExecutionLock(conn, `SELECT pg_advisory_unlock_shared(hashtextextended($1,0))`, backupExecutionOwnerKey)
	owned, err := owns(admission, conn)
	if err != nil || !owned {
		return false, err
	}
	key := backupAttemptLockPrefix + runID
	if err := conn.QueryRowContext(admission, `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, key).Scan(&held); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, err
	}
	if !held {
		return false, nil
	}
	defer releaseBackupExecutionLock(conn, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, key)
	if err := admission.Err(); err != nil {
		return false, err
	}
	cancel()
	execute()
	return true, nil
}

func (s *Store) backupExecutionLockPool() (*sql.DB, error) {
	s.dbInitMu.Lock()
	defer s.dbInitMu.Unlock()
	if s.backupExecutionLocks == nil {
		db, err := openPostgresDatabase(s.databaseURL)
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(backupExecutionConcurrency)
		db.SetMaxIdleConns(1)
		s.backupExecutionLocks = db
	}
	return s.backupExecutionLocks, nil
}

func releaseBackupExecutionLock(conn *sql.Conn, query, key string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var unlocked bool
	if err := conn.QueryRowContext(ctx, query, key).Scan(&unlocked); err != nil || !unlocked {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
}

// WithAPIBackupCleanup keeps the corresponding legacy lock through the remote
// side effect and its completion marker. A transfer takes the same lock
// exclusively and commits the owner change before releasing it.
func (s *Store) WithAPIBackupCleanup(ctx context.Context, lock string, cleanup func() error) (bool, error) {
	if cleanup == nil {
		return false, ErrInvalidInput
	}
	switch lock {
	case BackupArtifactGCLock, BackupFailedRunObjectGCLock, BackupLonghornErrorGCLock:
	default:
		return false, ErrInvalidInput
	}
	executed := false
	_, err := s.WithAdvisoryLock(ctx, lock, func() error {
		owns, err := s.APIOwnsBackupExecution(ctx)
		if err != nil || !owns {
			return err
		}
		executed = true
		return cleanup()
	})
	return executed, err
}

func apiOwnsBackupExecution(ctx context.Context, db backupExecutionOwnerQuery) (bool, error) {
	var owner string
	err := db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key = $1`, backupExecutionOwnerKey).Scan(&owner)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return true, nil
	case "worker":
		return false, nil
	default:
		return false, errors.New("unknown backup execution owner")
	}
}

func admitAPIBackupExecutionMutation(ctx context.Context, tx *sql.Tx) error {
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, backupExecutionOwnerKey).Scan(&held); err != nil {
		return err
	}
	if !held {
		return ErrConflict
	}
	owned, err := apiOwnsBackupExecution(ctx, tx)
	if err != nil {
		return err
	}
	if !owned {
		return ErrConflict
	}
	return nil
}

// TransferBackupExecutionToWorker changes the database owner once API work
// has drained. verifyCoordination must read the authoritative Kubernetes Lease
// while admission is paused and report whether it is clear for transfer.
func (s *Store) TransferBackupExecutionToWorker(ctx context.Context, verifyCoordination func(context.Context) (bool, error)) (bool, error) {
	if verifyCoordination == nil {
		return false, ErrInvalidInput
	}
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, backupExecutionOwnerKey).Scan(&held); err != nil || !held {
		return false, err
	}
	apiOwns, err := apiOwnsBackupExecution(ctx, tx)
	if err != nil {
		return false, err
	}
	if !apiOwns {
		return true, tx.Commit()
	}
	for _, lock := range []string{BackupArtifactGCLock, BackupFailedRunObjectGCLock, BackupLonghornErrorGCLock} {
		if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, lock).Scan(&held); err != nil || !held {
			return false, err
		}
	}
	var running bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM fugue_backup_runs WHERE status = 'running')`).Scan(&running); err != nil || running {
		return false, err
	}
	clear, err := verifyCoordination(ctx)
	if err != nil || !clear {
		return false, err
	}
	if _, err := tx.ExecContext(ctx, `INSERT INTO fugue_meta(key,value) VALUES($1,'worker')
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()`, backupExecutionOwnerKey); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}
