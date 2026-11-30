package backupfence

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"strings"
	"sync"
	"time"

	"fugue/internal/store/contract"
)

const (
	OwnerKey                = "backup-execution/owner/v1"
	backupAttemptLockPrefix = "backup-execution/attempt/"
	ExecutionConcurrency    = 4
)

type ownerQuery interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// Fence owns the bounded connection pool for in-flight backup attempts.
type Fence struct {
	mu   sync.Mutex
	pool *sql.DB
}

// WithAPIAttempt holds the handoff and per-run locks from before
// acquiring a Kubernetes Lease until after releasing it. Recovery takes the
// same per-run lock before it can change the claim. A separate, bounded pool
// leaves connections available for request queries and for the run heartbeat.
func (f *Fence) WithAPIAttempt(ctx context.Context, open func() (*sql.DB, error), runID string, execute func()) (bool, error) {
	if strings.TrimSpace(runID) == "" || execute == nil {
		return false, contract.ErrInvalidInput
	}
	db, err := f.lockPool(open)
	if err != nil {
		return false, err
	}
	return withAttempt(ctx, db, runID, APIOwnsExecution, execute)
}

func WithWorkerAttempt(ctx context.Context, locks *sql.DB, runID string, execute func()) (bool, error) {
	return withAttempt(ctx, locks, runID, WorkerOwnsExecution, execute)
}

func withAttempt(ctx context.Context, db *sql.DB, runID string, owns func(context.Context, ownerQuery) (bool, error), execute func()) (bool, error) {
	if strings.TrimSpace(runID) == "" || execute == nil {
		return false, contract.ErrInvalidInput
	}
	admission, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	conn, err := db.Conn(admission)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var held bool
	if err := conn.QueryRowContext(admission, `SELECT pg_try_advisory_lock_shared(hashtextextended($1,0))`, OwnerKey).Scan(&held); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, err
	}
	if !held {
		return false, nil
	}
	defer releaseBackupExecutionLock(conn, `SELECT pg_advisory_unlock_shared(hashtextextended($1,0))`, OwnerKey)
	owned, err := owns(admission, conn)
	if err != nil || !owned {
		return false, err
	}
	key := AttemptKey(runID)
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

func (f *Fence) lockPool(open func() (*sql.DB, error)) (*sql.DB, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pool == nil {
		db, err := open()
		if err != nil {
			return nil, err
		}
		db.SetMaxOpenConns(ExecutionConcurrency)
		db.SetMaxIdleConns(1)
		f.pool = db
	}
	return f.pool, nil
}

func (f *Fence) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.pool == nil {
		return nil
	}
	return f.pool.Close()
}

func releaseBackupExecutionLock(conn *sql.Conn, query, key string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	var unlocked bool
	if err := conn.QueryRowContext(ctx, query, key).Scan(&unlocked); err != nil || !unlocked {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
}

// WithAPICleanup keeps the corresponding legacy lock through the remote
// side effect and its completion marker. A transfer takes the same lock
// exclusively and commits the owner change before releasing it.
func WithAPICleanup(ctx context.Context, lock string, acquire func(context.Context, string, func() error) (bool, error), owns func(context.Context) (bool, error), cleanup func() error) (bool, error) {
	if cleanup == nil {
		return false, contract.ErrInvalidInput
	}
	switch lock {
	case contract.BackupArtifactGCLock, contract.BackupFailedRunObjectGCLock, contract.BackupLonghornErrorGCLock:
	default:
		return false, contract.ErrInvalidInput
	}
	executed := false
	_, err := acquire(ctx, lock, func() error {
		owned, err := owns(ctx)
		if err != nil || !owned {
			return err
		}
		executed = true
		return cleanup()
	})
	return executed, err
}

// APIOwnsExecution works with a pool, transaction, or pinned session.
func APIOwnsExecution(ctx context.Context, db ownerQuery) (bool, error) {
	var owner string
	err := db.QueryRowContext(ctx, `SELECT value FROM fugue_meta WHERE key = $1`, OwnerKey).Scan(&owner)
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

func WorkerOwnsExecution(ctx context.Context, db ownerQuery) (bool, error) {
	var owner string
	if err := db.QueryRowContext(ctx, `SELECT fugue_backup_execution.owner_v1()`).Scan(&owner); err != nil {
		return false, err
	}
	switch owner {
	case "api":
		return false, nil
	case "worker":
		return true, nil
	default:
		return false, errors.New("unknown backup execution owner")
	}
}

// TransferToWorker pauses admission while it verifies there are no active runs
// or Kubernetes leases. It changes the owner while holding the same locks.
func TransferToWorker(ctx context.Context, db *sql.DB, verifyCoordination func(context.Context) (bool, error)) (bool, error) {
	if verifyCoordination == nil {
		return false, contract.ErrInvalidInput
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, OwnerKey).Scan(&held); err != nil || !held {
		return false, err
	}
	apiOwns, err := APIOwnsExecution(ctx, tx)
	if err != nil {
		return false, err
	}
	if !apiOwns {
		return true, tx.Commit()
	}
	for _, lock := range []string{contract.BackupArtifactGCLock, contract.BackupFailedRunObjectGCLock, contract.BackupLonghornErrorGCLock} {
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
ON CONFLICT(key) DO UPDATE SET value=EXCLUDED.value,updated_at=NOW()`, OwnerKey); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

func AdmitAPIMutation(ctx context.Context, tx *sql.Tx) error {
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`, OwnerKey).Scan(&held); err != nil {
		return err
	}
	if !held {
		return contract.ErrConflict
	}
	owned, err := APIOwnsExecution(ctx, tx)
	if err != nil {
		return err
	}
	if !owned {
		return contract.ErrConflict
	}
	return nil
}

func AttemptKey(runID string) string { return backupAttemptLockPrefix + runID }

// AdmitRecovery serializes stale-claim repair with the in-flight attempt.
func AdmitRecovery(ctx context.Context, tx *sql.Tx, runID string) error {
	if err := AdmitAPIMutation(ctx, tx); err != nil {
		return err
	}
	var held bool
	if err := tx.QueryRowContext(ctx, `SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`, AttemptKey(runID)).Scan(&held); err != nil {
		return err
	}
	if !held {
		return contract.ErrConflict
	}
	return nil
}
