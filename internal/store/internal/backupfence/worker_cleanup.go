package backupfence

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"time"

	"fugue/internal/store/contract"
)

// WithWorkerCleanup prevents overlapping worker sweeps and uses the same locks
// as the legacy API and ownership transfer. Effects are idempotent deletions.
func WithWorkerCleanup(ctx context.Context, db *sql.DB, lock string, cleanup func(context.Context) error) (bool, error) {
	if cleanup == nil {
		return false, contract.ErrInvalidInput
	}
	switch lock {
	case contract.BackupArtifactGCLock, contract.BackupFailedRunObjectGCLock, contract.BackupLonghornErrorGCLock:
	default:
		return false, contract.ErrInvalidInput
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var held bool
	if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, lock).Scan(&held); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, err
	}
	if !held {
		return false, nil
	}
	defer releaseBackupExecutionLock(conn, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, lock)
	owned, err := WorkerOwnsExecution(ctx, conn)
	if err != nil || !owned {
		return false, err
	}
	sweep, stop := context.WithCancelCause(ctx)
	checked := make(chan struct{})
	go func() {
		defer close(checked)
		ticker := time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-sweep.Done():
				return
			case <-ticker.C:
				probe, cancel := context.WithTimeout(sweep, time.Second)
				err := conn.PingContext(probe)
				cancel()
				if err != nil {
					stop(fmt.Errorf("backup cleanup lock connection lost: %w", err))
					return
				}
			}
		}
	}()
	defer func() {
		stop(nil)
		<-checked
	}()
	if err := cleanup(sweep); err != nil {
		return true, err
	}
	return true, context.Cause(sweep)
}
