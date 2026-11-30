// Package postgresbootstrap serializes PostgreSQL startup repairs across replicas.
package postgresbootstrap

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgconn"
)

const (
	bootstrapLockID int64 = 315609238744281
	pingTimeout           = 20 * time.Second
	// Concurrent replicas may wait for each other's startup repairs.
	bootstrapTimeout = 5 * time.Minute
)

// Start pings an already opened pool and applies the supplied ordered repairs.
// A retry runs the complete transaction again under the same advisory lock.
func Start(ctx context.Context, db *sql.DB, repairs ...func(context.Context, *sql.Tx) error) error {
	pingCtx, cancelPing := context.WithTimeout(ctx, pingTimeout)
	defer cancelPing()
	if err := db.PingContext(pingCtx); err != nil {
		return fmt.Errorf("ping postgres: %w", err)
	}
	bootstrapCtx, cancelBootstrap := context.WithTimeout(ctx, bootstrapTimeout)
	defer cancelBootstrap()
	for attempt := 0; ; attempt++ {
		err := apply(bootstrapCtx, db, repairs)
		if err == nil || bootstrapCtx.Err() != nil || !isRetryable(err) {
			return err
		}
		timer := time.NewTimer(retryDelay(attempt))
		select {
		case <-bootstrapCtx.Done():
			timer.Stop()
			return fmt.Errorf("retry postgres bootstrap after transient failure: %w", errors.Join(err, bootstrapCtx.Err()))
		case <-timer.C:
		}
	}
}

func apply(ctx context.Context, db *sql.DB, repairs []func(context.Context, *sql.Tx) error) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin bootstrap transaction: %w", err)
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "SELECT pg_advisory_xact_lock($1)", bootstrapLockID); err != nil {
		return fmt.Errorf("acquire postgres advisory lock: %w", err)
	}
	for _, repair := range repairs {
		if err := repair(ctx, tx); err != nil {
			return err
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit bootstrap transaction: %w", err)
	}
	return nil
}

func isRetryable(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	switch pgErr.Code {
	case "40P01", "40001", "55P03": // deadlock, serialization failure, unavailable lock
		return true
	default:
		return false
	}
}

func retryDelay(attempt int) time.Duration {
	delay := 250 * time.Millisecond
	for range attempt {
		if delay >= 2*time.Second {
			return 2 * time.Second
		}
		delay *= 2
	}
	return delay
}
