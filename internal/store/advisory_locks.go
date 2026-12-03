package store

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"time"
)

// WithAdvisoryLock runs fn only when this process acquires the named global
// advisory lock. Postgres locks are session-scoped, so the lock and unlock must
// use the same pinned connection.
func (s *Store) WithAdvisoryLock(ctx context.Context, name string, fn func() error) (bool, error) {
	return s.withAdvisoryLock(ctx, name, func(_ context.Context, _ *sql.Conn) error {
		if fn == nil {
			return nil
		}
		return fn()
	})
}

func (s *Store) withAdvisoryLock(ctx context.Context, name string, fn func(context.Context, *sql.Conn) error) (bool, error) {
	if s == nil {
		return false, nil
	}
	name = strings.TrimSpace(name)
	if name == "" {
		return false, ErrInvalidInput
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}

	if err := s.ensureDatabaseReady(); err != nil {
		return false, err
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false, fmt.Errorf("pin postgres connection for advisory lock: %w", err)
	}
	defer conn.Close()

	var acquired bool
	if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1, 0))`, name).Scan(&acquired); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, fmt.Errorf("acquire advisory lock %q: %w", name, err)
	}
	if !acquired {
		return false, nil
	}
	defer func() {
		releaseCtx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var released bool
		if err := conn.QueryRowContext(releaseCtx, `SELECT pg_advisory_unlock(hashtextextended($1, 0))`, name).Scan(&released); err != nil || !released {
			// Do not return an unproven session lock to the shared pool.
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()

	if err := fn(ctx, conn); err != nil {
		return true, err
	}
	return true, nil
}
