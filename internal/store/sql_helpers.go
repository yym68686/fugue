package store

import (
	"context"
	"database/sql"
	"time"
)

const defaultDBTimeout = 10 * time.Second

type sqlQueryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func (s *Store) withTimeout(timeout time.Duration, fn func(context.Context) error) error {
	if timeout <= 0 {
		timeout = defaultDBTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return fn(ctx)
}

func withTimeoutValue[T any](s *Store, timeout time.Duration, fn func(context.Context) (T, error)) (T, error) {
	if timeout <= 0 {
		timeout = defaultDBTimeout
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return fn(ctx)
}

func (s *Store) withTx(timeout time.Duration, fn func(context.Context, *sql.Tx) error) error {
	return s.withTimeout(timeout, func(ctx context.Context) error {
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := fn(ctx, tx); err != nil {
			return err
		}
		return tx.Commit()
	})
}

func withTxValue[T any](s *Store, timeout time.Duration, fn func(context.Context, *sql.Tx) (T, error)) (T, error) {
	return withTimeoutValue(s, timeout, func(ctx context.Context) (T, error) {
		var zero T
		tx, err := s.db.BeginTx(ctx, nil)
		if err != nil {
			return zero, err
		}
		defer tx.Rollback()
		out, err := fn(ctx, tx)
		if err != nil {
			return zero, err
		}
		if err := tx.Commit(); err != nil {
			return zero, err
		}
		return out, nil
	})
}

func queryList[T any](ctx context.Context, q interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}, scan func(sqlScanner) (T, error), query string, args ...any) ([]T, error) {
	rows, err := q.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []T{}
	for rows.Next() {
		item, err := scan(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
