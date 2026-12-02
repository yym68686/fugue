package automationshadow

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"
)

// PostgresScheduler pins the worker to one PostgreSQL session. A caller must
// use the session passed to WithLeadership for every mutation. Losing that
// connection then loses both the election and its ability to commit.
type PostgresScheduler struct{ DB *sql.DB }

type postgresQueryer interface {
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

// PostgresShadowSession is valid only inside a successful leadership callback.
type PostgresShadowSession struct{ conn *sql.Conn }

var _ Checkpoints = PostgresShadowSession{}

func (p PostgresScheduler) OwnsWriter(ctx context.Context) (bool, error) {
	return postgresShadowOwnsWriter(ctx, p.DB)
}

func (s PostgresShadowSession) OwnsWriter(ctx context.Context) (bool, error) {
	return postgresShadowOwnsWriter(ctx, s.conn)
}

func postgresShadowOwnsWriter(ctx context.Context, db postgresQueryer) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	var owner string
	if err := db.QueryRowContext(ctx, `SELECT fugue_automation_shadow.read_owner_v1()`).Scan(&owner); err != nil {
		return false, fmt.Errorf("read automation shadow ownership: %w", err)
	}
	switch owner {
	case "api":
		return false, nil
	case "worker":
		return true, nil
	default:
		return false, errors.New("invalid automation shadow owner")
	}
}

// WithLeadership uses the same session lock as the embedded API. Ownership is
// checked again on the pinned session after election; each write must also
// check it under the transaction fence.
func (p PostgresScheduler) WithLeadership(ctx context.Context, run func(PostgresShadowSession) error) (_ bool, retErr error) {
	checkout, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	conn, err := p.DB.Conn(checkout)
	if err != nil {
		return false, fmt.Errorf("pin automation shadow database session: %w", err)
	}
	defer conn.Close()
	var acquired bool
	if err := conn.QueryRowContext(checkout, `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, lockName).Scan(&acquired); err != nil {
		// A canceled response cannot prove whether the server acquired the lock.
		discardShadowConnection(conn)
		return false, fmt.Errorf("elect automation shadow scheduler: %w", err)
	}
	cancel()
	if !acquired {
		return false, nil
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		var released bool
		err := conn.QueryRowContext(cleanup, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, lockName).Scan(&released)
		if err != nil || !released {
			discardShadowConnection(conn)
			retErr = errors.Join(retErr, fmt.Errorf("automation shadow scheduler did not confirm lock release: %v", err))
		}
	}()
	session := PostgresShadowSession{conn: conn}
	if owned, err := session.OwnsWriter(ctx); err != nil || !owned {
		return true, err
	}
	return true, run(session)
}

func discardShadowConnection(conn *sql.Conn) {
	_ = conn.Raw(func(any) error { return driver.ErrBadConn })
}

func (s PostgresShadowSession) ReadAutomationShadowCursor(ctx context.Context) ([]byte, error) {
	return readPostgresShadowCursor(ctx, s.conn)
}

func (s PostgresShadowSession) CompareAndSwapAutomationShadowCursor(ctx context.Context, previous, next []byte) (bool, error) {
	return compareAndSwapPostgresShadowCursor(ctx, s.conn, previous, next)
}
