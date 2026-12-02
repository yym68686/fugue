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

// CheckCapabilities certifies the configured login and the installed runtime
// grants without opening an elected session or mutating production state.
func (p PostgresScheduler) CheckCapabilities(ctx context.Context) error {
	var ok bool
	err := p.DB.QueryRowContext(ctx, `
SELECT NOT pg_is_in_recovery() AND (
	SELECT NOT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls OR rolinherit)
	FROM pg_catalog.pg_roles WHERE rolname = current_user
) AND session_user = current_user
AND NOT has_table_privilege(current_user, 'public.fugue_meta', 'UPDATE')
AND NOT has_table_privilege(current_user, 'public.fugue_automation_action_dispatches', 'INSERT')
AND NOT has_column_privilege(current_user, 'public.fugue_apps', 'spec_json', 'SELECT')
AND NOT EXISTS (
	SELECT FROM (VALUES
		('read_owner_v1()'),
		('read_cursor_v1()'),
		('compare_and_swap_cursor_v1(text,text)'),
		('list_policies_v1()'),
		('read_app_v1(text)'),
		('read_gate_policy_v1()'),
		('read_progress_v1()'),
		('record_pass_v1(boolean)'),
		('append_audited_intent_v1(jsonb,text)'),
		('read_dispatch_input_v1(text)'),
		('append_held_dispatch_v1(jsonb,text)')
	) AS required(signature)
	WHERE NOT has_function_privilege(current_user, 'fugue_automation_shadow.' || signature, 'EXECUTE')
)
AND has_schema_privilege(current_user, 'fugue_automation_shadow', 'USAGE')
`).Scan(&ok)
	if err != nil || !ok {
		return errors.New("automation worker database capabilities unavailable")
	}
	return nil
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

type Progress struct {
	Completed      int64     `json:"completed"`
	Failed         int64     `json:"failed"`
	LastSuccessful time.Time `json:"last_successful_at"`
}

func (p PostgresScheduler) ReadProgress(ctx context.Context) (Progress, error) {
	var progress Progress
	var lastSuccessful sql.NullTime
	if err := p.DB.QueryRowContext(ctx, `SELECT * FROM fugue_automation_shadow.read_progress_v1()`).
		Scan(&progress.Completed, &progress.Failed, &lastSuccessful); err != nil {
		return Progress{}, errors.New("automation worker progress unavailable")
	}
	if lastSuccessful.Valid {
		progress.LastSuccessful = lastSuccessful.Time.UTC()
	}
	return progress, nil
}

func (s PostgresShadowSession) recordPass(ctx context.Context, succeeded bool) error {
	var recorded bool
	if err := s.conn.QueryRowContext(ctx, `SELECT fugue_automation_shadow.record_pass_v1($1)`, succeeded).Scan(&recorded); err != nil || !recorded {
		return errors.New("automation worker pass completion was not recorded")
	}
	return nil
}
