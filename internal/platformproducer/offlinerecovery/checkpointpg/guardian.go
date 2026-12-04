package checkpointpg

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"time"

	"fugue/internal/platformproducer/writerfence"
)

// Guardian requires only schema USAGE and EXECUTE on the three runtime
// functions. It never falls back to the API's shared metadata or database
// credentials. The independent process election cannot be retained by an
// old API binary; the SQL owner/epoch is the cross-owner write barrier.
type Guardian struct {
	DB *sql.DB
}

type guardianSessionKey struct{}

type guardianSession struct {
	repository Guardian
	conn       *sql.Conn
	epoch      int64
	alive      context.Context
	permit     chan struct{}
}

const guardianElection = "platform-config-producer|offline-recovery|guardian/v1"

func (g Guardian) Elect(ctx context.Context, run func(context.Context, func() error) error) (bool, error) {
	if g.DB == nil || run == nil {
		return false, errors.New("route recovery election is not configured")
	}
	conn, err := g.DB.Conn(ctx)
	if err != nil {
		return false, err
	}
	defer conn.Close()
	var lock bool
	if err := conn.QueryRowContext(ctx, `SELECT pg_try_advisory_lock(hashtextextended($1,0))`, guardianElection).Scan(&lock); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		return false, err
	}
	if !lock {
		return false, nil
	}
	defer func() {
		release, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		var unlocked bool
		if err := conn.QueryRowContext(release, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, guardianElection).Scan(&unlocked); err != nil || !unlocked {
			_ = conn.Raw(func(any) error { return driver.ErrBadConn })
		}
	}()
	epoch, err := admitGuardian(ctx, conn, 0)
	if errors.Is(err, writerfence.ErrNotAdmitted) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	alive, cancel := context.WithCancel(ctx)
	session := &guardianSession{repository: g, conn: conn, epoch: epoch, alive: alive, permit: make(chan struct{}, 1)}
	defer func() {
		cancel()
		session.permit <- struct{}{}
	}()
	bound := context.WithValue(alive, guardianSessionKey{}, session)
	return true, run(bound, func() error {
		check, cancel := context.WithTimeout(bound, 2*time.Second)
		defer cancel()
		release, err := session.acquire(check)
		if err != nil {
			return err
		}
		defer release()
		_, err = admitGuardian(check, conn, epoch)
		return err
	})
}

func admitGuardian(ctx context.Context, conn *sql.Conn, epoch int64) (int64, error) {
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	return writerfence.Admit(ctx, tx, writerfence.OfflineRecovery, epoch)
}

func (s *guardianSession) acquire(ctx context.Context) (func(), error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.alive.Done():
		return nil, writerfence.ErrNotAdmitted
	case s.permit <- struct{}{}:
		release := func() { <-s.permit }
		if s.alive.Err() != nil {
			release()
			return nil, writerfence.ErrNotAdmitted
		}
		return release, nil
	}
}

var errUnregistered = errors.New("route recovery checkpoint declaration is not registered")

func (g Guardian) ReadObservationCheckpoint(ctx context.Context, key string) ([]byte, error) {
	declaration, ok := Declaration(key)
	if !ok || g.DB == nil {
		return nil, errUnregistered
	}
	var reader Reader = g.DB
	if session, bound := ctx.Value(guardianSessionKey{}).(*guardianSession); bound {
		if session.repository != g {
			return nil, writerfence.ErrNotAdmitted
		}
		release, err := session.acquire(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		reader = session.conn
	}
	snapshot, err := Read(ctx, reader, declaration)
	if err == nil && !snapshot.Armed {
		err = errUnregistered
	}
	return snapshot.Payload, err
}

func (g Guardian) UpdateObservationCheckpoint(ctx context.Context, key string, advance func([]byte) ([]byte, error)) (bool, error) {
	declaration, valid := Declaration(key)
	if !valid || advance == nil {
		return false, errUnregistered
	}
	session, ok := ctx.Value(guardianSessionKey{}).(*guardianSession)
	if !ok || session.repository != g {
		return false, writerfence.ErrNotAdmitted
	}
	release, err := session.acquire(ctx)
	if err != nil {
		return false, err
	}
	defer release()
	tx, err := session.conn.BeginTx(ctx, nil)
	if err != nil {
		return false, err
	}
	defer tx.Rollback()
	if _, err := writerfence.Admit(ctx, tx, writerfence.OfflineRecovery, session.epoch); err != nil {
		return false, err
	}
	current, err := Read(ctx, tx, declaration)
	if err != nil {
		return false, err
	}
	if !current.Armed {
		return false, errUnregistered
	}
	next, err := advance(current.Payload)
	if err != nil {
		return true, err
	}
	if next != nil {
		wrote, err := Put(ctx, tx, declaration, session.epoch, current, next)
		if err != nil || !wrote {
			return false, err
		}
	}
	return true, tx.Commit()
}
