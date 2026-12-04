package store

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"

	"fugue/internal/platformconfig"
	"fugue/internal/platformproducer"
	"fugue/internal/platformproducer/writerfence"
)

type producerPublicationSessionKey struct{}

const producerOfflineRecoveryLock = platformproducer.Actor + "|offline-recovery"

type producerPublicationSession struct {
	store     *Store
	conn      *sql.Conn
	scope     string
	ownerLane writerfence.Lane
	epoch     int64
	alive     context.Context
	// Main reconciliation and independent pending host work can use the same
	// scope concurrently. Do not run another write on the existing transaction.
	lane chan struct{}
}

// ConfigurePlatformProducerWriterFence is startup-only. The release enables
// it only after enrolling both lanes on the declared primary. Once enabled,
// absent schema, grants, lanes or role identity fail closed for background work.
func (s *Store) ConfigurePlatformProducerWriterFence(required bool) {
	s.platformProducerWriterFence = required
}

// ConfigurePlatformRouteRecoveryCheckpoint is startup-only and can be
// required only with the epoch gate installed. Do not enable it before
// the capability and its read grants are in place.
func (s *Store) ConfigurePlatformRouteRecoveryCheckpoint() error {
	if !s.platformProducerWriterFence {
		return ErrInvalidInput
	}
	s.platformRouteRecoveryCheckpoint = true
	return nil
}

// WithPlatformProducerScope preserves the legacy election name. The resulting
// context binds release, rollback and verification to this exact PG session;
// database/sql cannot replace it if the session loses its advisory lock.
func (s *Store) WithPlatformProducerScope(ctx context.Context, scope string, run func(context.Context, func() error) error) (bool, error) {
	lock := platformproducer.Actor
	if scope != platformproducer.Scope {
		cell := strings.TrimPrefix(scope, platformproducer.Scope+":")
		canonical, err := platformproducer.PolicyScopeForTarget(platformconfig.AuthorityCellScope(cell))
		if err != nil || canonical != scope {
			return false, ErrInvalidInput
		}
		lock += "|" + scope
	}
	return s.withProducerWriteSession(ctx, lock, scope, writerfence.Publication, run)
}

// The recovery scheduler keeps its own election. External capacity reports
// do not run under this context and retain their separate write protocol.
func (s *Store) WithPlatformOfflineRecovery(ctx context.Context, run func(context.Context, func() error) error) (bool, error) {
	return s.withProducerWriteSession(ctx, producerOfflineRecoveryLock, "", writerfence.OfflineRecovery, run)
}

func (s *Store) withProducerWriteSession(ctx context.Context, lock, scope string, ownerLane writerfence.Lane, run func(context.Context, func() error) error) (bool, error) {
	if run == nil {
		return false, ErrInvalidInput
	}
	admitted := false
	_, err := s.withAdvisoryLock(ctx, lock, func(ctx context.Context, conn *sql.Conn) error {
		var epoch int64
		if s.platformProducerWriterFence {
			var err error
			epoch, err = checkProducerWriter(ctx, conn, ownerLane, 0)
			if errors.Is(err, writerfence.ErrNotAdmitted) {
				return nil
			}
			if err != nil {
				return err
			}
		}
		admitted = true
		bound, cancel := context.WithCancel(ctx)
		session := producerPublicationSession{store: s, conn: conn, scope: scope, ownerLane: ownerLane, epoch: epoch, alive: bound, lane: make(chan struct{}, 1)}
		defer func() {
			cancel()
			// Close admission before releasing the SQL lock. Even a caller
			// using WithoutCancel cannot race an unlocked write onto the conn.
			session.lane <- struct{}{}
		}()
		bound = context.WithValue(bound, producerPublicationSessionKey{}, session)
		check := func() error {
			ping, stop := context.WithTimeout(bound, 2*time.Second)
			defer stop()
			release, err := s.holdProducerWriteLane(ping, true)
			if err != nil {
				// A writer may be in progress; it independently
				// depends on the election session, so this is not session loss.
				if bound.Err() == nil && ping.Err() != nil {
					return nil
				}
				return err
			}
			defer release()
			if session.epoch > 0 {
				_, err := checkProducerWriter(ping, conn, session.ownerLane, session.epoch)
				return err
			}
			return conn.PingContext(ping)
		}
		return run(bound, check)
	})
	return admitted, err
}

func checkProducerWriter(ctx context.Context, conn *sql.Conn, lane writerfence.Lane, epoch int64) (int64, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	tx, err := conn.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	return writerfence.Admit(ctx, tx, lane, epoch)
}

func isProducerOfflineRecoveryCheckpoint(ctx context.Context, key string) bool {
	session, ok := ctx.Value(producerPublicationSessionKey{}).(producerPublicationSession)
	return ok && session.scope == "" && strings.HasPrefix(key, "edge-offline-recovery/")
}

func (s *Store) holdProducerWriteLane(ctx context.Context, scoped bool) (func(), error) {
	if session, ok := ctx.Value(producerPublicationSessionKey{}).(producerPublicationSession); scoped && ok {
		if session.store != s {
			return nil, ErrConflict
		}
		if err := session.alive.Err(); err != nil {
			return nil, err
		}
		select {
		case session.lane <- struct{}{}:
			release := func() { <-session.lane }
			if err := session.alive.Err(); err != nil {
				release()
				return nil, err
			}
			return release, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-session.alive.Done():
			return nil, session.alive.Err()
		}
	}
	return func() {}, nil
}

func (s *Store) beginProducerPublicationTx(ctx context.Context, scoped bool) (*sql.Tx, error) {
	return s.beginProducerWriteTx(ctx, nil, scoped)
}

// producerWriteStarter adapts sub-repositories without handing them the
// unguarded database connection. Admission belongs in the transaction that
// applies the write, not a separate check that can race a handoff.
type producerWriteStarter struct{ store *Store }

func (p producerWriteStarter) BeginTx(ctx context.Context, options *sql.TxOptions) (*sql.Tx, error) {
	return p.store.beginProducerWriteTx(ctx, options, true)
}

func (s *Store) beginProducerWriteTx(ctx context.Context, options *sql.TxOptions, scoped bool) (*sql.Tx, error) {
	if session, ok := ctx.Value(producerPublicationSessionKey{}).(producerPublicationSession); scoped && ok {
		if session.store != s {
			return nil, ErrConflict
		}
		tx, err := session.conn.BeginTx(ctx, options)
		if err != nil || session.epoch == 0 {
			return tx, err
		}
		if _, err := writerfence.Admit(ctx, tx, session.ownerLane, session.epoch); err != nil {
			_ = tx.Rollback()
			return nil, err
		}
		return tx, nil
	}
	return s.db.BeginTx(ctx, options)
}

func checkProducerTargetScope(ctx context.Context, target string) error {
	if session, ok := ctx.Value(producerPublicationSessionKey{}).(producerPublicationSession); ok {
		scope, err := platformproducer.PolicyScopeForTarget(target)
		if err != nil || scope != session.scope {
			return ErrConflict
		}
	}
	return nil
}
