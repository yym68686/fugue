package store

import (
	"context"
	"database/sql"
	"errors"
	"regexp"
	"testing"
	"time"

	"fugue/internal/platformcontrol"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestConsumerAdmissionLockRetryDoesNotReplayUnmarkedFailures(t *testing.T) {
	for _, original := range []error{compilerInputBarrierBusy(), ErrConflict, context.DeadlineExceeded} {
		calls := 0
		err := retryConsumerAdmissionLock(t.Context(), func(context.Context) error {
			calls++
			return original
		})
		testkit.Require(t, !(calls != 1 || err != original), "unmarked transaction failure was replayed", original, calls, err)
	}
	busy := &preApplyAdmissionLockBusy{compilerInputBarrierBusy()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	if err := retryConsumerAdmissionLock(ctx, func(context.Context) error {
		calls++
		cancel()
		return busy
	}); err != busy || calls != 1 {
		t.Fatal("canceled admission was replayed", err, calls)
	}
	calls = 0
	if err := retryConsumerAdmissionLock(t.Context(), func(context.Context) error {
		calls++
		return busy
	}); err != busy || calls != 2 {
		t.Fatal("sustained contention did not stop at one retry", err, calls)
	}
}

func TestConsumerAdmissionLockRetryChecksCurrentWitnessesInFreshTransaction(t *testing.T) {
	for _, change := range []bool{false, true} {
		name := "unchanged"
		if change {
			name = "changed after rollback"
		}
		t.Run(name, func(t *testing.T) {
			s, roots, _ := inputActivationFixture(t, 0)
			proof, err := s.prepareCompilerInputActivation(t.Context(), roots)
			mustNoErr(t, err)
			holder, err := s.db.BeginTx(t.Context(), nil)
			mustNoErr(t, err)
			defer holder.Rollback()
			if _, err := holder.Exec(`SELECT pg_advisory_xact_lock(315609238744290)`); err != nil {
				t.Fatal(err)
			}
			ctx, observe := WithPlatformInputFailureObservation(t.Context())
			calls, applied := 0, 0
			err = retryConsumerAdmissionLock(ctx, func(ctx context.Context) error {
				calls++
				err := s.withPreparedCompilerInputActivation(ctx, proof, nil, func(context.Context, *sql.Tx) error {
					applied++
					return nil
				})
				if calls == 1 {
					failure := observe()
					testkit.Require(t, !(failure.Check != "admission_writer_busy" || failure.SQLState != "55P03" || applied != 0), "first attempt did not fail before apply", failure, err)
					if releaseErr := holder.Rollback(); releaseErr != nil {
						t.Fatal(releaseErr)
					}
					if change {
						if _, updateErr := s.db.Exec(`UPDATE fugue_platform_artifacts SET updated_at=updated_at WHERE id='activation-root'`); updateErr != nil {
							t.Fatal(updateErr)
						}
					}
				}
				return err
			})
			testkit.Require(t, calls == 2, "admission did not retry once", calls, err)
			if change {
				if !errors.Is(err, ErrConflict) || applied != 0 || observe().Check != "dependency_changed" {
					t.Fatal("retry accepted or concealed a stale dependency", err, applied, observe())
				}
			} else if err != nil || applied != 1 || observe().Phase != "" {
				t.Fatal("retry did not recover exactly once", err, applied, observe())
			}
		})
	}
}

func TestTrustedHeartbeatPublicationLockRetryAfterRollback(t *testing.T) {
	db, _, _ := hotInventoryTestDatabase(t)
	claims := platformcontrol.PlatformComponentIdentityClaims{ScopeKey: "neutral-scope"}
	holder, err := db.BeginTx(t.Context(), nil)
	mustNoErr(t, err)
	defer holder.Rollback()
	mustNoErr(t, pgLockPromotionScope(t.Context(), holder, claims.ScopeKey, true))
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	calls := 0
	err = retryConsumerAdmissionLock(ctx, func(ctx context.Context) error {
		calls++
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if _, err := tx.ExecContext(ctx, `SET LOCAL lock_timeout='50ms'`); err != nil {
			t.Fatal(err)
		}
		rollbackScope, lockErr := pgLockConsumerHeartbeatScope(ctx, tx, claims, platformcontrol.PlatformConsumerHeartbeatEnvelope{})
		if calls == 1 {
			var busy *preApplyAdmissionLockBusy
			testkit.Require(t, !(!errors.As(lockErr, &busy) || stringSQLState(lockErr) != "55P03"), "scope lock timeout was not classified", lockErr)
			mustNoErr(t, tx.Rollback())
			mustNoErr(t, holder.Rollback())
			return lockErr
		}
		testkit.Require(t, !(rollbackScope || lockErr != nil), "retry did not acquire the ordinary shared scope", rollbackScope, lockErr)
		return tx.Commit()
	})
	testkit.Require(t, !(calls != 2 || err != nil), "publication lock did not recover in fresh transaction", calls, err)
}

func TestShadowHeartbeatPublicationLockRetryAfterRollback(t *testing.T) {
	for _, busyAt := range []string{"scope", "consumer"} {
		t.Run(busyAt, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			mustNoErr(t, err)
			defer db.Close()
			claims := platformcontrol.PlatformComponentIdentityClaims{ScopeKey: "neutral-scope"}
			scope := regexp.QuoteMeta("SELECT pg_advisory_xact_lock($1)")
			consumer := regexp.QuoteMeta("SELECT pg_advisory_xact_lock(hashtextextended($1,0))")
			lockTimeout := &pgconn.PgError{Code: "55P03"}
			mock.ExpectBegin()
			if busyAt == "scope" {
				mock.ExpectExec(scope).WillReturnError(lockTimeout)
			} else {
				mock.ExpectExec(scope).WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectExec(consumer).WithArgs("fugue-shadow/" + claims.ConsumerID() + "/" + claims.ScopeKey).WillReturnError(lockTimeout)
			}
			mock.ExpectRollback()
			mock.ExpectBegin()
			mock.ExpectExec(scope).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec(consumer).WithArgs("fugue-shadow/" + claims.ConsumerID() + "/" + claims.ScopeKey).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectCommit()
			err = retryConsumerAdmissionLock(t.Context(), func(ctx context.Context) error {
				tx, err := db.BeginTx(ctx, nil)
				if err != nil {
					return err
				}
				defer tx.Rollback()
				if err := pgLockShadowConsumerHeartbeatScope(ctx, tx, claims); err != nil {
					return err
				}
				return tx.Commit()
			})
			mustNoErr(t, err)
			mustNoErr(t, mock.ExpectationsWereMet())
		})
	}
}
