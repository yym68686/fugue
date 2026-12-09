package postgresbootstrap

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsRetryableBootstrapError(t *testing.T) {
	t.Parallel()
	for _, code := range []string{"40P01", "40001", "55P03"} {
		testkit.Checkf(t, isRetryable(fmt.Errorf("wrap: %w", &pgconn.PgError{Code: code})), "expected %s to be retryable during bootstrap", code)
	}
	testkit.Require(t, !(isRetryable(&pgconn.PgError{Code: "23505"}) || isRetryable(sql.ErrNoRows)), "retry allowed for a permanent failure")
}

func TestPostgresBootstrapTimeoutCoversRollingStartupContention(t *testing.T) {
	t.Parallel()
	testkit.Requiref(t, bootstrapTimeout >= 5*time.Minute, "postgres bootstrap must cover rolling startup lock contention, got %s", bootstrapTimeout)
	testkit.Requiref(t, pingTimeout+bootstrapTimeout <= 6*time.Minute, "startup must fit in its probe window, ping=%s bootstrap=%s", pingTimeout, bootstrapTimeout)
}

func TestBootstrapRestartsTheWholeLockedTransactionAfterTransientRepairFailure(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	testkit.NoErr(t, err)
	defer db.Close()
	lock := regexp.QuoteMeta("SELECT pg_advisory_xact_lock($1)")
	mock.ExpectPing()
	mock.ExpectBegin()
	mock.ExpectExec(lock).WithArgs(bootstrapLockID).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectRollback()
	mock.ExpectBegin()
	mock.ExpectExec(lock).WithArgs(bootstrapLockID).WillReturnResult(sqlmock.NewResult(0, 0))
	mock.ExpectCommit()
	var firstAttempts, secondAttempts int
	var firstTx *sql.Tx
	first := func(_ context.Context, tx *sql.Tx) error {
		firstAttempts++
		firstTx = tx
		if firstAttempts == 1 {
			return &pgconn.PgError{Code: "55P03"}
		}
		return nil
	}
	second := func(_ context.Context, tx *sql.Tx) error {
		secondAttempts++
		if firstAttempts != 2 || tx != firstTx {
			return errors.New("repair did not join the retried transaction")
		}
		return nil
	}
	testkit.NoErr(t, Start(t.Context(), db, first, second))
	testkit.Checkf(t, secondAttempts == 1, "second repair called %d times", secondAttempts)
	testkit.NoErr(t, mock.ExpectationsWereMet())
}
