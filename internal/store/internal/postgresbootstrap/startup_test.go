package postgresbootstrap

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestIsRetryableBootstrapError(t *testing.T) {
	t.Parallel()
	for _, code := range []string{"40P01", "40001", "55P03"} {
		if !isRetryable(fmt.Errorf("wrap: %w", &pgconn.PgError{Code: code})) {
			t.Errorf("expected %s to be retryable during bootstrap", code)
		}
	}
	if isRetryable(&pgconn.PgError{Code: "23505"}) || isRetryable(sql.ErrNoRows) {
		t.Fatal("retry allowed for a permanent failure")
	}
}

func TestPostgresBootstrapTimeoutCoversRollingStartupContention(t *testing.T) {
	t.Parallel()
	if bootstrapTimeout < 5*time.Minute {
		t.Fatalf("postgres bootstrap must cover rolling startup lock contention, got %s", bootstrapTimeout)
	}
	if pingTimeout+bootstrapTimeout > 6*time.Minute {
		t.Fatalf("startup must fit in its probe window, ping=%s bootstrap=%s", pingTimeout, bootstrapTimeout)
	}
}

func TestBootstrapRestartsTheWholeLockedTransactionAfterTransientRepairFailure(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.MonitorPingsOption(true))
	if err != nil {
		t.Fatal(err)
	}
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
	if err := Start(t.Context(), db, first, second); err != nil {
		t.Fatal(err)
	}
	if secondAttempts != 1 {
		t.Errorf("second repair called %d times", secondAttempts)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
