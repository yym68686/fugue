package schemamigrate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

const platformStateInspectQueryPattern = `(?s)SELECT attribute\.attname,.*WHERE attribute\.attrelid = to_regclass\('fugue_platform_consumer_instances'\)::oid`

func exactPlatformStateRows() *sqlmock.Rows {
	return sqlmock.NewRows([]string{"column_name", "data_type", "is_nullable", "column_default"}).
		AddRow("candidate_generation", "text", "NO", "''::text").
		AddRow("observation_evidence_hash", "text", "NO", "''::text").
		AddRow("observation_window_started_at", "timestamp with time zone", "YES", "").
		AddRow("observation_window_heartbeat_count", "bigint", "NO", "0")
}

func TestPlatformStateMigrationLive(t *testing.T) {
	databaseURL := os.Getenv("FUGUE_SCHEMA_TEST_DATABASE_URL")
	if databaseURL == "" {
		databaseURL = os.Getenv("FUGUE_TEST_DATABASE_URL")
	}
	if databaseURL == "" {
		t.Skip("requires disposable local PostgreSQL")
	}
	u, err := url.Parse(strings.TrimSpace(databaseURL))
	testkit.Require(t, !(err != nil || u.Hostname() != "127.0.0.1" || !strings.HasPrefix(u.Path, "/fugue_test") ||
		(u.Scheme != "postgres" && u.Scheme != "postgresql") || u.Query().Has("host")), "disposable loopback PostgreSQL database required")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	root, err := sql.Open("pgx", u.String())
	testkit.NoErr(t, err)
	defer root.Close()
	schema := fmt.Sprintf("platform_state_migration_%d", time.Now().UnixNano())
	if _, err := root.ExecContext(ctx, "CREATE SCHEMA "+schema); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanupCtx, cancelCleanup := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancelCleanup()
		if _, err := root.ExecContext(cleanupCtx, "DROP SCHEMA "+schema+" CASCADE"); err != nil {
			t.Errorf("remove test schema: %v", err)
		}
	}()

	q := u.Query()
	q.Set("search_path", schema)
	u.RawQuery = q.Encode()
	scoped := u.String()
	db, err := sql.Open("pgx", scoped)
	testkit.NoErr(t, err)
	defer db.Close()
	for _, query := range []string{
		"CREATE TABLE fugue_platform_consumer_instances (consumer_id text PRIMARY KEY)",
		"INSERT INTO fugue_platform_consumer_instances (consumer_id) VALUES ('legacy-consumer')",
	} {
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	if err := MigratePlatformState(ctx, "  "+scoped+"  "); err != nil {
		t.Fatalf("first schema migration: %v", err)
	}
	if err := MigratePlatformState(ctx, scoped); err != nil {
		t.Fatalf("idempotent schema migration: %v", err)
	}
	var defaultsOK bool
	if err := db.QueryRowContext(ctx, `
SELECT candidate_generation = '' AND observation_evidence_hash = ''
   AND observation_window_started_at IS NULL AND observation_window_heartbeat_count = 0
FROM fugue_platform_consumer_instances WHERE consumer_id = 'legacy-consumer'`).Scan(&defaultsOK); err != nil {
		t.Fatalf("read migrated consumer: %v", err)
	}
	testkit.Require(t, defaultsOK, "existing consumer did not receive the migration defaults")
}

func TestNormalizeDatabaseURLMatchesStoreDSNCompatibility(t *testing.T) {
	for _, input := range []string{
		"  postgresql://user:password@db.example:5432/fugue?sslmode=require\n",
		"\thost=db.example port=5432 user=fugue password=secret dbname=fugue sslmode=require  ",
	} {
		got, err := normalizeDatabaseURL(input)
		testkit.NoErrf(t, err, "normalize %q: %v", input, err)
		testkit.Requiref(t, got == strings.TrimSpace(input), "normalized DSN = %q, want trimmed input", got)
	}
	for _, input := range []string{"", "   ", "://invalid"} {
		if _, err := normalizeDatabaseURL(input); err == nil {
			t.Fatalf("invalid database URL %q was accepted", input)
		}
	}
}

func TestWaitForPlatformStateTable(t *testing.T) {
	database, mock, err := sqlmock.New()
	testkit.NoErr(t, err)
	defer database.Close()
	mock.ExpectQuery(regexp.QuoteMeta(`SELECT to_regclass('fugue_platform_consumer_instances')::oid`)).
		WillReturnRows(sqlmock.NewRows([]string{"oid"}).AddRow(int64(42)))
	if err := waitForPlatformStateTable(context.Background(), database, time.Millisecond); err != nil {
		t.Fatalf("waitForPlatformStateTable: %v", err)
	}
	testkit.NoErr(t, mock.ExpectationsWereMet())
}

func TestApplyPlatformStateIsLockedTransactionalAndIdempotent(t *testing.T) {
	for _, tc := range []struct {
		name     string
		existing *sqlmock.Rows
		apply    bool
	}{
		{name: "missing", existing: sqlmock.NewRows([]string{"column_name", "data_type", "is_nullable", "column_default"}), apply: true},
		{name: "exact", existing: exactPlatformStateRows()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, mock, err := sqlmock.New()
			testkit.NoErr(t, err)
			defer database.Close()
			mock.ExpectBegin()
			mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('lock_timeout', $1, true)`)).
				WithArgs(platformStateLockLimit.String()).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectExec(regexp.QuoteMeta(`SELECT pg_advisory_xact_lock($1)`)).
				WithArgs(platformStateLockID).WillReturnResult(sqlmock.NewResult(0, 1))
			mock.ExpectQuery(platformStateInspectQueryPattern).WillReturnRows(tc.existing)
			if tc.apply {
				mock.ExpectExec(regexp.QuoteMeta(platformStateSQL)).WillReturnResult(sqlmock.NewResult(0, 0))
				mock.ExpectQuery(platformStateInspectQueryPattern).WillReturnRows(exactPlatformStateRows())
			}
			mock.ExpectCommit()
			if err := applyPlatformState(context.Background(), database); err != nil {
				t.Fatalf("applyPlatformState: %v", err)
			}
			testkit.NoErr(t, mock.ExpectationsWereMet())
		})
	}
}

func TestVerifyPlatformStateReportsMissingMigrationWithoutDDL(t *testing.T) {
	database, mock, err := sqlmock.New()
	testkit.NoErr(t, err)
	defer database.Close()
	mock.ExpectQuery(platformStateInspectQueryPattern).
		WillReturnRows(sqlmock.NewRows([]string{"column_name", "data_type", "is_nullable", "column_default"}))
	err = verifyPlatformState(context.Background(), database)
	testkit.Requiref(t, errors.Is(err, ErrPlatformStateMigrationRequired), "verifyPlatformState error = %v, want migration required", err)
	testkit.NoErr(t, mock.ExpectationsWereMet())
}

func TestApplyPlatformStateRejectsWrongExistingShape(t *testing.T) {
	database, mock, err := sqlmock.New()
	testkit.NoErr(t, err)
	defer database.Close()
	mock.ExpectBegin()
	mock.ExpectExec(regexp.QuoteMeta(`SELECT set_config('lock_timeout', $1, true)`)).
		WithArgs(platformStateLockLimit.String()).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(regexp.QuoteMeta(`SELECT pg_advisory_xact_lock($1)`)).
		WithArgs(platformStateLockID).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectQuery(platformStateInspectQueryPattern).WillReturnRows(
		sqlmock.NewRows([]string{"column_name", "data_type", "is_nullable", "column_default"}).
			AddRow("observation_evidence_hash", "text", "YES", "''::text"),
	)
	mock.ExpectRollback()
	if err := applyPlatformState(context.Background(), database); err == nil {
		t.Fatal("wrong existing schema shape was accepted")
	}
	testkit.NoErr(t, mock.ExpectationsWereMet())
}
