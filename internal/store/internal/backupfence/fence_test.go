package backupfence

import (
	"errors"
	"testing"

	"fugue/internal/store/contract"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestRecoveryRequiresBothFencesInTheCallerTransaction(t *testing.T) {
	for _, test := range []struct {
		name        string
		handoffHeld bool
		owner       string
		attemptHeld bool
		want        error
	}{
		{name: "handoff holds the owner lock", want: contract.ErrConflict},
		{name: "handoff already committed", handoffHeld: true, owner: "worker", want: contract.ErrConflict},
		{name: "attempt is still active", handoffHeld: true, owner: "api", want: contract.ErrConflict},
		{name: "legacy API owns idle attempt", handoffHeld: true, attemptHeld: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock := testkit.Must2(sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual)))(t)
			defer db.Close()
			mock.ExpectBegin()
			tx := testkit.Must(db.BeginTx(t.Context(), nil))(t)
			defer tx.Rollback()
			mock.ExpectQuery(`SELECT pg_try_advisory_xact_lock_shared(hashtextextended($1,0))`).
				WithArgs("backup-execution/owner/v1").WillReturnRows(sqlmock.NewRows([]string{"held"}).AddRow(test.handoffHeld))
			if test.handoffHeld {
				rows := sqlmock.NewRows([]string{"value"})
				if test.owner != "" {
					rows.AddRow(test.owner)
				}
				mock.ExpectQuery(`SELECT value FROM fugue_meta WHERE key = $1`).
					WithArgs("backup-execution/owner/v1").WillReturnRows(rows)
				if test.owner != "worker" {
					mock.ExpectQuery(`SELECT pg_try_advisory_xact_lock(hashtextextended($1,0))`).
						WithArgs("backup-execution/attempt/run-a").WillReturnRows(sqlmock.NewRows([]string{"held"}).AddRow(test.attemptHeld))
				}
			}
			mock.ExpectRollback()
			if err := AdmitRecovery(t.Context(), tx, "run-a"); !errors.Is(err, test.want) {
				t.Fatalf("admit recovery: got %v, want %v", err, test.want)
			}
			testkit.NoErr(t, tx.Rollback())
			testkit.NoErr(t, mock.ExpectationsWereMet())
		})
	}
}
