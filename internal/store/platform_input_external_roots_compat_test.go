package store

import (
	"database/sql"
	"errors"
	"testing"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestRetiredExternalRegistryReaderDoesNotIgnoreUnknownOrPartialState(t *testing.T) {
	for _, scenario := range []string{"absent", "lookup-failed", "partial"} {
		t.Run(scenario, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			mustNoErr(t, err)
			defer db.Close()
			mock.ExpectBegin()
			tx, err := db.BeginTx(t.Context(), nil)
			mustNoErr(t, err)
			query := mock.ExpectQuery("SELECT to_regclass")
			if scenario == "lookup-failed" {
				query.WillReturnError(errors.New("catalog unavailable"))
			} else {
				query.WillReturnRows(sqlmock.NewRows([]string{"installed"}).AddRow(scenario == "partial"))
			}
			if scenario == "partial" {
				mock.ExpectQuery("SELECT").WillReturnError(sql.ErrNoRows)
			}
			roots, revision, err := compilerInputExternalRoots(t.Context(), tx, 32, nil)
			testkit.Require(t, !((err == nil) != (scenario == "absent") || len(roots) != 0 || revision != 0), scenario, roots, revision, err)
			mock.ExpectRollback()
			mustNoErr(t, tx.Rollback())
			mustNoErr(t, mock.ExpectationsWereMet())
		})
	}
}
