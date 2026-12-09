package store

import (
	"context"
	"errors"
	"testing"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestRouteBusinessSnapshotDatabaseErrorRollsBackWithoutResult(t *testing.T) {
	db, mock, err := sqlmock.New()
	mustNoErr(t, err)
	defer db.Close()
	mock.ExpectBegin()
	mock.ExpectQuery("SELECT transaction_timestamp").WillReturnError(errors.New("snapshot unavailable"))
	mock.ExpectRollback()
	s := &Store{db: db, databaseURL: "postgres://test"}
	snapshot, err := s.CaptureRouteBusinessSnapshot(context.Background())
	testkit.Require(t, !(err == nil || snapshot.Revision != "" || len(snapshot.Apps) != 0), "partial snapshot returned", err)
	mustNoErr(t, mock.ExpectationsWereMet())
}
