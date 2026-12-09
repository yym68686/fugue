package store

import (
	"database/sql/driver"
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/DATA-DOG/go-sqlmock"
)

func TestReleaseMetricsSnapshotUsesTwoQueriesAndNarrowProjection(t *testing.T) {
	db, mock, err := sqlmock.New(sqlmock.ValueConverterOption(performanceArrayConverter{}))
	mustNoErr(t, err)
	defer db.Close()
	s := &Store{db: db, databaseURL: "postgres://example", dbReady: true}
	now := time.Now()
	mock.ExpectBegin()
	mock.ExpectQuery(`SELECT id,trigger_type,status,started_at,finished_at FROM fugue_release_attempts`).WithArgs(500).WillReturnRows(sqlmock.NewRows([]string{"id", "trigger_type", "status", "started_at", "finished_at"}).AddRow("attempt", "manual", "succeeded", now, nil))
	mock.ExpectQuery(`(?s)SELECT release_attempt_id.*FROM fugue_release_steps WHERE release_attempt_id = ANY`).WithArgs(sqlmock.AnyArg()).WillReturnRows(sqlmock.NewRows([]string{"release_attempt_id", "id", "step_type", "status", "started_at", "finished_at", "phase"}).AddRow("attempt", "step", "deploy_apply", "succeeded", now, now, "candidate"))
	mock.ExpectCommit()
	got, err := s.LoadReleaseMetricsSnapshot(t.Context(), 500)
	mustNoErr(t, err)
	testkit.Requiref(t, !(len(got.Attempts) != 1 || len(got.Steps["attempt"]) != 1 || got.Steps["attempt"][0].Payload["phase"] != "candidate"), "bad projection %+v", got)
	testkit.NoErr(t, mock.ExpectationsWereMet())
}

type performanceArrayConverter struct{}

func (performanceArrayConverter) ConvertValue(v any) (driver.Value, error) {
	if a, ok := v.([]string); ok {
		b, e := json.Marshal(a)
		return string(b), e
	}
	return driver.DefaultParameterConverter.ConvertValue(v)
}
