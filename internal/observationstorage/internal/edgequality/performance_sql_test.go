package edgequality

import (
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestPerformanceWritesBindEveryColumn(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct{ table, query string }{
		{"fugue_edge_performance_samples", pgRecordEdgePerformanceSampleInsertSQL},
		{"fugue_edge_quality_rollups", pgUpsertEdgeQualityRollupSQL},
	} {
		t.Run(tc.table, func(t *testing.T) {
			_, definition, ok := strings.Cut(tc.query, "INSERT INTO "+tc.table+" (")
			if !ok {
				t.Fatal("missing INSERT definition")
			}
			columns, values, ok := strings.Cut(definition, ") VALUES (")
			if !ok {
				t.Fatal("missing VALUES definition")
			}
			values, _, ok = strings.Cut(values, ")\nON CONFLICT")
			if !ok {
				t.Fatal("missing ON CONFLICT clause")
			}
			count := len(strings.Split(columns, ","))
			matches := regexp.MustCompile(`\$(\d+)`).FindAllStringSubmatch(values, -1)
			if count != len(matches) {
				t.Fatalf("%d insert columns have %d placeholders", count, len(matches))
			}
			seen := make(map[int]bool, count)
			for _, match := range matches {
				value, err := strconv.Atoi(match[1])
				if err != nil {
					t.Fatalf("parse placeholder %q: %v", match[0], err)
				}
				seen[value] = true
			}
			for index := 1; index <= count; index++ {
				if !seen[index] {
					t.Errorf("missing placeholder $%d", index)
				}
			}
		})
	}
}

func TestRollupUpsertBatches(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		rows int
		want []int
	}{
		{129, []int{128, 1}},
		{1228, []int{128, 128, 128, 128, 128, 128, 128, 128, 128, 76}},
	} {
		t.Run(strconv.Itoa(tc.rows), func(t *testing.T) {
			now := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
			rollups := []model.EdgeQualityRollup{{Window: "5m", EdgeGroupID: "edge"}} // Invalid: no hostname.
			for i := 0; i < tc.rows; i++ {
				rollups = append(rollups, model.EdgeQualityRollup{Window: "5m", WindowStartedAt: now, Hostname: fmt.Sprintf("h-%d.example", i), EdgeGroupID: "edge"})
			}
			db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			mock.ExpectBegin()
			for _, rows := range tc.want {
				mock.ExpectExec(rollupUpsertSQL(rows)).WillReturnResult(sqlmock.NewResult(0, int64(rows)))
			}
			mock.ExpectCommit()
			tx, err := db.BeginTx(t.Context(), nil)
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err := pgApplyEdgeQualityRollups(t.Context(), tx, rollups, nil, now); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestRollupUpsertDuplicatesAndWriteError(t *testing.T) {
	t.Parallel()
	db, mock, err := sqlmock.New(sqlmock.QueryMatcherOption(sqlmock.QueryMatcherEqual))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	writeErr := errors.New("write rejected")
	mock.ExpectBegin()
	mock.ExpectExec(rollupUpsertSQL(1)).WillReturnResult(sqlmock.NewResult(0, 1))
	mock.ExpectExec(rollupUpsertSQL(2)).WillReturnError(writeErr)
	mock.ExpectRollback()
	tx, err := db.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	now := time.Date(2026, 12, 1, 0, 0, 0, 123000, time.UTC)
	first := model.EdgeQualityRollup{Window: "5m", WindowStartedAt: now, Hostname: "example.com", EdgeGroupID: "edge"}
	duplicate := first
	duplicate.WindowStartedAt = now.Add(999 * time.Nanosecond).In(time.FixedZone("other", 3600))
	duplicate.Hostname = " .EXAMPLE.com. "
	distinct := first
	distinct.WindowStartedAt = now.Add(time.Microsecond)
	if err := pgApplyEdgeQualityRollups(t.Context(), tx, []model.EdgeQualityRollup{first, duplicate, distinct}, nil, now); !errors.Is(err, writeErr) {
		t.Fatalf("upsert error = %v, want %v", err, writeErr)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}
