package store

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
)

func TestStorageObservationReportsCommittedWorkerHeartbeatProgress(t *testing.T) {
	path := t.TempDir()
	policy := testRetentionPolicy()
	raw, err := json.Marshal(policy)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, "observation-retention.json"), raw, 0600); err != nil {
		t.Fatal(err)
	}
	for _, owner := range []string{"worker", "api"} {
		t.Run(owner, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
			rows := sqlmock.NewRows([]string{"owner", "completed_at", "completed_passes", "total_deleted", "integrity_failures"})
			mock.ExpectQuery(regexp.QuoteMeta(heartbeatRetentionStatusSQL)).WillReturnRows(rows.AddRow(owner, at, 7, 3, 1))
			s := &Store{db: db}
			observation, err := s.StorageObservation(t.Context(), filepath.Join(path, "storage-policy.json"))
			if err != nil {
				t.Fatal(err)
			}
			status := observation.(map[string]any)["observation_retention"].(map[string]any)
			if status["policy"] != policy || status["policy_read_failed"] != false || len(status["process_deleted_rows"].(map[string]int64)) != 0 {
				t.Fatalf("diagnostic compatibility or API attribution changed: %v", status)
			}
			if owner == "worker" {
				if status["projected_status_available"] != true || status["last_run_at"] != at || status["worker_total_deleted_rows"] != int64(3) || status["worker_integrity_failures"] != int64(1) {
					t.Fatalf("committed worker projection not present: %v", status)
				}
			} else if status["projected_status_available"] != false || status["last_run_failed"] != true || status["writer_owner"] != nil {
				t.Fatalf("an unexpected owner was presented as the worker: %v", status)
			}
			if err := mock.ExpectationsWereMet(); err != nil {
				t.Fatal(err)
			}
		})
	}
}
