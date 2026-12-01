package backuppg

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"

	"github.com/jackc/pgx/v5/pgconn"
)

type scanFunc func(...any) error

func (scan scanFunc) Scan(destinations ...any) error {
	return scan(destinations...)
}

func TestScanRunPreservesLeaseAndNormalizesLegacyValues(t *testing.T) {
	leaseUntil := time.Date(2026, time.December, 1, 15, 0, 0, 0, time.UTC)
	run, err := ScanRun(scanFunc(func(destinations ...any) error {
		*destinations[0].(*string) = "run-1"
		*destinations[1].(*sql.NullString) = sql.NullString{String: " policy-1 ", Valid: true}
		*destinations[5].(*[]byte) = []byte(`{"workspace_id":" workspace-1 "}`)
		*destinations[14].(*string) = " worker-1 "
		*destinations[15].(*sql.NullTime) = sql.NullTime{Time: leaseUntil, Valid: true}
		return nil
	}))
	if err != nil {
		t.Fatal(err)
	}
	if run.ID != "run-1" || run.PolicyID != "policy-1" || run.Target.WorkspaceID != "workspace-1" || run.AppID != "" {
		t.Fatalf("unexpected scan result: %#v", run)
	}
	if run.LeaseOwner != "worker-1" || run.LockedUntil == nil || !run.LockedUntil.Equal(leaseUntil) || run.HeartbeatAt != nil {
		t.Fatalf("unexpected lease: %#v", run)
	}
	if run.Status != model.BackupRunStatusPending || run.Trigger != model.BackupRunTriggerManual || run.Attempt != 1 {
		t.Fatalf("unexpected legacy defaults: %#v", run)
	}
}

func TestBackupRowScanErrorsUseStoreContract(t *testing.T) {
	for _, test := range []struct {
		name string
		err  error
		want error
	}{
		{name: "absent", err: sql.ErrNoRows, want: contract.ErrNotFound},
		{name: "duplicate", err: &pgconn.PgError{Code: "23505"}, want: contract.ErrConflict},
		{name: "serialization", err: &pgconn.PgError{Code: "40001"}, want: contract.ErrConflict},
	} {
		t.Run(test.name, func(t *testing.T) {
			_, err := ScanArtifact(scanFunc(func(...any) error { return fmt.Errorf("scan: %w", test.err) }))
			if !errors.Is(err, test.want) {
				t.Fatalf("scan error %v, want %v", err, test.want)
			}
		})
	}
}
