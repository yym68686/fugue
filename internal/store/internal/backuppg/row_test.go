package backuppg

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"

	"fugue/internal/testkit"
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
	testkit.NoErr(t, err)
	testkit.Requiref(t, !(run.ID != "run-1" || run.PolicyID != "policy-1" || run.Target.WorkspaceID != "workspace-1" || run.AppID != ""), "unexpected scan result: %#v", run)
	testkit.Requiref(t, !(run.LeaseOwner != "worker-1" || run.LockedUntil == nil || !run.LockedUntil.Equal(leaseUntil) || run.HeartbeatAt != nil), "unexpected lease: %#v", run)
	testkit.Requiref(t, !(run.Status != model.BackupRunStatusPending || run.Trigger != model.BackupRunTriggerManual || run.Attempt != 1), "unexpected legacy defaults: %#v", run)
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
			testkit.Requiref(t, errors.Is(err, test.want), "scan error %v, want %v", err, test.want)
		})
	}
}
