package storagemaintenance

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

func TestExecutorReportsCleanupWithoutTakingOwnership(t *testing.T) {
	for _, tc := range []struct {
		name      string
		execute   bool
		embedded  bool
		count     int
		wantSweep int
		pending   bool
	}{
		{name: "preview never sweeps", embedded: true, count: 501},
		{name: "worker owns effects", execute: true, count: 501, pending: true},
		{name: "legacy embedded compatibility", execute: true, embedded: true, count: 1, wantSweep: 1, pending: true},
		{name: "drained queue", execute: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &cleanupExecutionFixture{count: tc.count}
			sweeps := 0
			executor := Executor{Store: db, BackupArtifactGCGrace: time.Hour}
			if tc.embedded {
				executor.EmbeddedBackupCleanup = func(context.Context) { sweeps++ }
			}
			start := time.Now().UTC().Add(-time.Hour)
			got, err := executor.Run(t.Context(), model.StorageMaintenanceJob{Kind: "backup-cleanup", Execute: tc.execute})
			if (tc.pending && !errors.Is(err, ErrLonghornCleanupPending)) || (!tc.pending && err != nil) || sweeps != tc.wantSweep {
				t.Fatalf("error=%v sweeps=%d, want pending=%t sweeps=%d", err, sweeps, tc.pending, tc.wantSweep)
			}
			if got["remaining_candidates"] != tc.count || got["truncated"] != (tc.count == 501) || db.filter.Limit != 501 || db.filter.Before.Before(start) || db.filter.Before.After(time.Now().UTC().Add(-time.Hour)) {
				t.Fatalf("unexpected report or selection: report=%+v filter=%+v", got, db.filter)
			}
		})
	}
}

type cleanupExecutionFixture struct {
	ExecutionStore
	count  int
	filter contract.BackupArtifactCleanupFilter
}

func (f *cleanupExecutionFixture) ListBackupArtifactCleanupCandidates(filter contract.BackupArtifactCleanupFilter) ([]model.BackupArtifact, error) {
	f.filter = filter
	return make([]model.BackupArtifact, f.count), nil
}
