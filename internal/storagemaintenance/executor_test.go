package storagemaintenance

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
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
			sweeps := 0
			var countedAt time.Time
			executor := BackupExecutor{CountCleanupCandidates: func(now time.Time) (int, error) {
				countedAt = now
				return tc.count, nil
			}}
			if tc.embedded {
				executor.EmbeddedBackupCleanup = func(context.Context) { sweeps++ }
			}
			start := time.Now().UTC()
			got, err := executor.Run(t.Context(), model.StorageMaintenanceJob{Kind: "backup-cleanup", Execute: tc.execute})
			testkit.Requiref(t, !((tc.pending && !errors.Is(err, ErrLonghornCleanupPending)) || (!tc.pending && err != nil) || sweeps != tc.wantSweep), "error=%v sweeps=%d, want pending=%t sweeps=%d", err, sweeps, tc.pending, tc.wantSweep)
			testkit.Requiref(t, !(got["remaining_candidates"] != tc.count || got["truncated"] != (tc.count == 501) || countedAt.Before(start) || countedAt.After(time.Now().UTC())), "unexpected report or selection: report=%+v countedAt=%v", got, countedAt)
		})
	}
}
