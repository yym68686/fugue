package backupworker

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

type executionFixture struct {
	run      model.BackupRun
	claimErr error
	finished []storecontract.BackupRunFinish
}

func (f *executionFixture) GetBackupRun(string, string, bool) (model.BackupRun, error) {
	return f.run, nil
}

func (f *executionFixture) ClaimBackupRun(string, string, time.Time, time.Duration) (model.BackupRun, error) {
	return f.run, f.claimErr
}

func (f *executionFixture) HeartbeatBackupRun(string, string, time.Time, time.Duration) (model.BackupRun, error) {
	return f.run, nil
}

func (f *executionFixture) FinishBackupRun(_, _ string, outcome storecontract.BackupRunFinish) (model.BackupRun, error) {
	f.finished = append(f.finished, outcome)
	return f.run, nil
}

func TestExecutorUsesClaimBeforeBackupAndFinishesThroughTheLease(t *testing.T) {
	for _, test := range []struct {
		name               string
		claimErr, runErr   error
		wantStatus         string
		wantRun, wantRetry bool
	}{
		{name: "claim owned elsewhere", claimErr: fmt.Errorf("stale claim: %w", storecontract.ErrConflict)},
		{name: "successful backup", wantRun: true, wantStatus: model.BackupRunStatusSucceeded},
		{name: "failed backup", runErr: errors.New("engine failed"), wantRun: true, wantRetry: true, wantStatus: model.BackupRunStatusFailed},
	} {
		t.Run(test.name, func(t *testing.T) {
			f := &executionFixture{
				run: model.BackupRun{ID: "run", Status: model.BackupRunStatusPending,
					Target: model.BackupTarget{Type: model.BackupTargetDataWorkspace}},
				claimErr: test.claimErr,
			}
			ran, retried := false, false
			worker := Executor{
				Store: f, Timeout: time.Second, LeaseOwner: "test-worker",
				Check: func(model.BackupRun) error { return nil },
				Backup: func(context.Context, model.BackupRun) ([]model.BackupArtifact, error) {
					ran = true
					return []model.BackupArtifact{{SizeBytes: 17}, {SizeBytes: 5}}, test.runErr
				},
				ScheduleRetry: func(context.Context, model.BackupRun, error) {
					if len(f.finished) != 1 {
						t.Fatal("retry scheduled before durable failure completion")
					}
					retried = true
				},
			}
			worker.Run(context.Background(), f.run.ID)
			if ran != test.wantRun || retried != test.wantRetry {
				t.Fatalf("ran=%v retried=%v", ran, retried)
			}
			if test.wantStatus == "" {
				if len(f.finished) != 0 {
					t.Fatal("unowned run was finalized")
				}
				return
			}
			if len(f.finished) != 1 || f.finished[0].Status != test.wantStatus {
				t.Fatalf("finished=%+v, want %q", f.finished, test.wantStatus)
			}
			if test.runErr == nil && (f.finished[0].ArtifactCount != 2 || f.finished[0].BytesWritten != 22) {
				t.Fatalf("artifact accounting lost: %+v", f.finished[0])
			}
		})
	}
}
