package backupworker

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func TestKeepBackupRunLeaseGivesUpBeforeRecoveryOnDatabaseOutage(t *testing.T) {
	const ttl = 220 * time.Millisecond
	const period = 50 * time.Millisecond
	started := time.Now()
	renewed := false
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	kept := keepBackupRunLease(ctx, started, ttl, period, func(renewCtx context.Context, _ time.Time) error {
		renewed = true
		deadline, ok := renewCtx.Deadline()
		testkit.Checkf(t, !(!ok || !deadline.Equal(started.Add(ttl-period))), "renewal deadline = %v, want %v", deadline, started.Add(ttl-period))
		<-renewCtx.Done()
		return renewCtx.Err()
	})
	testkit.Requiref(t, !(!renewed || kept || ctx.Err() != nil), "attempted renewal = %v, lease kept = %v, outer context = %v", renewed, kept, ctx.Err())
}

func TestExecutorReusesCompletedLonghornArtifact(t *testing.T) {
	backup := model.BackupArtifact{ID: "completed-artifact", SizeBytes: 12}
	executor := Executor{
		LonghornResultForClaim: func(context.Context, model.BackupRun) (model.BackupArtifact, error) {
			return backup, nil
		},
		Check: func(model.BackupRun) error {
			t.Fatal("revalidated after the remote backup was already committed")
			return nil
		},
		Backup: func(context.Context, model.BackupRun) ([]model.BackupArtifact, error) {
			t.Fatal("repeated a completed remote backup")
			return nil, nil
		},
	}
	got, err := executor.performBackup(t.Context(), model.BackupRun{Target: model.BackupTarget{Engine: model.BackupEngineLonghornSnapshot}})
	testkit.Requiref(t, !(err != nil || len(got) != 1 || got[0].ID != backup.ID), "recovered %v, expected the durable artifact, error %v", got, err)
}

func TestKeepBackupRunLeaseRetriesTransientFailureAndStopsOnConflict(t *testing.T) {
	const ttl = 10 * time.Second
	const period = 5 * time.Millisecond
	started := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	var confirmedAt time.Time
	calls := 0
	kept := keepBackupRunLease(ctx, started, ttl, period, func(renewCtx context.Context, sentAt time.Time) error {
		calls++
		switch calls {
		case 1:
			return errors.New("temporary database failure")
		case 2:
			confirmedAt = sentAt
			return nil
		default:
			// The test context expires first, so canceling it is handled as a
			// clean stop until the DB takes the claim away explicitly.
			testkit.Checkf(t, !(confirmedAt.IsZero() || renewCtx.Err() != nil), "renewal was not retried within the execution context")
			return storecontract.ErrConflict
		}
	})
	testkit.Requiref(t, !(kept || calls != 3), "lease kept = %v, received %d renewals", kept, calls)
}
