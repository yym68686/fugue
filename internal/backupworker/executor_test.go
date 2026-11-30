package backupworker

import (
	"context"
	"errors"
	"testing"
	"time"

	"fugue/internal/store"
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
		if !ok || !deadline.Equal(started.Add(ttl-period)) {
			t.Errorf("renewal deadline = %v, want %v", deadline, started.Add(ttl-period))
		}
		<-renewCtx.Done()
		return renewCtx.Err()
	})
	if !renewed || kept || ctx.Err() != nil {
		t.Fatalf("attempted renewal = %v, lease kept = %v, outer context = %v", renewed, kept, ctx.Err())
	}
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
			if confirmedAt.IsZero() || renewCtx.Err() != nil {
				t.Errorf("renewal was not retried within the execution context")
			}
			return store.ErrConflict
		}
	})
	if kept || calls != 3 {
		t.Fatalf("lease kept = %v, received %d renewals", kept, calls)
	}
}
