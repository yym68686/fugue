package backupworker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"
)

type busyRegistrationStore struct {
	LonghornRecoveryStore
	attempts int
}

func (s *busyRegistrationStore) WithAdvisoryLock(context.Context, string, func() error) (bool, error) {
	s.attempts++
	return false, nil
}

func TestLonghornRegistrationHonorsEarlierDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 1500*time.Millisecond)
		defer cancel()
		db := &busyRegistrationStore{}
		locked, err := waitLonghornRegistrationLock(ctx, db, func() error {
			t.Fatal("registration ran without a lock")
			return nil
		})
		if locked || !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected the caller's deadline with the lock still busy, got locked=%v err=%v", locked, err)
		}
		if db.attempts != 2 {
			t.Fatalf("expected one initial attempt and one retry before the deadline, got %d", db.attempts)
		}
	})
}
