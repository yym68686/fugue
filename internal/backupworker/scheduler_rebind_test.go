package backupworker

import (
	"bytes"
	"context"
	"fmt"
	"log"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

func TestBindingDeferralTracksPolicyRevisionAndRecovers(t *testing.T) {
	now := time.Unix(1700000000, 0)
	p := model.BackupPolicy{ID: "policy", UpdatedAt: now}
	var logs bytes.Buffer
	calls := 0
	var failure error = contract.ErrNotFound
	s := Scheduler{Log: log.New(&logs, "", 0), RebindTarget: func(r model.BackupRun) (model.BackupRun, error) { calls++; return r, failure }}
	bind := func(at time.Time) bool {
		_, ok := s.bindDue(p.ID, p.UpdatedAt, model.BackupRun{PolicyID: p.ID}, at)
		return ok
	}
	if bind(now) || bind(now.Add(time.Minute)) || calls != 1 {
		t.Fatal("repeated a blocked lookup")
	}
	for range 10 {
		now = s.blocked[p.ID].until
		bind(now)
	}
	if strings.Count(logs.String(), "target_not_found") != 1 || s.blocked[p.ID].delay != 30*time.Minute {
		t.Fatalf("unbounded repeat: %v %s", s.blocked, logs.String())
	}
	failure = ErrTargetNotAuthorized
	p.UpdatedAt = now
	if bind(now) || !strings.Contains(logs.String(), "target_ownership_mismatch") {
		t.Fatal("revision did not recheck ownership")
	}
	failure = nil
	p.UpdatedAt = now.Add(time.Second)
	if !bind(now.Add(time.Second)) || len(s.blocked) != 0 {
		t.Fatal("repair did not resume")
	}
}

type blockedScheduleStore struct {
	ScheduleStore
	policies []model.BackupPolicy
	created  []string
}

func (s *blockedScheduleStore) ListDueBackupPolicies(_ time.Time, n int) ([]model.BackupPolicy, error) {
	return s.policies[:min(n, len(s.policies))], nil
}

func (s *blockedScheduleStore) CreateScheduledBackupRun(r model.BackupRun) (model.BackupRun, error) {
	s.created = append(s.created, r.PolicyID)
	return r, nil
}

func (*blockedScheduleStore) ListExpiredBackupExecutions(context.Context, time.Time, time.Duration, int) ([]model.BackupRun, error) {
	return nil, nil
}
func (*blockedScheduleStore) ListDueBackupRetryRuns(time.Time, int) ([]model.BackupRun, error) {
	return nil, nil
}
func (*blockedScheduleStore) ListUnclaimedBackupExecutionIDs(context.Context, time.Time, int) ([]string, error) {
	return nil, nil
}
func (*blockedScheduleStore) ListPendingCoordinatedBackupRuns(time.Time, int) ([]model.BackupRun, error) {
	return nil, nil
}

func TestBlockedPageDoesNotStarveNextPolicyOrSpendRetryBudget(t *testing.T) {
	db := &blockedScheduleStore{}
	for i := range backupAdmissionLimit {
		db.policies = append(db.policies, model.BackupPolicy{ID: fmt.Sprintf("blocked-%d", i)})
	}
	db.policies = append(db.policies, model.BackupPolicy{ID: "available"})
	lookups := 0
	s := Scheduler{Store: db, OwnsExecution: func(context.Context) (bool, error) { return true, nil },
		Execute: func(context.Context, string) {}, RebindTarget: func(r model.BackupRun) (model.BackupRun, error) {
			lookups++
			if r.PolicyID != "available" {
				return r, contract.ErrNotFound
			}
			return r, nil
		}}
	if !s.Scan(context.Background()) || !s.Scan(context.Background()) || lookups != len(db.policies) || len(db.created) != 1 || db.created[0] != "available" {
		t.Fatalf("lookups=%d created=%v", lookups, db.created)
	}
	r := model.BackupRun{ID: "failed", PolicyID: "blocked-0", Trigger: model.BackupRunTriggerScheduled}
	s.scheduleRetry(r, true)
	s.scheduleRetry(r, true)
	if lookups != len(db.policies)+1 || len(s.blocked) != backupAdmissionLimit+1 {
		t.Fatal("retry must use its own run revision and defer repeated rebinds")
	}
}
