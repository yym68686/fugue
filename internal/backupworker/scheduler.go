package backupworker

import (
	"context"
	"errors"
	"log"
	"strings"
	"time"

	"fugue/internal/model"
	storecontract "fugue/internal/store/contract"
)

const (
	backupPendingScanLimit = 8
	backupRunMaxRetries    = 3
	backupAdmissionLimit   = 25
	backupQueuePageLimit   = 500 // policies_v1 and retries_to_publish_v1
	// A remote cleanup can hold the Longhorn backup store's deletion lock.
	// Retry for about a day so the schedule can recover after cleanup finishes.
	backupRunLonghornLockMaxRetries = 24
	backupRunLonghornLockRetryDelay = time.Hour
)

type ScheduleStore interface {
	ListDueBackupPolicies(time.Time, int) ([]model.BackupPolicy, error)
	CreateScheduledBackupRun(model.BackupRun) (model.BackupRun, error)
	ListExpiredBackupExecutions(context.Context, time.Time, time.Duration, int) ([]model.BackupRun, error)
	RecoverStaleBackupRun(model.BackupRun, time.Time, time.Duration) (model.BackupRun, error)
	ListDueBackupRetryRuns(time.Time, int) ([]model.BackupRun, error)
	ListUnclaimedBackupExecutionIDs(context.Context, time.Time, int) ([]string, error)
	ListPendingCoordinatedBackupRuns(time.Time, int) ([]model.BackupRun, error)
	CreateBackupRetryRun(model.BackupRun, string) (model.BackupRun, error)
}

type legacyRetryStore interface {
	ListBackupPolicies(storecontract.BackupPolicyFilter) ([]model.BackupPolicy, error)
	GetBackupRun(id, tenantID string, platformAdmin bool) (model.BackupRun, error)
}

type unpublishedRetryStore interface {
	ListUnpublishedBackupRetries(context.Context, int) ([]model.BackupRun, error)
}

type Scheduler struct {
	Store         ScheduleStore
	Log           *log.Logger
	OwnsExecution func(context.Context) (bool, error)
	RebindTarget  func(model.BackupRun) (model.BackupRun, error)
	Execute       func(context.Context, string)
	// Only the serial Scan loop owns this cache. A restart can recheck early,
	// but cannot create a run without the durable policy and ownership checks.
	blocked map[string]rebindBlock
}

type rebindBlock struct {
	updated time.Time
	until   time.Time
	delay   time.Duration
	reason  string
}

func (s *Scheduler) bindDue(key string, updated time.Time, run model.BackupRun, now time.Time) (model.BackupRun, bool) {
	block := s.blocked[key]
	if !block.updated.Equal(updated) {
		block = rebindBlock{}
	}
	if now.Before(block.until) {
		return run, false
	}
	bound, err := s.RebindTarget(run)
	if err == nil {
		delete(s.blocked, key)
		return bound, true
	}
	reason := "target_lookup_failed"
	switch {
	case errors.Is(err, storecontract.ErrNotFound):
		reason = "target_not_found"
	case errors.Is(err, ErrTargetNotAuthorized):
		reason = "target_ownership_mismatch"
	}
	if reason != block.reason {
		block.delay = 0
	}
	delay := min(30*time.Minute, max(2*time.Minute, 2*block.delay))
	if s.blocked == nil {
		s.blocked = make(map[string]rebindBlock)
	}
	if _, exists := s.blocked[key]; exists || len(s.blocked) < 2*backupQueuePageLimit {
		s.blocked[key] = rebindBlock{updated: updated, until: now.Add(delay), delay: delay, reason: reason}
	}
	if s.Log != nil && block.reason != reason {
		s.Log.Printf("backup scheduler blocked policy=%s trigger=%s reason=%s retry_in=%s", run.PolicyID, run.Trigger, reason, delay)
	}
	return run, false
}

// Scan reports whether the owner successfully read all of its durable queues.
func (s *Scheduler) Scan(ctx context.Context) bool {
	ownerCheck, cancel := context.WithTimeout(ctx, 2*time.Second)
	owns, err := s.OwnsExecution(ownerCheck)
	cancel()
	if err != nil || !owns {
		if err != nil && s.Log != nil && ctx.Err() == nil {
			s.Log.Printf("backup scheduler could not check execution ownership: %v", err)
		}
		return false
	}
	staleErr := s.RecoverStaleRuns(ctx)
	var unpublishedErr error
	if backlog, ok := s.Store.(unpublishedRetryStore); ok {
		unpublishedErr = s.enqueueUnpublishedRetries(ctx, backlog)
	} else {
		s.EnqueueRecoverableLonghornLockRetries()
	}
	queueErr := errors.Join(s.enqueueDueBackupRetries(ctx), s.EnqueuePendingCoordinatedRuns(ctx), s.EnqueuePendingOrdinaryRuns(ctx))
	now := time.Now().UTC()
	// Read past deferred entries without increasing the per-scan admission budget.
	policies, err := s.Store.ListDueBackupPolicies(now, min(backupQueuePageLimit, backupAdmissionLimit+len(s.blocked)))
	if err != nil {
		if s.Log != nil {
			s.Log.Printf("backup scheduler list due policies failed: %v", err)
		}
		return false
	}
	for id, block := range s.blocked {
		if now.Sub(block.until) > time.Hour {
			delete(s.blocked, id)
		}
	}
	admitted := 0
	for _, policy := range policies {
		if admitted >= backupAdmissionLimit || ctx.Err() != nil {
			break
		}
		candidate := model.BackupRun{
			PolicyID:        policy.ID,
			TenantID:        policy.TenantID,
			ProjectID:       policy.ProjectID,
			AppID:           policy.AppID,
			Target:          policy.Target,
			BackendID:       policy.BackendID,
			Trigger:         model.BackupRunTriggerScheduled,
			Version:         policy.Version,
			Status:          model.BackupRunStatusPending,
			RequestedByType: "system",
			RequestedByID:   "backup-scheduler",
		}
		candidate, ok := s.bindDue(policy.ID, policy.UpdatedAt, candidate, now)
		if !ok {
			continue
		}
		admitted++
		run, err := s.Store.CreateScheduledBackupRun(candidate)
		if errors.Is(err, storecontract.ErrConflict) {
			continue
		}
		if err != nil {
			if s.Log != nil {
				s.Log.Printf("backup scheduler enqueue policy=%s failed: %v", policy.ID, err)
			}
			continue
		}
		go s.Execute(ctx, run.ID)
	}
	return ctx.Err() == nil && staleErr == nil && unpublishedErr == nil && queueErr == nil
}

// A process can exit after recording failure and before enqueuing its retry.
// The worker examines the last failed automatic run recorded by each policy.
func (s *Scheduler) enqueueUnpublishedRetries(ctx context.Context, backlog unpublishedRetryStore) error {
	runs, err := backlog.ListUnpublishedBackupRetries(ctx, backupQueuePageLimit)
	if err != nil {
		if s.Log != nil && ctx.Err() == nil {
			s.Log.Printf("backup scheduler list unpublished retries failed: %v", err)
		}
		return err
	}
	for _, run := range runs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		s.scheduleRetry(run, true)
	}
	return nil
}

// EnqueueRecoverableLonghornLockRetries bridges deployments which happened
// while the old three-attempt policy was active.  The newest failed run is
// examined only when it has no newer pending/running/succeeded sibling, so a
// retry is created once and then becomes visible to the normal due scanner.
func (s Scheduler) EnqueueRecoverableLonghornLockRetries() {
	legacy, ok := s.Store.(legacyRetryStore)
	if !ok {
		return
	}
	policies, err := legacy.ListBackupPolicies(storecontract.BackupPolicyFilter{PlatformAdmin: true, Limit: 500})
	if err != nil {
		if s.Log != nil {
			s.Log.Printf("backup scheduler list backup policies for Longhorn lock recovery failed: %v", err)
		}
		return
	}
	for _, policy := range policies {
		if !policy.Enabled || policy.Status != model.BackupPolicyStatusActive || policy.Engine != model.BackupEngineLonghornSnapshot || policy.LastRunID == "" {
			continue
		}
		run, err := legacy.GetBackupRun(policy.LastRunID, "", true)
		if err != nil {
			continue
		}
		if run.Status != model.BackupRunStatusFailed || run.Trigger == model.BackupRunTriggerManual || run.FinishedAt == nil ||
			!RunHasLonghornLockConflict(run) || run.RetryCount >= backupRunLonghornLockMaxRetries {
			continue
		}
		s.ScheduleRetry(run)
	}
}

func (s Scheduler) RecoverStaleRuns(ctx context.Context) error {
	now := time.Now().UTC()
	runs, err := s.Store.ListExpiredBackupExecutions(ctx, now, LeaseTTL, 500)
	if err != nil {
		if s.Log != nil {
			s.Log.Printf("backup scheduler list stale runs for recovery failed: %v", err)
		}
		return err
	}
	for _, run := range runs {
		updated, err := s.Store.RecoverStaleBackupRun(run, now, LeaseTTL)
		if errors.Is(err, storecontract.ErrConflict) {
			continue
		}
		if err != nil {
			if s.Log != nil {
				s.Log.Printf("backup scheduler recover stale run=%s failed: %v", run.ID, err)
			}
			continue
		}
		if s.Log != nil {
			s.Log.Printf("backup scheduler recovered stale run=%s target=%s retry_count=%d", updated.ID, updated.Target.Type, updated.RetryCount)
		}
		s.ScheduleRetry(updated)
	}
	return nil
}

func (s Scheduler) enqueueDueBackupRetries(ctx context.Context) error {
	now := time.Now().UTC()
	runs, err := s.Store.ListDueBackupRetryRuns(now, 100)
	if err != nil {
		if s.Log != nil {
			s.Log.Printf("backup scheduler list pending retries failed: %v", err)
		}
		return err
	}
	for _, run := range runs {
		go s.Execute(ctx, run.ID)
	}
	return nil
}

func (s Scheduler) EnqueuePendingOrdinaryRuns(ctx context.Context) error {
	ids, err := s.Store.ListUnclaimedBackupExecutionIDs(ctx, time.Now().UTC(), backupPendingScanLimit)
	if err != nil {
		if s.Log != nil && ctx.Err() == nil {
			s.Log.Print("backup scheduler could not discover pending ordinary backups")
		}
		return err
	}
	for _, id := range ids {
		go s.Execute(ctx, id)
	}
	return nil
}

func (s Scheduler) EnqueuePendingCoordinatedRuns(ctx context.Context) error {
	runs, err := s.Store.ListPendingCoordinatedBackupRuns(time.Now().UTC(), 500)
	if err != nil {
		if s.Log != nil {
			s.Log.Printf("backup scheduler list pending coordinated runs failed: %v", err)
		}
		return err
	}
	for _, run := range runs {
		// Resume the durable run, not a replacement. Execution still acquires
		// the coordination Lease and atomically claims the run before effects.
		go s.Execute(ctx, run.ID)
	}
	return nil
}

func (s Scheduler) ScheduleRetry(run model.BackupRun) {
	s.scheduleRetry(run, false)
}

func (s *Scheduler) scheduleRetry(run model.BackupRun, fromScan bool) {
	// NextRetryAt is the durable wake-up contract. The scheduler's bounded
	// due-run scan is the sole executor after this record is created; do not
	// create one timer goroutine per failed run.
	if run.PolicyID == "" || run.RetryCount >= RetryLimit(run) || run.Trigger == model.BackupRunTriggerManual {
		return
	}
	delay := RetryDelay(run, run.RetryCount+1)
	nextRetryAt := time.Now().UTC().Add(delay)
	if run.FinishedAt != nil {
		nextRetryAt = run.FinishedAt.UTC().Add(delay)
	}
	candidate := model.BackupRun{
		PolicyID:        run.PolicyID,
		TenantID:        run.TenantID,
		ProjectID:       run.ProjectID,
		AppID:           run.AppID,
		Target:          run.Target,
		BackendID:       run.BackendID,
		Trigger:         model.BackupRunTriggerRetry,
		Version:         run.Version,
		Status:          model.BackupRunStatusPending,
		Attempt:         run.Attempt + 1,
		RetryCount:      run.RetryCount + 1,
		RequestedByType: "system",
		RequestedByID:   "backup-retry",
		NextRetryAt:     &nextRetryAt,
	}
	if fromScan {
		var ok bool
		candidate, ok = s.bindDue("retry/"+run.ID, run.UpdatedAt, candidate, time.Now().UTC())
		if !ok {
			return
		}
	} else {
		var err error
		candidate, err = s.RebindTarget(candidate)
		if err != nil {
			if s.Log != nil {
				s.Log.Printf("backup retry blocked run=%s reason=target_lookup_failed", run.ID)
			}
			return
		}
	}
	if _, err := s.Store.CreateBackupRetryRun(candidate, run.ID); err != nil && s.Log != nil && !errors.Is(err, storecontract.ErrConflict) {
		s.Log.Printf("backup retry enqueue for run %s failed: %v", run.ID, err)
	}
}

func RetryLimit(run model.BackupRun) int {
	if RunHasLonghornLockConflict(run) {
		return backupRunLonghornLockMaxRetries
	}
	return backupRunMaxRetries
}

func RetryDelay(run model.BackupRun, retryCount int) time.Duration {
	if RunHasLonghornLockConflict(run) && retryCount > 3 {
		return backupRunLonghornLockRetryDelay
	}
	return backupRetryDelay(retryCount)
}

func backupRetryDelay(retryCount int) time.Duration {
	switch {
	case retryCount <= 1:
		return 5 * time.Minute
	case retryCount == 2:
		return 15 * time.Minute
	default:
		return 30 * time.Minute
	}
}

// Longhorn returns this class of failure when a remote backup-store cleanup
// holds the repository deletion lock.  It is safe to retry the Backup CR
// creation after the cleanup finishes; it is not evidence that the database
// or the remote backup target is corrupt.
func IsLonghornLockConflict(message string) bool {
	value := strings.ToLower(strings.TrimSpace(message))
	return strings.Contains(value, "failed to acquire lock") && strings.Contains(value, "backup create/restore")
}

func RunHasLonghornLockConflict(run model.BackupRun) bool {
	return model.NormalizeBackupTarget(run.Target).Engine == model.BackupEngineLonghornSnapshot && IsLonghornLockConflict(run.ErrorMessage)
}
