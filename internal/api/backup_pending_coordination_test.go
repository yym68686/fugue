package api

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/testkit"
)

func startBackupQueueForWaitingRequest(t *testing.T, server *Server) {
	t.Helper()
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan struct{})
	t.Cleanup(func() { stop(); <-done })
	queue := server.backupScheduler()
	go func() {
		defer close(done)
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if err := queue.EnqueuePendingOrdinaryRuns(ctx); err != nil && ctx.Err() == nil {
					t.Errorf("scan ordinary backup queue: %v", err)
				}
				if err := queue.EnqueuePendingCoordinatedRuns(ctx); err != nil && ctx.Err() == nil {
					t.Errorf("scan coordinated backup queue: %v", err)
				}
			}
		}
	}()
}

func newPendingLonghornBackup(t *testing.T, trigger string) (*store.Store, model.BackupRun) {
	t.Helper()
	fixture := newBackupAuthorizationFixture(t)
	app := fixture.victimApp
	target := model.BackupTarget{
		Type: model.BackupTargetAppDatabase, Engine: model.BackupEngineLonghornSnapshot,
		TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID,
	}
	policy, err := fixture.stateStore.UpsertBackupPolicy(model.BackupPolicy{
		Name: "snapshot-policy", TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID,
		Target: target, BackendID: fixture.victimBackend.ID, Enabled: true, Schedule: "0 3 * * *",
	})
	mustNoErr(t, err)
	due := time.Now().UTC().Add(-time.Minute)
	policy.NextRunAt = &due
	if _, err := fixture.stateStore.UpsertBackupPolicy(policy); err != nil {
		t.Fatal(err)
	}
	run, err := fixture.stateStore.CreateBackupRun(model.BackupRun{
		PolicyID: policy.ID, Target: target, BackendID: fixture.victimBackend.ID,
		TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, Trigger: trigger,
	})
	mustNoErr(t, err)
	return fixture.stateStore, run
}

func waitPendingBackupStatus(t *testing.T, stateStore *store.Store, id, status string) model.BackupRun {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		run, err := stateStore.GetBackupRun(id, "", true)
		mustNoErr(t, err)
		if run.Status == status {
			return run
		}
		testkit.Requiref(t, !time.Now().After(deadline), "backup did not reach %s: %+v", status, run)
		time.Sleep(10 * time.Millisecond)
	}
}

func TestPendingLonghornBackupResumesSameRunAfterCoordinationContention(t *testing.T) {
	for _, trigger := range []string{model.BackupRunTriggerScheduled, model.BackupRunTriggerManual} {
		t.Run(trigger, func(t *testing.T) {
			stateStore, run := newPendingLonghornBackup(t, trigger)
			backend := &testControlPlaneBackupCoordinationBackend{blocked: true}
			first := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
			configureTestControlPlaneBackupCoordination(first, backend)
			var calls atomic.Int32
			runner := func(_ context.Context, claimed model.BackupRun) ([]model.BackupArtifact, error) {
				calls.Add(1)
				testkit.Checkf(t, !(claimed.ID != run.ID || claimed.Status != model.BackupRunStatusRunning || claimed.LeaseOwner == ""), "resumed a different or unclaimed run: %+v", claimed)
				return nil, nil
			}
			first.backupRunner = runner
			first.executeBackupRun(context.Background(), run.ID)
			pending, err := stateStore.GetBackupRun(run.ID, "", true)
			testkit.Requiref(t, !(err != nil || pending.Status != model.BackupRunStatusPending || pending.StartedAt != nil || pending.LeaseOwner != "" || calls.Load() != 0), "contended backup must stay pending without side effects: %+v %v", pending, err)
			// A task older than the stale-worker deadline must not be failed or
			// replaced while it is still waiting to acquire coordination.
			old := time.Now().UTC().Add(-24 * time.Hour)
			if _, err := stateStore.UpdateBackupRun(run.ID, store.BackupRunUpdate{HeartbeatAt: timePtrPtr(&old)}); err != nil {
				t.Fatal(err)
			}
			first.backupScheduler().RecoverStaleRuns(context.Background())
			pending, err = stateStore.GetBackupRun(run.ID, "", true)
			testkit.Requiref(t, !(err != nil || pending.Status != model.BackupRunStatusPending || pending.Attempt != run.Attempt), "waiting task was incorrectly recovered as a lost worker: %+v %v", pending, err)

			// Simulate a restart/second API replica. Normal scheduler ticks must
			// resume the original durable task, with the same fencing and claim.
			second := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
			configureTestControlPlaneBackupCoordination(second, backend)
			second.backupRunner = runner
			backend.setBlocked(false)
			first.backupScheduler().Scan(context.Background())
			second.backupScheduler().Scan(context.Background())
			finished := waitPendingBackupStatus(t, stateStore, run.ID, model.BackupRunStatusSucceeded)
			if calls.Load() != 1 || finished.Attempt != run.Attempt || finished.RetryCount != 0 {
				t.Fatalf("duplicate execution or invented retry: calls=%d run=%+v", calls.Load(), finished)
			}
			runs, err := stateStore.ListBackupRuns(store.BackupRunFilter{PolicyID: run.PolicyID, PlatformAdmin: true})
			testkit.Requiref(t, !(err != nil || len(runs) != 1 || runs[0].ID != run.ID), "scheduler replaced the pending run: %+v %v", runs, err)
		})
	}
}

func TestPendingLonghornBackupScannerHonorsDisabledPolicy(t *testing.T) {
	stateStore, run := newPendingLonghornBackup(t, model.BackupRunTriggerScheduled)
	if _, err := stateStore.SetBackupPolicyEnabled(run.PolicyID, "", true, false, "maintenance"); err != nil {
		t.Fatal(err)
	}
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	configureTestControlPlaneBackupCoordination(server, nil)
	var calls atomic.Int32
	server.backupRunner = func(context.Context, model.BackupRun) ([]model.BackupArtifact, error) {
		calls.Add(1)
		return nil, nil
	}
	server.backupScheduler().EnqueuePendingCoordinatedRuns(context.Background())
	finished := waitPendingBackupStatus(t, stateStore, run.ID, model.BackupRunStatusFailed)
	if calls.Load() != 0 || finished.ErrorCode != "backup_policy_disabled" {
		t.Fatalf("scanner bypassed disabled policy: calls=%d run=%+v", calls.Load(), finished)
	}
}

func TestPendingLonghornBackupScannerResumesRecoveredScheduledWorker(t *testing.T) {
	stateStore, run := newPendingLonghornBackup(t, model.BackupRunTriggerScheduled)
	now := time.Now().UTC()
	if _, err := stateStore.ClaimBackupRun(run.ID, "lost-worker", now.Add(-time.Hour), time.Minute); err != nil {
		t.Fatal(err)
	}
	server := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	configureTestControlPlaneBackupCoordination(server, nil)
	server.backupScheduler().RecoverStaleRuns(context.Background())
	recovered, err := stateStore.GetBackupRun(run.ID, "", true)
	testkit.Requiref(t, !(err != nil || recovered.Status != model.BackupRunStatusPending || recovered.StartedAt == nil || recovered.NextRetryAt == nil), "Longhorn worker not requeued for observation: %+v %v", recovered, err)
	server.backupRunner = func(_ context.Context, observed model.BackupRun) ([]model.BackupArtifact, error) {
		testkit.Checkf(t, observed.ID == run.ID, "must observe the existing run's Longhorn objects: %+v", observed)
		return nil, nil
	}
	server.backupScheduler().EnqueuePendingCoordinatedRuns(context.Background())
	waitPendingBackupStatus(t, stateStore, run.ID, model.BackupRunStatusSucceeded)
}

func TestAcceptedOrdinaryBackupResumesWithoutRepeatingEffects(t *testing.T) {
	fixture := newBackupAuthorizationFixture(t)
	stateStore := fixture.stateStore
	app := fixture.victimApp
	run, err := stateStore.CreateBackupRun(model.BackupRun{
		Target: model.BackupTarget{
			Type: model.BackupTargetAppDatabase, TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID,
		},
		TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID,
		BackendID: fixture.victimBackend.ID, Trigger: model.BackupRunTriggerManual,
	})
	mustNoErr(t, err)
	old := time.Now().UTC().Add(-24 * time.Hour)
	if _, err := stateStore.UpdateBackupRun(run.ID, store.BackupRunUpdate{HeartbeatAt: timePtrPtr(&old)}); err != nil {
		t.Fatal(err)
	}
	first := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	replacement := NewServer(stateStore, auth.New(stateStore, ""), nil, ServerConfig{})
	first.backupScheduler().RecoverStaleRuns(t.Context())
	pending := waitPendingBackupStatus(t, stateStore, run.ID, model.BackupRunStatusPending)
	testkit.Requiref(t, !(pending.StartedAt != nil || pending.Attempt != run.Attempt), "accepted backup was treated as an expired execution: %+v", pending)
	var calls atomic.Int32
	release := make(chan struct{})
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	runner := func(ctx context.Context, claimed model.BackupRun) ([]model.BackupArtifact, error) {
		calls.Add(1)
		testkit.Checkf(t, !(claimed.ID != run.ID || claimed.LeaseOwner == "" || claimed.Status != model.BackupRunStatusRunning), "executor did not claim the original intent: %+v", claimed)
		select {
		case <-release:
			return nil, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	first.backupRunner, replacement.backupRunner = runner, runner
	replacement.backupScheduler().EnqueuePendingOrdinaryRuns(t.Context())
	running := waitPendingBackupStatus(t, stateStore, run.ID, model.BackupRunStatusRunning)
	first.executeBackupRun(t.Context(), run.ID)

	watch, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	observed := make(chan model.BackupRun, 1)
	owner := model.Principal{TenantID: app.TenantID}
	go func() {
		observed <- first.waitForBackup(watch, owner, running)
	}()
	close(release)
	released = true
	final := <-observed
	if final.Status != model.BackupRunStatusSucceeded || final.Attempt != run.Attempt ||
		final.RetryCount != 0 || calls.Load() != 1 {
		t.Fatalf("expected one terminal outcome for the original intent: calls=%d run=%+v", calls.Load(), final)
	}
}
