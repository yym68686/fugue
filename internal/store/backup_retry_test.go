package store

import (
	"errors"
	"regexp"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBackupRetryCreationFencesConcurrentAndStaleWorkers(t *testing.T) {
	s := newStoreTestDatabase(t, "")
	backend, err := s.CreateBackupBackend(model.BackupBackend{Name: "backup-store", Provider: model.DataBackendProviderCloudflareR2, Bucket: "backup-bucket"})
	mustNoErr(t, err)
	policy, err := s.UpsertBackupPolicy(model.BackupPolicy{Name: "database", Target: model.BackupTarget{Type: model.BackupTargetControlPlaneDatabase}, BackendID: backend.ID, Enabled: true, Status: model.BackupPolicyStatusActive})
	mustNoErr(t, err)
	failed, err := s.CreateBackupRun(model.BackupRun{PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID, Trigger: model.BackupRunTriggerRetry, Status: model.BackupRunStatusFailed})
	mustNoErr(t, err)
	due := time.Now().UTC()
	retry := model.BackupRun{PolicyID: policy.ID, Target: policy.Target, BackendID: backend.ID, Trigger: model.BackupRunTriggerRetry, Status: model.BackupRunStatusPending, NextRetryAt: &due}
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() { defer wg.Done(); _, err := s.CreateBackupRetryRun(retry, failed.ID); results <- err }()
	}
	wg.Wait()
	close(results)
	success, conflict := 0, 0
	for err := range results {
		switch {
		case err == nil:
			success++
		case errors.Is(err, ErrConflict):
			conflict++
		default:
			t.Fatal(err)
		}
	}
	testkit.Requiref(t, !(success != 1 || conflict != 1), "concurrent retry results: success=%d conflict=%d", success, conflict)
	runs, err := s.ListBackupRuns(BackupRunFilter{PolicyID: policy.ID, Status: model.BackupRunStatusPending, PlatformAdmin: true})
	testkit.Requiref(t, !(err != nil || len(runs) != 1), "pending retry inventory: %v %+v", err, runs)
	succeeded := model.BackupRunStatusSucceeded
	if _, err := s.UpdateBackupRun(runs[0].ID, BackupRunUpdate{Status: &succeeded}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.CreateBackupRetryRun(retry, failed.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("stale worker retried after newer success: %v", err)
	}
}

func TestPGBackupRetryRejectsSupersededFailureUnderPolicyLock(t *testing.T) {
	s, mock := newBackupSchedulePGTestStore(t)
	policy := backupScheduleTestPolicy("database-policy")
	policy.LastRunID = "newer-success"
	query := regexp.QuoteMeta(backupPolicySelectSQL() + ` WHERE id = $1 FOR UPDATE`)
	mock.ExpectBegin()
	expectAPIBackupExecutionOwner(mock)
	mock.ExpectQuery(query).WithArgs(policy.ID).WillReturnRows(backupSchedulePolicyRows(policy))
	mock.ExpectRollback()
	due := time.Now().UTC()
	_, err := s.CreateBackupRetryRun(model.BackupRun{PolicyID: policy.ID, Target: policy.Target, Trigger: model.BackupRunTriggerRetry, Status: model.BackupRunStatusPending, NextRetryAt: &due}, "old-failure")
	testkit.Requiref(t, errors.Is(err, ErrConflict), "expected superseded retry conflict, got %v", err)
	assertBackupSchedulePGExpectations(t, mock)
}
