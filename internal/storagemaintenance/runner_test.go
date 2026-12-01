package storagemaintenance

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

func TestReplacementRespectsLeaseAndResumesDurableJob(t *testing.T) {
	now := time.Now().UTC()
	deadline := now.Add(time.Hour)
	db := &queueFixture{job: model.StorageMaintenanceJob{ID: "test-job", Kind: "backup-cleanup", Status: "running", Attempts: 1, UpdatedAt: now, RetryAt: &deadline}}
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var runs atomic.Int32
	runner := func() Runner {
		return Runner{Store: db, RunJob: func(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
			runs.Add(1)
			if job.ID != "test-job" || job.Status != "running" || job.Attempts != 2 || job.RetryAt == nil || !job.RetryAt.After(time.Now()) {
				return nil, errors.New("replacement did not persist a fresh claim before running")
			}
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			return map[string]any{"recovered": true}, nil
		}}
	}
	if err := runner().Sweep(t.Context()); err != nil || runs.Load() != 0 {
		t.Fatalf("unexpired claim was not respected: runs=%d, err=%v", runs.Load(), err)
	}
	expired := now.Add(-time.Hour)
	db.job.RetryAt = &expired
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- runner().Sweep(ctx) }()
	select {
	case <-entered:
	case err := <-result:
		t.Fatalf("replacement did not enter: %v", err)
	case <-time.After(5 * time.Second):
		t.Fatal("replacement did not take the expired claim")
	}
	if err := runner().Sweep(t.Context()); err != nil || runs.Load() != 1 {
		t.Fatalf("another instance entered the active sweep: runs=%d, err=%v", runs.Load(), err)
	}
	// Let the in-flight attempt finish before inspecting its committed evidence.
	select {
	case release <- struct{}{}:
	case <-time.After(5 * time.Second):
		t.Fatal("replacement did not wait in the job callback")
	}
	select {
	case err := <-result:
		if err != nil || db.job.Status != "succeeded" || db.job.Attempts != 2 || db.job.RetryAt != nil || db.job.Result["recovered"] != true {
			t.Fatalf("completion evidence: job=%+v, err=%v", db.job, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("replacement did not finish")
	}
}

type queueFixture struct {
	mu  sync.Mutex
	job model.StorageMaintenanceJob
}

func (f *queueFixture) WithAdvisoryLock(_ context.Context, name string, fn func() error) (bool, error) {
	if name != "fugue-storage-maintenance-v1" {
		return false, errors.New("changed lock name would not exclude the predecessor")
	}
	if !f.mu.TryLock() {
		return false, nil
	}
	defer f.mu.Unlock()
	return true, fn()
}

func (f *queueFixture) ListStorageMaintenanceJobs() ([]model.StorageMaintenanceJob, error) {
	jobs := []model.StorageMaintenanceJob{f.job}
	for _, kind := range []string{"retention", "longhorn-reconcile", "transfer-expiry"} {
		jobs = append(jobs, model.StorageMaintenanceJob{Kind: kind, Execute: true, Status: "succeeded", CreatedAt: time.Now().UTC()})
	}
	return jobs, nil
}

func (*queueFixture) CreateStorageMaintenanceJob(model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	return model.StorageMaintenanceJob{}, errors.New("unexpected duplicate schedule")
}

func (f *queueFixture) GetStorageMaintenanceJob(id string) (model.StorageMaintenanceJob, error) {
	if id != f.job.ID {
		return model.StorageMaintenanceJob{}, contract.ErrNotFound
	}
	return f.job, nil
}

func (f *queueFixture) SaveStorageMaintenanceJob(job model.StorageMaintenanceJob, observed time.Time) error {
	if job.ID != f.job.ID || !observed.Equal(f.job.UpdatedAt) {
		return errors.New("stale queue claim")
	}
	job.UpdatedAt = f.job.UpdatedAt.Add(time.Microsecond)
	f.job = job
	return nil
}

func (*queueFixture) ListDataWorkspaces(string, string, bool) ([]model.DataWorkspace, error) {
	return nil, nil
}

func (*queueFixture) GetDataBackend(string, string, bool) (model.DataBackend, error) {
	return model.DataBackend{}, contract.ErrNotFound
}
