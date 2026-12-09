package storagemaintenance

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/store/contract"
	"fugue/internal/testkit"
)

func TestRunnerLimitsClaimsAndSchedulesToOwnedJobs(t *testing.T) {
	discoveryErr := errors.New("workspace inventory unavailable")
	for _, tc := range []struct {
		name          string
		includeBackup bool
		workspace     bool
		scheduled     []string
		completed     []string
		wantErr       error
	}{
		{"backup worker", true, false, []string{"retention", "longhorn-reconcile"}, []string{"backup-cleanup", "retention", "longhorn-reconcile"}, nil},
		{"API after backup handoff", false, true, []string{"transfer-expiry"}, []string{"data-gc", "transfer-expiry"}, discoveryErr},
		{"API before backup handoff", true, true, []string{"retention", "longhorn-reconcile", "transfer-expiry"}, []string{"backup-cleanup", "data-gc", "retention", "longhorn-reconcile", "transfer-expiry"}, discoveryErr},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &laneFixture{jobs: map[string]model.StorageMaintenanceJob{
				"backup-cleanup": {ID: "backup-cleanup", Kind: "backup-cleanup", Status: "queued"},
				"data-gc":        {ID: "data-gc", Kind: "data-gc", Status: "queued"},
			}}
			var completed []string
			runner := Runner{
				Store: db,
				WithExecution: func(_ context.Context, run func(bool) error) error {
					return run(tc.includeBackup)
				},
				RunJob: func(_ context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
					completed = append(completed, job.Kind)
					return nil, nil
				},
			}
			if tc.workspace {
				runner.Workspaces = failedWorkspaceDiscovery{err: discoveryErr}
			}
			err := runner.Sweep(t.Context())
			testkit.Requiref(t, !(!errors.Is(err, tc.wantErr) || !slices.Equal(db.scheduled, tc.scheduled) || !slices.Equal(completed, tc.completed)), "scheduled=%v completed=%v err=%v", db.scheduled, completed, err)
			for kind, job := range db.jobs {
				if slices.Contains(tc.completed, kind) {
					testkit.Checkf(t, !(job.Status != "succeeded" || job.Attempts != 1 || job.RetryAt != nil), "owned job was not completed: %+v", job)
				} else if job.Status != "queued" || job.Attempts != 0 {
					t.Errorf("unowned job was modified: %+v", job)
				}
			}
		})
	}
}

type laneFixture struct {
	jobs      map[string]model.StorageMaintenanceJob
	scheduled []string
}

func (f *laneFixture) ListStorageMaintenanceJobs() ([]model.StorageMaintenanceJob, error) {
	return []model.StorageMaintenanceJob{f.jobs["backup-cleanup"], f.jobs["data-gc"]}, nil
}

func (f *laneFixture) CreateStorageMaintenanceJob(job model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error) {
	job.ID, job.Status = job.Kind, "queued"
	f.scheduled = append(f.scheduled, job.Kind)
	f.jobs[job.ID] = job
	return job, nil
}

func (f *laneFixture) GetStorageMaintenanceJob(id string) (model.StorageMaintenanceJob, error) {
	return f.jobs[id], nil
}

func (f *laneFixture) SaveStorageMaintenanceJob(job model.StorageMaintenanceJob, _ time.Time) error {
	f.jobs[job.ID] = job
	return nil
}

type failedWorkspaceDiscovery struct {
	WorkspaceStore
	err error
}

func (f failedWorkspaceDiscovery) ListDataWorkspaces(string, string, bool) ([]model.DataWorkspace, error) {
	return nil, f.err
}

func TestReplacementRespectsLeaseAndResumesDurableJob(t *testing.T) {
	now := time.Now().UTC()
	deadline := now.Add(time.Hour)
	db := &queueFixture{job: model.StorageMaintenanceJob{ID: "test-job", Kind: "backup-cleanup", Status: "running", Attempts: 1, UpdatedAt: now, RetryAt: &deadline}}
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	var runs atomic.Int32
	runner := func() Runner {
		return Runner{Store: db, WithExecution: db.withExecution, RunJob: func(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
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

func (f *queueFixture) withExecution(_ context.Context, fn func(bool) error) error {
	if !f.mu.TryLock() {
		return nil
	}
	defer f.mu.Unlock()
	return fn(true)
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
