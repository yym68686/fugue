package storagemaintenance

import (
	"context"
	"errors"
	"time"

	"fugue/internal/model"
	"fugue/internal/objectstorage"
	"fugue/internal/store/contract"
)

const RetiredBackendScopePrefix = "retired-backend:"

var (
	ErrWorkspaceRetirementPending = errors.New("workspace retirement is waiting for lifecycle cleanup or reclamation")
	ErrLonghornCleanupPending     = errors.New("Longhorn remote backup deletion is pending; awaiting engine finalizer")
)

type JobStore interface {
	ListStorageMaintenanceJobs() ([]model.StorageMaintenanceJob, error)
	CreateStorageMaintenanceJob(model.StorageMaintenanceJob) (model.StorageMaintenanceJob, error)
	GetStorageMaintenanceJob(string) (model.StorageMaintenanceJob, error)
	SaveStorageMaintenanceJob(model.StorageMaintenanceJob, time.Time) error
}

type WorkspaceStore interface {
	ListDataWorkspaces(string, string, bool) ([]model.DataWorkspace, error)
	GetDataBackend(string, string, bool) (model.DataBackend, error)
}

type Runner struct {
	Store                  JobStore
	Workspaces             WorkspaceStore
	WithExecution          func(context.Context, func(includeBackup bool) error) error
	RunJob                 func(context.Context, model.StorageMaintenanceJob) (map[string]any, error)
	RunWorkspaceRetirement func(context.Context, *model.StorageMaintenanceJob) (map[string]any, error)
}

// IsBackupJob identifies the queue entries whose executor needs backup access
// and does not need to open workspace blob storage.
func IsBackupJob(kind string) bool {
	switch kind {
	case "retention", "longhorn-reconcile", "backup-cleanup":
		return true
	default:
		return false
	}
}

// Each pass is bounded and serialized across replicas. Running jobs survive a
// restart; retry_at is a worker lease and is separate from progress evidence.
func (r Runner) Sweep(parent context.Context) error {
	ctx, cancel := context.WithTimeout(parent, 4*time.Minute)
	defer cancel()
	return r.WithExecution(ctx, func(includeBackup bool) error {
		jobs, err := r.Store.ListStorageMaintenanceJobs()
		if err != nil {
			return err
		}
		now := time.Now().UTC()
		var periodic []string
		if includeBackup {
			periodic = append(periodic, "retention", "longhorn-reconcile")
		}
		if r.Workspaces != nil {
			periodic = append(periodic, "transfer-expiry")
		}
		for _, kind := range periodic {
			recent := false
			for _, j := range jobs {
				if j.Kind == kind && j.ScopeID == "" && (j.Execute && now.Sub(j.CreatedAt) < 15*time.Minute || j.Status == "queued" || j.Status == "running" || j.Status == "retrying") {
					recent = true
					break
				}
			}
			if !recent {
				j, e := r.Store.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: kind, Execute: true})
				if e != nil {
					return e
				}
				jobs = append(jobs, j)
			}
		}
		var discoveryErr error
		if r.Workspaces != nil {
			jobs, discoveryErr = r.scheduleWorkspaceGC(jobs, now)
		}
		return errors.Join(discoveryErr, r.runDueJobs(ctx, jobs, now, includeBackup))
	})
}

func (r Runner) scheduleWorkspaceGC(jobs []model.StorageMaintenanceJob, now time.Time) ([]model.StorageMaintenanceJob, error) {
	workspaces, e := r.Workspaces.ListDataWorkspaces("", "", true)
	if e != nil {
		return jobs, e
	}
	// Retirement tasks outlive metadata. Keep their physical namespaces
	// scheduled even when the final workspace in a backend has disappeared.
	backendSeen := map[string]bool{}
	for _, j := range jobs {
		if j.Kind == "workspace-retire" && j.WorkspaceRetirement != nil {
			for _, id := range j.WorkspaceRetirement.BackendIDs {
				if backendSeen[id] {
					continue
				}
				backendSeen[id] = true
				b, err := r.Workspaces.GetDataBackend(id, "", true)
				if errors.Is(err, contract.ErrNotFound) {
					continue
				}
				if err != nil {
					return jobs, err
				}
				workspaces = append(workspaces, model.DataWorkspace{ID: RetiredBackendScopePrefix + b.ID, TenantID: b.TenantID, StorageBackendID: b.ID})
			}
		}
	}
	namespaces := map[string]bool{}
	workspaceNamespaces := map[string]string{}
	for _, w := range workspaces {
		b, e := r.Workspaces.GetDataBackend(w.StorageBackendID, "", true)
		if e != nil {
			return jobs, e
		}
		workspaceNamespaces[w.ID] = objectstorage.PhysicalBucket(b) + "/" + b.Prefix
	}
	for _, w := range workspaces {
		key := workspaceNamespaces[w.ID]
		if namespaces[key] {
			continue
		}
		namespaces[key] = true
		recent := false
		for _, j := range jobs {
			if j.Kind == "data-gc" && workspaceNamespaces[j.ScopeID] == key && (j.Execute && now.Sub(j.CreatedAt) < 24*time.Hour || j.Status == "queued" || j.Status == "running" || j.Status == "retrying") {
				recent = true
				break
			}
		}
		if !recent {
			j, e := r.Store.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: "data-gc", ScopeID: w.ID, Execute: true})
			if e != nil {
				return jobs, e
			}
			jobs = append(jobs, j)
		}
	}
	return jobs, nil
}

func (r Runner) runDueJobs(ctx context.Context, jobs []model.StorageMaintenanceJob, now time.Time, includeBackup bool) error {
	for _, job := range jobs {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if job.Status != "queued" && job.Status != "running" && job.Status != "retrying" {
			continue
		}
		backupJob := IsBackupJob(job.Kind)
		if (backupJob && !includeBackup) || (!backupJob && r.Workspaces == nil) {
			continue
		}
		if job.RetryAt != nil && job.RetryAt.After(now) {
			continue
		}
		job.Status = "running"
		job.Attempts++
		lease := time.Now().UTC().Add(5 * time.Minute)
		job.RetryAt = &lease
		if err := r.Store.SaveStorageMaintenanceJob(job, job.UpdatedAt); err != nil {
			return err
		}
		job, err := r.Store.GetStorageMaintenanceJob(job.ID)
		if err != nil {
			return err
		}
		var result map[string]any
		var runErr error
		if job.Kind == "workspace-retire" {
			result, runErr = r.RunWorkspaceRetirement(ctx, &job)
		} else {
			result, runErr = r.RunJob(ctx, job)
		}
		job.Result = result
		job.Error = ""
		job.RetryAt = nil
		job.Status = "succeeded"
		if runErr != nil {
			job.Error = runErr.Error()
			job.Status = "retrying"
			retry := time.Now().UTC().Add(time.Duration(min(job.Attempts, 5)) * time.Minute)
			job.RetryAt = &retry
			if errors.Is(runErr, ErrWorkspaceRetirementPending) {
				job.Error = ""
				job.Attempts--
				if ret := job.WorkspaceRetirement; ret != nil && ret.ReclaimAfter != nil && ret.ReclaimAfter.After(retry) {
					job.RetryAt = ret.ReclaimAfter
				}
			}
			if job.Attempts >= 5 && !errors.Is(runErr, ErrLonghornCleanupPending) && !errors.Is(runErr, ErrWorkspaceRetirementPending) {
				job.Status = "failed"
				job.RetryAt = nil
			}
		}
		if err := r.Store.SaveStorageMaintenanceJob(job, job.UpdatedAt); err != nil {
			return err
		}
	}
	return nil
}
