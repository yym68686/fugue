package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"fugue/internal/backupworker"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/storagemaintenance"
	"fugue/internal/store"
)

func (s *Server) handleListStorageMaintenanceJobs(w http.ResponseWriter, r *http.Request) {
	if !mustPrincipal(r).IsPlatformAdmin() {
		httpx.WriteError(w, 403, "platform administrator required")
		return
	}
	jobs, err := s.store.ListStorageMaintenanceJobs()
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, map[string]any{"jobs": jobs})
}
func (s *Server) handleGetStorageMaintenanceJob(w http.ResponseWriter, r *http.Request) {
	if !mustPrincipal(r).IsPlatformAdmin() {
		httpx.WriteError(w, 403, "platform administrator required")
		return
	}
	job, err := s.store.GetStorageMaintenanceJob(r.PathValue("job_id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, job)
}
func (s *Server) handleCreateStorageMaintenanceJob(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if !p.IsPlatformAdmin() {
		httpx.WriteError(w, 403, "platform administrator required")
		return
	}
	var req struct {
		Kind    string `json:"kind"`
		ScopeID string `json:"scope_id"`
		Execute bool   `json:"execute"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, 400, err.Error())
		return
	}
	switch req.Kind {
	case "retention":
		if req.ScopeID != "" {
			if _, err := s.store.GetBackupPolicy(req.ScopeID, "", true); err != nil {
				s.writeStoreError(w, err)
				return
			}
		}
	case "longhorn-reconcile", "backup-cleanup", "transfer-expiry":
		if req.ScopeID != "" {
			httpx.WriteError(w, 400, "this job kind has no scope")
			return
		}
	case "data-gc":
		if _, err := s.store.GetDataWorkspace(req.ScopeID, "", true); err != nil {
			s.writeStoreError(w, err)
			return
		}
	default:
		httpx.WriteError(w, 400, "unknown maintenance kind")
		return
	}
	job, err := s.store.CreateStorageMaintenanceJob(model.StorageMaintenanceJob{Kind: req.Kind, ScopeID: req.ScopeID, Execute: req.Execute})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	s.appendAudit(p, "storage.maintenance.create", "storage_job", job.ID, "", map[string]string{"kind": req.Kind, "scope_id": req.ScopeID, "execute": fmt.Sprint(req.Execute)})
	httpx.WriteJSON(w, 202, job)
}

func (s *Server) StartBackgroundStorageMaintenance(ctx context.Context) {
	ticker := time.NewTicker(time.Minute)
	defer ticker.Stop()
	for ctx.Err() == nil {
		s.sweepStorageMaintenance(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Server) sweepStorageMaintenance(ctx context.Context) {
	pass, cancel := context.WithTimeout(ctx, 4*time.Minute)
	defer cancel()
	withQueue := s.store.WithAPIStorageMaintenance
	if s.externalBackupMaintenance {
		withQueue = s.store.WithAPIWorkspaceMaintenance
	}
	err := withQueue(pass, func(queue store.APIStorageMaintenanceQueue, includeBackup bool) error {
		runJob := (storagemaintenance.WorkspaceExecutor{Store: queue}).Run
		if includeBackup {
			runJob = s.storageMaintenanceExecutor(queue).Run
		}
		runner := storagemaintenance.Runner{
			Store:         queue,
			Workspaces:    s.store,
			WithExecution: func(_ context.Context, run func(bool) error) error { return run(includeBackup) },
			RunJob:        runJob,
			RunWorkspaceRetirement: func(ctx context.Context, job *model.StorageMaintenanceJob) (map[string]any, error) {
				return storagemaintenance.RunWorkspaceRetirement(ctx, queue, job)
			},
		}
		return runner.Sweep(pass)
	})
	if err != nil && s.log != nil && !errors.Is(err, context.Canceled) {
		s.log.Printf("storage maintenance: %v", err)
	}
}

func (s *Server) storageMaintenanceExecutor(db interface {
	storagemaintenance.ExecutionStore
	backupworker.LonghornRecoveryStore
}) storagemaintenance.Executor {
	executor := storagemaintenance.Executor{
		Store:                 db,
		ReconcileLonghorn:     s.longhornRecovery(db).Reconcile,
		BackupArtifactGCGrace: backupArtifactGCGrace,
	}
	if s.embeddedBackupExecution {
		executor.EmbeddedBackupCleanup = s.sweepEmbeddedBackupCleanup
	}
	return executor
}
