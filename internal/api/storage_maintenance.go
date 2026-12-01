package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/storagemaintenance"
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
	runner := storagemaintenance.Runner{
		Store:                  s.store,
		Workspaces:             s.store,
		WithExecution:          s.store.WithAPIStorageMaintenance,
		RunJob:                 s.runStorageMaintenance,
		RunWorkspaceRetirement: s.runWorkspaceRetirement,
	}
	if err := runner.Sweep(ctx); err != nil && s.log != nil && !errors.Is(err, context.Canceled) {
		s.log.Printf("storage maintenance: %v", err)
	}
}

func (s *Server) runStorageMaintenance(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
	executor := storagemaintenance.Executor{
		Store:                 s.store,
		ReconcileLonghorn:     s.reconcileCompletedLonghornBackups,
		BackupArtifactGCGrace: backupArtifactGCGrace,
	}
	if s.embeddedBackupExecution {
		executor.EmbeddedBackupCleanup = s.sweepEmbeddedBackupCleanup
	}
	return executor.Run(ctx, job)
}
