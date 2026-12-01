package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"time"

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
	runner := storagemaintenance.Runner{
		Store:                  s.store,
		WithExecution:          s.store.WithAPIStorageMaintenance,
		RunJob:                 s.runStorageMaintenance,
		RunWorkspaceRetirement: s.runWorkspaceRetirement,
	}
	if err := runner.Sweep(ctx); err != nil && s.log != nil && !errors.Is(err, context.Canceled) {
		s.log.Printf("storage maintenance: %v", err)
	}
}

func (s *Server) runStorageMaintenance(ctx context.Context, job model.StorageMaintenanceJob) (map[string]any, error) {
	switch job.Kind {
	case "retention":
		if !job.Execute {
			return s.previewBackupRetention(job.ScopeID)
		}
		if job.ScopeID != "" {
			return map[string]any{"policy_id": job.ScopeID}, s.store.ReconcileBackupRetention(job.ScopeID)
		}
		return map[string]any{"enabled_policies_only": true}, s.store.ReconcileEnabledBackupRetention()
	case "longhorn-reconcile":
		return s.reconcileCompletedLonghornBackups(ctx, job.Execute)
	case "backup-cleanup":
		// The backup worker sweeps eligible artifacts, including during an API
		// rollout. Keep the existing job report and retry while it drains them.
		if job.Execute && s.embeddedBackupExecution {
			s.sweepEmbeddedBackupCleanup(ctx)
		}
		candidates, err := s.store.ListBackupArtifactCleanupCandidates(store.BackupArtifactCleanupFilter{Before: time.Now().UTC().Add(-backupArtifactGCGrace), Limit: 501})
		if err == nil && job.Execute && len(candidates) > 0 {
			err = errLonghornCleanupPending
		}
		return map[string]any{"remaining_candidates": len(candidates), "truncated": len(candidates) == 501, "physical_reclamation": "engine-owned; inspect artifact receipts and repository measurements"}, err
	case "data-gc":
		if strings.HasPrefix(job.ScopeID, storagemaintenance.RetiredBackendScopePrefix) {
			b, err := s.store.GetDataBackend(strings.TrimPrefix(job.ScopeID, storagemaintenance.RetiredBackendScopePrefix), "", true)
			if errors.Is(err, store.ErrNotFound) {
				return map[string]any{"backend_removed": true}, nil
			}
			if err != nil {
				return nil, err
			}
			gc, err := storagemaintenance.SweepDataNamespaceGC(ctx, s.store, model.DataWorkspace{StorageBackendID: b.ID, TenantID: b.TenantID}, 7, !job.Execute)
			return map[string]any{"gc": gc, "retirement_namespace": true}, err
		}
		w, err := s.store.GetDataWorkspace(job.ScopeID, "", true)
		if err != nil {
			return nil, err
		}
		gc, err := storagemaintenance.SweepDataNamespaceGC(ctx, s.store, w, 7, !job.Execute)
		return map[string]any{"gc": gc}, err
	case "transfer-expiry":
		return storagemaintenance.RetireIdleDataTransfers(ctx, s.store, job.Execute)
	}
	return nil, store.ErrInvalidInput
}

func (s *Server) previewBackupRetention(scope string) (map[string]any, error) {
	policies, err := s.store.ListBackupPolicies(store.BackupPolicyFilter{PlatformAdmin: true, IncludeDisabled: scope != "", Limit: 10001})
	if err != nil {
		return nil, err
	}
	result := []map[string]any{}
	for _, p := range policies {
		if scope != "" && p.ID != scope {
			continue
		}
		candidates, e := s.store.PreviewBackupRetention(p.ID)
		if e != nil {
			return nil, e
		}
		result = append(result, map[string]any{"policy_id": p.ID, "enabled": p.Enabled, "retention": p.Retention, "retain_count": p.RetainCount, "candidate_artifact_ids": candidates})
	}
	return map[string]any{"policies": result, "preview": true, "protected_and_restoring": "excluded", "manual_history": "kept until explicit retirement"}, nil
}
