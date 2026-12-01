package api

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/storagemaintenance"
	"fugue/internal/store"
)

var errWorkspaceRetirementPending = storagemaintenance.ErrWorkspaceRetirementPending

func (s *Server) handleRetireDataWorkspace(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if !p.IsPlatformAdmin() && !p.HasScope("data.delete") {
		httpx.WriteError(w, 403, "missing data.delete scope")
		return
	}
	ws, ok := s.loadAuthorizedDataWorkspaceForRole(w, r, p, model.DataWorkspaceAccessRoleAdmin)
	if !ok {
		return
	}
	var opt model.DataWorkspaceRetirementOptions
	if err := httpx.DecodeJSON(r, &opt); err != nil {
		httpx.WriteError(w, 400, err.Error())
		return
	}
	if opt.Execute {
		if err := storagemaintenance.ValidateWorkspaceRetirement(r.Context(), s.store, ws); err != nil {
			httpx.WriteError(w, 409, err.Error())
			return
		}
		job, err := s.store.BeginDataWorkspaceRetirement(ws, opt, p.ActorType, p.ActorID)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		s.appendAudit(p, "data.workspace.retire", "data_workspace", ws.ID, ws.TenantID, map[string]string{"job_id": job.ID, "cancel_planned_transfers": fmt.Sprint(opt.CancelPlannedTransfers), "revoke_grants": fmt.Sprint(opt.RevokeGrants), "evict_caches": fmt.Sprint(opt.EvictCaches)})
		httpx.WriteJSON(w, 202, job)
		return
	}
	blockers, err := s.store.InspectDataDeletion(ws, nil)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	transfers, err := s.store.ListDataTransferSummaries("", ws.ID, true)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	dependencies := blockers
	blockers = store.DataRetirementBlockers(blockers, transfers, opt)
	snapshots, err := s.store.ListDataSnapshots(ws.ID, false)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	unique, shared, err := storagemaintenance.EstimateWorkspaceRetirement(r.Context(), s.store, ws)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	plan := map[string]any{"workspace_id": ws.ID, "name": ws.Name, "allowed": len(blockers) == 0, "blockers": blockers, "snapshot_count": len(snapshots), "grace_days": 7, "estimated_unique_bytes": unique, "shared_bytes": shared, "estimate_only": true}
	plan["dependencies"] = dependencies
	if job, e := s.store.DataWorkspaceRetirement(ws.ID); e == nil {
		plan["existing_job_id"] = job.ID
	} else if !errors.Is(e, store.ErrNotFound) {
		s.writeStoreError(w, e)
		return
	}
	httpx.WriteJSON(w, 200, plan)
}

func (s *Server) handleGetDataWorkspaceRetirement(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	if !p.IsPlatformAdmin() && !p.HasScope("data.delete") {
		httpx.WriteError(w, 403, "missing data.delete scope")
		return
	}
	j, err := s.store.GetStorageMaintenanceJob(r.PathValue("job_id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if j.Kind != "workspace-retire" || j.WorkspaceRetirement == nil {
		httpx.WriteError(w, 404, "retirement task not found")
		return
	}
	ret := j.WorkspaceRetirement
	if !p.IsPlatformAdmin() {
		ws, e := s.store.GetDataWorkspaceForPrincipal(j.ScopeID, p.TenantID, p.ActorType, p.ActorID, false)
		if e == nil {
			if !s.principalAllowsDataWorkspaceRole(w, p, ws, model.DataWorkspaceAccessRoleAdmin) {
				return
			}
		} else if !errors.Is(e, store.ErrNotFound) || !canInspectRetiredDataWorkspace(p, ret) {
			httpx.WriteError(w, 404, "retirement task not found")
			return
		}
	}
	httpx.WriteJSON(w, 200, j)
}

func canInspectRetiredDataWorkspace(p model.Principal, ret *model.DataWorkspaceRetirement) bool {
	if p.TenantID == ret.TenantID {
		return p.AllowsProject(ret.ProjectID)
	}
	return p.ActorID != "" && p.ActorID == ret.ActorID && p.ActorType == ret.ActorType
}

func (s *Server) runWorkspaceRetirement(ctx context.Context, j *model.StorageMaintenanceJob) (map[string]any, error) {
	return storagemaintenance.RunWorkspaceRetirement(ctx, s.store, j)
}
