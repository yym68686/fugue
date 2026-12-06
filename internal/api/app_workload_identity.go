package api

import (
	"errors"
	"net/http"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
	"fugue/internal/workloadidentity"
)

func (s *Server) loadWorkloadIdentityAdminTarget(w http.ResponseWriter, r *http.Request) (model.App, bool) {
	p := mustPrincipal(r)
	if p.ActorType == model.ActorTypeWorkload || (!p.IsPlatformAdmin() && !p.HasScope("apikey.write")) {
		httpx.WriteError(w, http.StatusForbidden, "application identity administration required")
		return model.App{}, false
	}
	return s.loadAuthorizedAppMetadata(w, r, p)
}

func (s *Server) handleSetAppWorkloadIdentity(w http.ResponseWriter, r *http.Request) {
	app, ok := s.loadWorkloadIdentityAdminTarget(w, r)
	if !ok {
		return
	}
	var req struct {
		Mode string `json:"mode"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if err := s.store.SetWorkloadIdentity(r.Context(), app, mustPrincipal(r), req.Mode); err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]string{"mode": req.Mode})
}

func (s *Server) handleIssueAppWorkloadIdentity(w http.ResponseWriter, r *http.Request) {
	app, ok := s.loadWorkloadIdentityAdminTarget(w, r)
	if !ok {
		return
	}
	claims, err := s.store.ReadWorkloadIdentity(r.Context(), app.ID)
	if errors.Is(err, store.ErrNotFound) || (err == nil && claims.Mode == workloadidentity.ModeDisabled) {
		httpx.WriteError(w, http.StatusConflict, "application identity is disabled")
		return
	}
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	token, err := workloadidentity.Issue(s.auth.WorkloadIdentitySigningKey, claims)
	if err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "application identity issuance unavailable")
		return
	}
	p := mustPrincipal(r)
	if err := s.store.AppendAuditEvent(model.AuditEvent{
		TenantID: app.TenantID, ActorType: p.ActorType, ActorID: p.ActorID,
		Action: "app.workload_identity.issue", TargetType: "app", TargetID: app.ID,
		Metadata: map[string]string{"mode": claims.Mode},
	}); err != nil {
		httpx.WriteError(w, http.StatusServiceUnavailable, "application identity audit unavailable")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusCreated, map[string]string{"token": token})
}
