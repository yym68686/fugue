package api

import (
	"errors"
	"net/http"
	"strings"

	"fugue/internal/appmanageddb"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

func (s *Server) handleGetAppDatabaseStatus(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.read") && !principal.HasScope("app.write") && !principal.HasScope("app.migrate") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.read, app.write, or app.migrate scope")
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}
	status := appmanageddb.Status(app, store.OwnedManagedPostgresSpec(app))
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"status": status,
		"app":    sanitizeAppForAPI(app),
	})
}

func (s *Server) handleRecoverAppDatabase(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "platform.admin is required for host storage recovery")
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}
	if store.OwnedManagedPostgresSpec(app) == nil {
		httpx.WriteError(w, http.StatusBadRequest, appmanageddb.ErrDatabaseNotConfigured.Error())
		return
	}
	req := appmanageddb.RecoveryRequest{DryRun: true}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	op, plan, resumed, err := s.store.RequestAppDatabaseRecovery(app.TenantID, app.ID, principal.ActorType, principal.ActorID, req)
	if err != nil {
		switch {
		case errors.Is(err, appmanageddb.ErrDatabaseNotConfigured):
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		case errors.Is(err, store.ErrAppDatabaseRecoveryConflict):
			httpx.WriteError(w, http.StatusConflict, err.Error())
		default:
			s.writeStoreError(w, err)
		}
		return
	}
	if resumed {
		httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"app": sanitizeAppForAPI(app), "operation": sanitizeOperationForAPI(op), "plan": plan, "resumed": true})
		return
	}
	if req.DryRun {
		httpx.WriteJSON(w, http.StatusOK, map[string]any{"app": sanitizeAppForAPI(app), "plan": plan, "dry_run": true})
		return
	}
	s.appendAudit(principal, "app.database_recover", "operation", op.ID, app.TenantID, map[string]string{"app_id": app.ID, "target_runtime_id": op.TargetRuntimeID})
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"app": sanitizeAppForAPI(app), "operation": sanitizeOperationForAPI(op), "plan": plan})
}

func (s *Server) handleSwitchoverAppDatabase(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") && !principal.HasScope("app.migrate") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write or app.migrate scope")
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}
	if store.OwnedManagedPostgresSpec(app) == nil {
		httpx.WriteError(w, http.StatusBadRequest, "managed postgres is not configured for this app")
		return
	}

	var req struct {
		TargetRuntimeID string `json:"target_runtime_id"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	targetRuntimeID := strings.TrimSpace(req.TargetRuntimeID)
	if targetRuntimeID == "" {
		httpx.WriteError(w, http.StatusBadRequest, "target_runtime_id is required")
		return
	}

	op, err := s.store.CreateOperation(model.Operation{
		TenantID:        app.TenantID,
		Type:            model.OperationTypeDatabaseSwitchover,
		RequestedByType: principal.ActorType,
		RequestedByID:   principal.ActorID,
		AppID:           app.ID,
		TargetRuntimeID: targetRuntimeID,
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}

	s.appendAudit(principal, "app.database_switchover", "operation", op.ID, app.TenantID, map[string]string{
		"app_id":            app.ID,
		"target_runtime_id": targetRuntimeID,
	})
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"operation": sanitizeOperationForAPI(op)})
}

func (s *Server) handleLocalizeAppDatabase(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("app.write") && !principal.HasScope("app.migrate") {
		httpx.WriteError(w, http.StatusForbidden, "missing app.write or app.migrate scope")
		return
	}
	app, allowed := s.loadAuthorizedApp(w, r, principal)
	if !allowed {
		return
	}
	if store.OwnedManagedPostgresSpec(app) == nil {
		httpx.WriteError(w, http.StatusBadRequest, appmanageddb.ErrDatabaseNotConfigured.Error())
		return
	}
	var req appmanageddb.LocalizationRequest
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	op, err := s.store.RequestAppDatabaseLocalization(app.TenantID, app.ID, principal.ActorType, principal.ActorID, req)
	if err != nil {
		if errors.Is(err, appmanageddb.ErrDatabaseNotConfigured) || errors.Is(err, appmanageddb.ErrLocalizationRuntimeRequired) {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
		} else {
			s.writeStoreError(w, err)
		}
		return
	}

	metadata := map[string]string{
		"app_id":            app.ID,
		"target_runtime_id": op.TargetRuntimeID,
	}
	if nodeName := strings.TrimSpace(req.TargetNodeName); nodeName != "" {
		metadata["target_node_name"] = nodeName
	}
	if storageSize := strings.TrimSpace(req.StorageSize); storageSize != "" {
		metadata["storage_size"] = storageSize
	}
	if storageClassName := strings.TrimSpace(req.StorageClassName); storageClassName != "" {
		metadata["storage_class_name"] = storageClassName
	}
	s.appendAudit(principal, "app.database_localize", "operation", op.ID, app.TenantID, metadata)
	httpx.WriteJSON(w, http.StatusAccepted, map[string]any{"operation": sanitizeOperationForAPI(op)})
}
