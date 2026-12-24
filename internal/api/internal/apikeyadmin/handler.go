package apikeyadmin

import (
	"errors"
	"io"
	"net/http"

	"fugue/internal/hostenrollment"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store/contract"
)

// Handler owns the HTTP key lifecycle and delegates authorization context and audit to the API.
type Handler struct {
	Keys          func() contract.APIKeyAdministration
	Principal     func(*http.Request) model.Principal
	ResolveTenant func(model.Principal, string) (string, bool)
	WriteError    func(http.ResponseWriter, error)
	Audit         func(model.Principal, string, string, string, string, map[string]string)
}

func (s Handler) ListAPIKeys(w http.ResponseWriter, r *http.Request) {
	principal := s.Principal(r)
	keys, err := s.Keys().ListAPIKeys(principal.TenantID, principal.IsPlatformAdmin())
	if err != nil {
		s.WriteError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"api_keys": keys})
}

func (s Handler) CreateAPIKey(w http.ResponseWriter, r *http.Request) {
	principal := s.Principal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("apikey.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing apikey.write scope")
		return
	}
	var req struct {
		TenantID string   `json:"tenant_id"`
		Label    string   `json:"label"`
		Scopes   []string `json:"scopes"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	tenantID, ok := s.ResolveTenant(principal, req.TenantID)
	if !ok {
		httpx.WriteError(w, http.StatusForbidden, "cannot create key for another tenant")
		return
	}
	if !hostenrollment.MayIssueFleetKey(principal, tenantID, req.Scopes) {
		httpx.WriteError(w, http.StatusForbidden, "invalid Fleet host grant")
		return
	}
	if !principal.IsPlatformAdmin() && !scopesSubset(req.Scopes, principal) {
		httpx.WriteError(w, http.StatusForbidden, "cannot mint scopes you do not hold")
		return
	}
	key, secret, err := s.Keys().CreateAPIKey(tenantID, req.Label, req.Scopes)
	if err != nil {
		s.WriteError(w, err)
		return
	}
	s.Audit(principal, "apikey.create", "api_key", key.ID, tenantID, map[string]string{"label": key.Label})
	httpx.WriteJSON(w, http.StatusCreated, map[string]any{"api_key": key, "secret": secret})
}

func (s Handler) PatchAPIKey(w http.ResponseWriter, r *http.Request) {
	principal := s.Principal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("apikey.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing apikey.write scope")
		return
	}
	key, allowed := s.loadAuthorizedAPIKey(w, r, principal)
	if !allowed {
		return
	}

	var req struct {
		Label  *string   `json:"label"`
		Scopes *[]string `json:"scopes"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if req.Scopes != nil {
		normalized := model.NormalizeScopes(*req.Scopes)
		req.Scopes = &normalized
	}
	if req.Scopes != nil && !hostenrollment.MayIssueFleetKey(principal, key.TenantID, *req.Scopes) {
		httpx.WriteError(w, http.StatusForbidden, "invalid Fleet host grant")
		return
	}
	if !principal.IsPlatformAdmin() && req.Scopes != nil && !scopesSubset(*req.Scopes, principal) {
		httpx.WriteError(w, http.StatusForbidden, "cannot mint scopes you do not hold")
		return
	}

	key, err := s.Keys().UpdateAPIKey(key.ID, req.Label, req.Scopes)
	if err != nil {
		s.WriteError(w, err)
		return
	}
	s.Audit(principal, "apikey.update", "api_key", key.ID, key.TenantID, map[string]string{"label": key.Label})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"api_key": key})
}

func (s Handler) RotateAPIKey(w http.ResponseWriter, r *http.Request) {
	principal := s.Principal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("apikey.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing apikey.write scope")
		return
	}
	key, allowed := s.loadAuthorizedAPIKey(w, r, principal)
	if !allowed {
		return
	}

	var req struct {
		Label  *string   `json:"label"`
		Scopes *[]string `json:"scopes"`
	}
	if err := httpx.DecodeJSON(r, &req); err != nil {
		if !errors.Is(err, io.EOF) {
			httpx.WriteError(w, http.StatusBadRequest, err.Error())
			return
		}
		req = struct {
			Label  *string   `json:"label"`
			Scopes *[]string `json:"scopes"`
		}{}
	}
	if req.Scopes != nil {
		normalized := model.NormalizeScopes(*req.Scopes)
		req.Scopes = &normalized
	}

	finalScopes := key.Scopes
	if req.Scopes != nil {
		finalScopes = *req.Scopes
	}
	if !hostenrollment.MayIssueFleetKey(principal, key.TenantID, finalScopes) {
		httpx.WriteError(w, http.StatusForbidden, "invalid Fleet host grant")
		return
	}
	if !principal.IsPlatformAdmin() && !scopesSubset(finalScopes, principal) {
		httpx.WriteError(w, http.StatusForbidden, "cannot mint scopes you do not hold")
		return
	}

	key, secret, err := s.Keys().RotateAPIKey(key.ID, req.Label, req.Scopes)
	if err != nil {
		s.WriteError(w, err)
		return
	}
	s.Audit(principal, "apikey.rotate", "api_key", key.ID, key.TenantID, map[string]string{"label": key.Label})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"api_key": key, "secret": secret})
}

func (s Handler) DisableAPIKey(w http.ResponseWriter, r *http.Request) {
	principal := s.Principal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("apikey.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing apikey.write scope")
		return
	}
	key, allowed := s.loadAuthorizedAPIKey(w, r, principal)
	if !allowed {
		return
	}

	key, err := s.Keys().DisableAPIKey(key.ID)
	if err != nil {
		s.WriteError(w, err)
		return
	}
	s.Audit(principal, "apikey.disable", "api_key", key.ID, key.TenantID, map[string]string{"label": key.Label})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"api_key": key})
}

func (s Handler) EnableAPIKey(w http.ResponseWriter, r *http.Request) {
	principal := s.Principal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("apikey.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing apikey.write scope")
		return
	}
	key, allowed := s.loadAuthorizedAPIKey(w, r, principal)
	if !allowed {
		return
	}

	key, err := s.Keys().EnableAPIKey(key.ID)
	if err != nil {
		s.WriteError(w, err)
		return
	}
	s.Audit(principal, "apikey.enable", "api_key", key.ID, key.TenantID, map[string]string{"label": key.Label})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"api_key": key})
}

func (s Handler) DeleteAPIKey(w http.ResponseWriter, r *http.Request) {
	principal := s.Principal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("apikey.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing apikey.write scope")
		return
	}
	key, allowed := s.loadAuthorizedAPIKey(w, r, principal)
	if !allowed {
		return
	}

	deleted, err := s.Keys().DeleteAPIKey(key.ID)
	if err != nil {
		s.WriteError(w, err)
		return
	}
	s.Audit(principal, "apikey.delete", "api_key", deleted.ID, deleted.TenantID, map[string]string{"label": deleted.Label})
	httpx.WriteJSON(w, http.StatusOK, map[string]any{
		"deleted": true,
		"api_key": deleted,
	})
}

func (s Handler) loadAuthorizedAPIKey(w http.ResponseWriter, r *http.Request, principal model.Principal) (model.APIKey, bool) {
	key, err := s.Keys().GetAPIKey(r.PathValue("id"))
	if err != nil {
		s.WriteError(w, err)
		return model.APIKey{}, false
	}
	if !principal.IsPlatformAdmin() && key.TenantID != principal.TenantID {
		httpx.WriteError(w, http.StatusForbidden, "api key is not visible to this tenant")
		return model.APIKey{}, false
	}
	return key, true
}

func scopesSubset(scopes []string, principal model.Principal) bool {
	for _, scope := range scopes {
		if !principal.HasScope(scope) {
			return false
		}
	}
	return true
}
