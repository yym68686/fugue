package api

import (
	"context"
	"net/http"
	"strings"

	"fugue/internal/httpx"
	"fugue/internal/model"
	sc "fugue/internal/storagecapacity"
)

func accountStorageAllowed(p model.Principal, billing bool) bool {
	if p.ActorType == model.ActorTypeWorkload || p.AppID != "" || p.ProjectID != "" {
		return false
	}
	return p.IsPlatformAdmin() || !billing && p.HasExplicitScope("storage.read")
}
func (s *Server) handleGetAccountStorageCapacity(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	p := mustPrincipal(r)
	if !accountStorageAllowed(p, false) {
		httpx.WriteError(w, 403, "unrestricted tenant storage.read permission required")
		return
	}
	tenant, ok := s.resolveTenantID(p, r.URL.Query().Get("tenant_id"))
	if !ok {
		httpx.WriteError(w, 403, "tenant access denied")
		return
	}
	if tenant == "" || len(r.URL.Query()["tenant_id"]) > 1 {
		httpx.WriteError(w, 400, "one tenant is required")
		return
	}
	c, err := s.store.AccountStorageCapacity(r.Context(), tenant)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, c)
}

func (s *Server) handleChangeAccountStorageCapacity(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	p := mustPrincipal(r)
	if !accountStorageAllowed(p, true) {
		httpx.WriteError(w, http.StatusForbidden, "billing administrator required")
		return
	}
	var req sc.AccountRequest
	r.Body = http.MaxBytesReader(w, r.Body, 16<<10)
	if httpx.DecodeJSON(r, &req) != nil || req.Preview == nil || r.URL.RawQuery != "" {
		httpx.WriteError(w, 400, "invalid workspace storage request")
		return
	}
	key, err := resolveIdempotencyKey(r, "")
	if err != nil || len(r.Header.Values("Idempotency-Key")) > 1 || len(r.Header.Values("If-Match")) > 1 {
		httpx.WriteError(w, 400, "provide one idempotency key and one quoted If-Match for confirmation")
		return
	}
	change, err := s.store.ChangeAccountStorage(r.Context(), req, key, r.Header.Get("If-Match"), func(ctx context.Context, c sc.AccountChange) error {
		return s.checkAccountPlacement(ctx, c, !*req.Preview)
	})
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if *req.Preview {
		if change.Digest != "" {
			w.Header().Set("ETag", `"`+change.Digest+`"`)
		}
		httpx.WriteJSON(w, http.StatusOK, change)
		return
	}
	s.appendAudit(p, "storage.account.capacity", "storage_order", change.ID, change.Tenant, map[string]string{"plan_digest": change.Digest})
	httpx.WriteJSON(w, http.StatusAccepted, change)
}

func (s *Server) handleGetAccountStorageChange(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !accountStorageAllowed(mustPrincipal(r), true) {
		httpx.WriteError(w, http.StatusForbidden, "billing administrator required")
		return
	}
	tenant := strings.TrimSpace(r.URL.Query().Get("tenant_id"))
	if tenant == "" || len(r.URL.Query()["tenant_id"]) != 1 {
		httpx.WriteError(w, 400, "one tenant is required")
		return
	}
	change, err := s.store.GetAccountStorageChange(r.Context(), tenant, r.PathValue("id"))
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, change)
}
