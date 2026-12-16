package api

import (
	"net/http"

	"fugue/internal/httpx"
	"fugue/internal/model"
)

func (s *Server) handleAdminProjectTransfer(w http.ResponseWriter, r *http.Request) {
	actor, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}
	var req model.ProjectTransferRequest
	if httpx.DecodeJSON(r, &req) != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid project transfer request")
		return
	}
	plan, err := s.store.AdminProjectTransfer(r.Context(), actor, r.PathValue("id"), req)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, plan)
}
