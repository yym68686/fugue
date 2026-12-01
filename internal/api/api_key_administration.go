package api

import (
	"net/http"

	"fugue/internal/api/internal/apikeyadmin"
)

func (s *Server) newAPIKeyAdministration() apikeyadmin.Handler {
	return apikeyadmin.Handler{
		Keys:          s.store.APIKeyAdministration,
		Principal:     mustPrincipal,
		ResolveTenant: s.resolveTenantID,
		WriteError:    s.writeStoreError,
		Audit:         s.appendAudit,
	}
}

func (s *Server) handleListAPIKeys(w http.ResponseWriter, r *http.Request) {
	s.apiKeyAdministration.ListAPIKeys(w, r)
}

func (s *Server) handleCreateAPIKey(w http.ResponseWriter, r *http.Request) {
	s.apiKeyAdministration.CreateAPIKey(w, r)
}

func (s *Server) handlePatchAPIKey(w http.ResponseWriter, r *http.Request) {
	s.apiKeyAdministration.PatchAPIKey(w, r)
}

func (s *Server) handleRotateAPIKey(w http.ResponseWriter, r *http.Request) {
	s.apiKeyAdministration.RotateAPIKey(w, r)
}

func (s *Server) handleDisableAPIKey(w http.ResponseWriter, r *http.Request) {
	s.apiKeyAdministration.DisableAPIKey(w, r)
}

func (s *Server) handleEnableAPIKey(w http.ResponseWriter, r *http.Request) {
	s.apiKeyAdministration.EnableAPIKey(w, r)
}

func (s *Server) handleDeleteAPIKey(w http.ResponseWriter, r *http.Request) {
	s.apiKeyAdministration.DeleteAPIKey(w, r)
}
