package api

import (
	"errors"
	"net/http"
	"strings"

	"fugue/internal/auth"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/store"
)

// A job-only key can schedule its one app's image. It does not grant the
// holder access to the app's configuration, logs or deployment controls.
func allowsComputeJob(p model.Principal, app model.App, write bool) bool {
	if p.ActorType == model.ActorTypeWorkload || !principalAllowsApp(p, app) {
		return false
	}
	if p.HasScope("app.write") || p.ActorType == model.ActorTypeAPIKey && p.HasScope(auth.JobRunScopePrefix+app.ID) {
		return true
	}
	return !write && p.HasScope("app.read")
}

func (s *Server) computeJobTarget(w http.ResponseWriter, r *http.Request, id string, write bool) (model.App, bool) {
	if strings.TrimSpace(id) == "" {
		httpx.WriteError(w, http.StatusBadRequest, "app_id is required")
		return model.App{}, false
	}
	a, err := s.store.GetAppMetadata(id)
	if err != nil {
		s.writeStoreError(w, err)
		return model.App{}, false
	}
	if !allowsComputeJob(mustPrincipal(r), a, write) {
		s.writeStoreError(w, store.ErrNotFound)
		return model.App{}, false
	}
	return a, true
}

func (s *Server) handleCreateComputeJob(w http.ResponseWriter, r *http.Request) {
	var req store.ComputeJobRequest
	r.Body = http.MaxBytesReader(w, r.Body, 128<<10)
	if err := httpx.DecodeJSON(r, &req); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid or oversized job request")
		return
	}
	key := r.Header.Get("Idempotency-Key")
	if err := req.Validate(key); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	app, ok := s.computeJobTarget(w, r, req.AppID, true)
	if !ok {
		return
	}
	job, err := s.store.CreateComputeJob(app, mustPrincipal(r).ActorID, key, req)
	if err != nil {
		if errors.Is(err, store.ErrConflict) {
			httpx.WriteError(w, http.StatusConflict, "a matching deployed app without custom network policy, pending changes or active jobs is required")
			return
		}
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusAccepted, job)
}

func (s *Server) handleListComputeJobs(w http.ResponseWriter, r *http.Request) {
	app, ok := s.computeJobTarget(w, r, r.URL.Query().Get("app_id"), false)
	if !ok {
		return
	}
	jobs, err := s.store.ListComputeJobs(r.Context(), app)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"jobs": jobs})
}

func (s *Server) loadComputeJob(w http.ResponseWriter, r *http.Request, write bool) (store.ComputeJob, bool) {
	j, err := s.store.GetComputeJob(r.Context(), r.PathValue("id"))
	if err != nil {
		s.writeStoreError(w, err)
		return j, false
	}
	// Check the original scope, even after the source app changes projects.
	scope := model.App{ID: j.AppID, TenantID: j.TenantID, ProjectID: j.ProjectID}
	if !allowsComputeJob(mustPrincipal(r), scope, write) {
		s.writeStoreError(w, store.ErrNotFound)
		return store.ComputeJob{}, false
	}
	return j, true
}

func (s *Server) handleGetComputeJob(w http.ResponseWriter, r *http.Request) {
	j, ok := s.loadComputeJob(w, r, false)
	if ok {
		httpx.WriteJSON(w, http.StatusOK, j)
	}
}

func (s *Server) handleGetComputeJobLogs(w http.ResponseWriter, r *http.Request) {
	j, ok := s.loadComputeJob(w, r, true)
	if !ok {
		return
	}
	logs, err := s.store.ComputeJobLogs(r.Context(), j)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, logs)
}
