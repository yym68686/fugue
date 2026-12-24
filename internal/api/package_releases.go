package api

import (
	"errors"
	"net/http"
	"time"

	"fugue/internal/httpx"
	pkg "fugue/internal/packagerelease"
	"fugue/internal/store"
)

func (s *Server) packageError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, pkg.Invalid):
		httpx.WriteError(w, 400, "invalid package release input")
	case errors.Is(err, pkg.Conflict), errors.Is(err, store.ErrConflict):
		httpx.WriteError(w, 409, "version, job state or lease changed; refresh the release")
	case errors.Is(err, store.ErrNotFound):
		s.writeStoreError(w, err)
	default:
		httpx.WriteError(w, 500, "package release storage unavailable")
	}
}
func (s *Server) handleListPackageReleases(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	project, ok := s.loadAuthorizedProject(w, r, principal)
	if !ok {
		return
	}
	if !principal.HasScope("project.read") && !principal.HasScope("project.write") && !principal.IsPlatformAdmin() {
		httpx.WriteError(w, 403, "missing project.read scope")
		return
	}
	releases, err := s.store.PackageReleases(r.Context(), project)
	if err != nil {
		s.packageError(w, err)
		return
	}
	workers, err := s.store.PackageWorkerContacts(r.Context(), project)
	if err != nil {
		s.packageError(w, err)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, 200, map[string]any{"releases": releases, "workers": workers})
}
func (s *Server) handleManagePackageRelease(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	project, ok := s.loadAuthorizedProject(w, r, principal)
	if !ok {
		return
	}
	var a pkg.Action
	r.Body = http.MaxBytesReader(w, r.Body, 8192)
	if err := httpx.DecodeJSON(r, &a); err != nil {
		s.packageError(w, pkg.Invalid)
		return
	}
	if !principal.HasScope("project.write") && !principal.IsPlatformAdmin() {
		httpx.WriteError(w, 403, "missing project.write scope")
		return
	}
	result, err := s.store.MutatePackageRelease(r.Context(), project, func(rec *pkg.Record, now time.Time) (pkg.Assignment, error) {
		if err := rec.Manage(a, now); err != nil {
			return pkg.Assignment{}, err
		}
		return pkg.Assignment{Release: &rec.Release}, nil
	})
	if err != nil {
		s.packageError(w, err)
		return
	}
	s.appendAudit(principal, "package."+a.Action, "project", project.ID, project.TenantID, map[string]string{"version": a.Version, "revision": result.Release.Revision})
	httpx.WriteJSON(w, 200, result.Release)
}
func (s *Server) handleRunPackageJob(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	principal := mustPrincipal(r)
	project, ok := s.loadAuthorizedProject(w, r, principal)
	if !ok {
		return
	}
	var worker pkg.Worker
	r.Body = http.MaxBytesReader(w, r.Body, 32768)
	if err := httpx.DecodeJSON(r, &worker); err != nil || !worker.ValidTarget() {
		s.packageError(w, pkg.Invalid)
		return
	}
	if !principal.HasExplicitScope("package.worker:" + project.ID + ":" + worker.Target) {
		httpx.WriteError(w, 403, "missing project worker scope for this target")
		return
	}
	result, err := s.store.MutatePackageRelease(r.Context(), project, func(rec *pkg.Record, now time.Time) (pkg.Assignment, error) {
		return rec.Work(worker, principal.ActorID, now)
	})
	if err != nil {
		s.packageError(w, err)
		return
	}
	httpx.WriteJSON(w, 200, result)
}
