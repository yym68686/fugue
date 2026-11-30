package api

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strings"

	"fugue/internal/api/internal/projectrouteplan"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
)

var errProjectHostPlanChanged = errors.New("hostname plan is stale; preview current routes before applying again")
var errProjectHostDNSContinuity = errors.New("managed hostname route changes require verified, continuity-capable authoritative DNS consumers")
var errProjectHostWorkerTLS = errors.New("managed hostname route changes require all required Edge Workers to support shared hostname TLS")

func (s *Server) handlePlanProjectHostRoutes(w http.ResponseWriter, r *http.Request) {
	var edit model.ProjectHostRouteEdit
	if err := httpx.DecodeJSON(r, &edit); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	s.projectHostRoutes(w, r, edit, "", false)
}

func (s *Server) handleApplyProjectHostRoutes(w http.ResponseWriter, r *http.Request) {
	var request model.ProjectHostRoutePlan
	if err := httpx.DecodeJSON(r, &request); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if request.ProjectID != r.PathValue("id") || len(request.PlanID) != len("sha256:")+64 || !strings.HasPrefix(request.PlanID, "sha256:") {
		httpx.WriteError(w, http.StatusBadRequest, "a plan for this project is required")
		return
	}
	s.projectHostRoutes(w, r, request.Edit, request.PlanID, true)
}

func (s *Server) handleProjectHostRouteStatus(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	// Like the existing route diagnostics, this reads live consumer evidence
	// across the platform. Keep it off the tenant polling path.
	if !principal.IsPlatformAdmin() {
		httpx.WriteError(w, http.StatusForbidden, "platform admin required for live publication verification")
		return
	}
	project, allowed := s.loadAuthorizedProject(w, r, principal)
	if !allowed {
		return
	}
	var plan model.ProjectHostRoutePlan
	if err := httpx.DecodeJSON(r, &plan); err != nil {
		httpx.WriteError(w, http.StatusBadRequest, err.Error())
		return
	}
	if plan.ProjectID != project.ID || plan.Edit.Hostname == "" || normalizeExternalAppDomain(plan.Edit.Hostname) != plan.Edit.Hostname || !projectrouteplan.ValidEdit(plan.Edit) || len(plan.After) == 0 {
		httpx.WriteError(w, http.StatusBadRequest, "a hostname plan for this project is required")
		return
	}
	status := model.ProjectHostRoutePublicationStatus{State: "pending", Reason: "no exact full global publication with fresh consumer evidence"}
	desired := false
	var unapplied, managed bool
	err := s.store.EditProjectHostRoutes(r.Context(), project.ID, plan.Edit.Hostname, false, func(in store.ProjectHostRouteInputs) (*model.ProjectRouteTable, error) {
		current, _, changed, err := projectrouteplan.Build(in, plan.Edit)
		if err != nil {
			return nil, err
		}
		switch {
		case current.HostnameOwnerAppID != plan.HostnameOwnerAppID:
			status.State, status.Reason = "superseded", "current hostname owner differs from the plan"
		case !changed && maps.Equal(current.Before, plan.After):
			desired = true
		case current.PlanID == plan.PlanID && maps.Equal(current.Before, plan.Before) && maps.Equal(current.After, plan.After):
			status.Reason = "hostname plan has not been applied"
			unapplied = true
			managed = in.Domain.DNSMode == model.AppDomainDNSModeManaged
		default:
			status.State, status.Reason = "superseded", "current desired routes differ from the plan"
		}
		return nil, nil
	})
	if err != nil {
		if errors.Is(err, projectrouteplan.ErrDomainNotReady) || errors.Is(err, projectrouteplan.ErrOwnerPath) || errors.Is(err, store.ErrNotFound) {
			status.State, status.Reason = "superseded", "hostname or its target applications are no longer ready"
		} else {
			s.writeStoreError(w, err)
			return
		}
	}
	owned := false
	if status.State == "pending" && desired {
		read := func() (model.ProjectHostRoutePublicationStatus, bool, error) {
			return s.store.ReadHostedRouteStatus(r.Context(), project, plan, func(in store.ProjectHostRouteInputs, p platformconfig.HostedScopeProposal) (string, string, string, error) {
				b, err := matchHostedProjectIntent(in, p)
				return b.OwnerDigest, b.PathDigest, b.Direction, err
			})
		}
		status, owned, err = resolveHostPublication(read, func() model.ProjectHostRoutePublicationStatus {
			snapshot, healthy, e := s.publishedRouteDiagnostics(r.Context(), "")
			if e != nil {
				return status
			}
			return projectHostPublicationStatus(plan, snapshot, healthy)
		})
		if err != nil {
			httpx.WriteError(w, http.StatusServiceUnavailable, "hostname publication evidence unavailable")
			return
		}
	}
	if r.URL.Query().Get("preflight") == "true" {
		if desired && !owned && status.State == "pending" && status.HostPreparation == nil && status.HostCompileConflict == nil && s.pendingHostedPathCandidate(r.Context(), project, plan) {
			status.Reason = "compiler draft matches the saved host-only edit; no verified serving selection for these paths"
		}
		check := model.ProjectHostRoutePreflight{State: "not_applicable", Reason: status.Reason}
		switch {
		case desired:
			check.Reason = "the planned routes are already desired; see publication state"
		case unapplied:
			check = model.ProjectHostRoutePreflight{State: "ready", Reason: "the plan and its current compatibility gates passed; apply rechecks them"}
			if managed {
				dnsErr, workerErr := s.checkProjectHostConsumerCapabilities(r.Context())
				if err := projectHostManagedPreflight(plan, dnsErr, workerErr); err != nil {
					check = model.ProjectHostRoutePreflight{State: "blocked", Reason: err.Error()}
				}
			}
		}
		status.ApplyPreflight = &check
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, status)
}

func resolveHostPublication(scoped func() (model.ProjectHostRoutePublicationStatus, bool, error), global func() model.ProjectHostRoutePublicationStatus) (model.ProjectHostRoutePublicationStatus, bool, error) {
	h, owned, err := scoped()
	if owned || err != nil {
		return h, owned, err
	}
	g := global()
	// Global diagnostics read a different snapshot. A new hostname decision
	// may have been committed while assembling that result.
	if g.State == "published" {
		h, owned, err = scoped()
		if owned || err != nil {
			return h, owned, err
		}
	}
	if g.State == "pending" && (h.HostPreparation != nil || h.HostCompileConflict != nil) {
		return h, false, nil
	}
	return g, false, nil
}

func projectHostPublicationStatus(plan model.ProjectHostRoutePlan, snapshot model.EdgeRouteIntentSnapshot, healthy map[string]bool) model.ProjectHostRoutePublicationStatus {
	status := model.ProjectHostRoutePublicationStatus{State: "pending", Reason: "no exact full global publication with fresh consumer evidence"}
	if snapshot.TrafficRelease == nil || snapshot.TrafficRelease.ReleaseChannel != model.PlatformArtifactReleaseChannelFull || len(healthy) == 0 || slices.Contains(slices.Collect(maps.Values(healthy)), false) {
		return status
	}
	actual := map[string]string{}
	for _, route := range publishedRouteDiagnosticBindings(snapshot, healthy) {
		if route.Hostname != plan.Edit.Hostname {
			continue
		}
		if route.Status != model.EdgeRouteStatusActive || !model.EdgeRoutePolicyAllowsTraffic(route.RoutePolicy) || actual[route.PathPrefix] != "" {
			return status
		}
		actual[route.PathPrefix] = route.AppID
	}
	if !maps.Equal(actual, plan.After) {
		return status
	}
	for _, entry := range snapshot.TLSAllowlist {
		if entry.Hostname == plan.Edit.Hostname && entry.Status == model.AppDomainStatusVerified && entry.AppID == plan.HostnameOwnerAppID {
			return model.ProjectHostRoutePublicationStatus{State: "published", Reason: "full global publication matches the planned paths; verify authoritative DNS and public HTTPS separately", ReleaseID: snapshot.TrafficRelease.ReleaseID}
		}
	}
	return status
}

func (s *Server) projectHostRoutes(w http.ResponseWriter, r *http.Request, edit model.ProjectHostRouteEdit, expected string, apply bool) {
	principal := mustPrincipal(r)
	if !principal.IsPlatformAdmin() && !principal.HasScope("project.write") && !principal.HasScope("app.write") {
		httpx.WriteError(w, http.StatusForbidden, "missing project.write or app.write scope")
		return
	}
	project, allowed := s.loadAuthorizedProject(w, r, principal)
	if !allowed {
		return
	}
	edit.Hostname = normalizeExternalAppDomain(edit.Hostname)
	cfg := s.legacyApplicationDomains()
	if !cfg.managedEdgeCustomDomain(edit.Hostname) || cfg.projectRouteHostnameUsesPlatformTLS(edit.Hostname) || s.isReservedAppHostname(edit.Hostname) || !projectrouteplan.ValidEdit(edit) {
		httpx.WriteError(w, http.StatusBadRequest, "provide one verified custom hostname and canonical path prefixes with explicit application IDs")
		return
	}
	slices.Sort(edit.RemovePaths)
	var dnsContinuityErr, workerTLSErr error
	if apply {
		// Observe production outside the project write transaction. This is a
		// compatibility gate; fresh signed data-plane probes remain mandatory.
		dnsContinuityErr, workerTLSErr = s.checkProjectHostConsumerCapabilities(r.Context())
	}
	var plan model.ProjectHostRoutePlan
	err := s.store.EditProjectHostRoutes(r.Context(), project.ID, edit.Hostname, apply, func(in store.ProjectHostRouteInputs) (*model.ProjectRouteTable, error) {
		if in.Project.TenantID != project.TenantID {
			return nil, store.ErrNotFound
		}
		var next model.ProjectRouteTable
		var changed bool
		var err error
		plan, next, changed, err = projectrouteplan.Build(in, edit)
		if err != nil || !apply {
			return nil, err
		}
		if !changed {
			plan.PlanID = expected
			plan.State = "already_current"
			return nil, nil
		}
		if plan.PlanID != expected {
			return nil, errProjectHostPlanChanged
		}
		if in.Domain.DNSMode == model.AppDomainDNSModeManaged {
			if err := projectHostManagedPreflight(plan, dnsContinuityErr, workerTLSErr); err != nil {
				return nil, err
			}
		}
		plan.State = "saved"
		return &next, nil
	})
	if err != nil {
		switch {
		case errors.Is(err, errProjectHostPlanChanged), errors.Is(err, projectrouteplan.ErrDomainNotReady), errors.Is(err, projectrouteplan.ErrOwnerPath), errors.Is(err, errProjectHostDNSContinuity), errors.Is(err, errProjectHostWorkerTLS):
			httpx.WriteError(w, http.StatusConflict, err.Error())
		default:
			s.writeStoreError(w, err)
		}
		return
	}
	if plan.State == "saved" {
		s.appendAudit(principal, "project.routes.host.apply", "project", project.ID, project.TenantID, map[string]string{"hostname": edit.Hostname, "plan_id": plan.PlanID})
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, http.StatusOK, plan)
}

func (s *Server) checkProjectHostConsumerCapabilities(ctx context.Context) (dns, worker error) {
	dns = s.checkProjectHostDNSContinuity(ctx)
	if dns == nil {
		worker = s.checkProjectHostWorkerTLS(ctx)
	}
	return dns, worker
}

func projectHostManagedPreflight(plan model.ProjectHostRoutePlan, dnsContinuityErr, workerTLSErr error) error {
	beforeShared := projectHostHasSharedPaths(plan.Before, plan.HostnameOwnerAppID)
	afterShared := projectHostHasSharedPaths(plan.After, plan.HostnameOwnerAppID)
	if (beforeShared || afterShared) && dnsContinuityErr != nil {
		return dnsContinuityErr
	}
	// Reverting to the owner's single-application routing no longer
	// relies on Worker support for shared hostname TLS.
	if afterShared {
		return workerTLSErr
	}
	return nil
}

func projectHostHasSharedPaths(paths map[string]string, owner string) bool {
	for _, app := range paths {
		if app != owner {
			return true
		}
	}
	return false
}
