package api

import (
	"net/http"
	"net/url"
	"time"

	netv1 "k8s.io/api/networking/v1"
	meta "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"

	"fugue/internal/appmanageddb"
	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/pgisolation"
	"fugue/internal/runtime"
)

const isolationPending = "Waiting for the controller to verify platform ingress and retire the exact predecessor"

func (s *Server) handleAdminDatabaseIsolation(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}
	var req model.DatabaseIsolationRestore
	if r.Method == http.MethodPost {
		if httpx.DecodeJSON(r, &req) != nil || req.Policy == "" || len(req.Confirm) != 64 {
			httpx.WriteError(w, 400, "policy and exact preview confirmation are required")
			return
		}
	}
	app, ok := s.loadAuthorizedApp(w, r, principal)
	if !ok {
		return
	}
	b, ok := appmanageddb.FirstPostgresBinding(app)
	if !ok || !pgisolation.OwnedBinding(app, b) || len(validation.IsDNS1123Label(b.Service.Spec.Postgres.ServiceName)) != 0 {
		httpx.WriteError(w, 409, "an owned managed PostgreSQL binding is required")
		return
	}
	db := b.Service
	ns, name := runtime.NamespaceForTenant(app.TenantID), db.Spec.Postgres.ServiceName
	client, err := s.newIsolationClient(ns)
	if err != nil || s.controlPlaneNamespace == "" || ns == s.controlPlaneNamespace {
		httpx.WriteError(w, 503, "database isolation observer unavailable")
		return
	}
	var live struct{ Metadata meta.ObjectMeta }
	var list netv1.NetworkPolicyList
	if client.doJSON(r.Context(), http.MethodGet, "/apis/postgresql.cnpg.io/v1/namespaces/"+url.PathEscape(ns)+"/clusters/"+url.PathEscape(name), &live) != nil || client.doJSON(r.Context(), http.MethodGet, "/apis/networking.k8s.io/v1/namespaces/"+url.PathEscape(ns)+"/networkpolicies", &list) != nil || list.Continue != "" {
		httpx.WriteError(w, 503, "cannot observe live database isolation")
		return
	}
	m := live.Metadata
	if m.Namespace != ns || m.Name != name || !pgisolation.Matches(db, m) {
		httpx.WriteError(w, 409, "live database identity does not match the application binding")
		return
	}
	tenant, err := s.store.GetTenant(db.TenantID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	held, err := s.store.BillingWorkloadHeld(r.Context(), db.TenantID, db.ID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	active := tenant.Status == "active" && !held
	want := pgisolation.Desired(s.controlPlaneNamespace, ns, name, db, active, nil)
	snap := pgisolation.Inspect(list.Items, want)
	status := snap.Describe(db, m, want, active)
	if status.Confirmation != "" {
		events, err := s.store.ListAuditEventsByRequest(db.TenantID, false, 5, "", status.Confirmation)
		if err != nil {
			s.writeStoreError(w, err)
			return
		}
		if pgisolation.Authorized(events, db, status.Confirmation, time.Now()) {
			status.State = "pending"
			status.Reason = isolationPending
			status.Confirmation = ""
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	if r.Method == http.MethodGet {
		httpx.WriteJSON(w, 200, status)
		return
	}
	if status.State != "external" || status.Confirmation == "" || status.Confirmation != req.Confirm || len(status.ExternalPolicies) != 1 || status.ExternalPolicies[0] != req.Policy || principal.ActorID == "" || (principal.ActorType != model.ActorTypeAPIKey && principal.ActorType != model.ActorTypeBootstrap) {
		httpx.WriteError(w, 409, "database handoff blocked or preview changed, inspect isolation again")
		return
	}
	old := snap.External[0]
	// Persist only a short-lived approval for this snapshot. The API has no
	// direct deletion path. The reconciler checks the live snapshot again.
	event := model.AuditEvent{TenantID: app.TenantID, ActorType: principal.ActorType, ActorID: principal.ActorID, Action: pgisolation.Authorize, TargetType: "backing_service", TargetID: db.ID,
		Metadata: map[string]string{"app_id": app.ID, "project_id": app.ProjectID, "request_id": req.Confirm, "policy": old.Name, "policy_uid": string(old.UID), "policy_version": old.ResourceVersion, "cluster_uid": status.ClusterUID, "replacement": want.Name}}
	if err := s.store.AppendAuditEvent(event); err != nil {
		s.writeStoreError(w, err)
		return
	}
	status.State = "pending"
	status.Confirmation = ""
	status.Reason = isolationPending
	httpx.WriteJSON(w, 202, status)
}

func (s *Server) handleAdminDatabaseBackupProject(w http.ResponseWriter, r *http.Request) {
	principal, ok := requirePlatformAdmin(w, r)
	if !ok {
		return
	}
	var req struct {
		Policy   string `json:"policy_id"`
		Previous string `json:"previous_project_id"`
		Current  string `json:"current_project_id"`
	}
	if httpx.DecodeJSON(r, &req) != nil {
		httpx.WriteError(w, http.StatusBadRequest, "invalid backup project request")
		return
	}
	policy, err := s.store.ReconcileDatabaseBackupProject(r.Context(), principal, r.PathValue("id"), req.Policy, req.Previous, req.Current)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	httpx.WriteJSON(w, http.StatusOK, map[string]any{"policy": policy})
}
