package api

import (
	"context"
	"net/http"
	"reflect"
	"time"

	"fugue/internal/appmail"
	"fugue/internal/httpx"
)

func (s *Server) handleGetAppMailDNS(w http.ResponseWriter, r *http.Request) {
	app, ok := s.appMailAuthorized(w, r, false)
	if !ok {
		return
	}
	binding, err := s.appMail.GetAppMailBinding(app.ID)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	host, hostErr := appmail.Hostname(app, s.appBaseDomain)
	if hostErr != nil || binding.Hostname != host || binding.TenantID != app.TenantID || binding.ProjectID != app.ProjectID {
		httpx.WriteError(w, 409, "mail binding no longer matches application ownership and route")
		return
	}
	cfg, err := s.appMail.GetMailPlatformConfig()
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if err = appmail.ValidateDNSConfig(cfg); err != nil {
		httpx.WriteError(w, 500, "mail DNS policy is invalid")
		return
	}
	status := "inactive"
	records := []appmail.DNSRecordObservation{}
	if cfg.Enabled && binding.State == "active" && app.Status.Phase != "deleted" && app.Status.Phase != "deleting" && app.Status.Phase != "disabled" {
		rules, ruleErr := appmail.DNSRules(cfg, binding, binding.ProviderDNSRecords)
		if ruleErr != nil {
			httpx.WriteError(w, 409, "mail DNS policy conflicts with provider requirements")
			return
		}
		lookup := s.mailDNSLookup
		if lookup == nil {
			lookup = appmail.LookupDNS
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		records, status = appmail.ObserveDNS(ctx, host, rules, lookup)
		cancel()
	}
	// Queries are observations, never authority. Discard results when ownership,
	// intent or the DNS policy changed while the resolver was in flight.
	current, currentErr := s.appMail.GetApp(app.ID)
	saved, savedErr := s.appMail.GetAppMailBinding(app.ID)
	policy, policyErr := s.appMail.GetMailPlatformConfig()
	currentHost, routeErr := appmail.Hostname(current, s.appBaseDomain)
	if currentErr != nil || savedErr != nil || policyErr != nil || routeErr != nil || currentHost != host || current.TenantID != app.TenantID || current.ProjectID != app.ProjectID || current.Status.Phase != app.Status.Phase || !sameAppMailBinding(saved, binding) || policy.Enabled != cfg.Enabled || !reflect.DeepEqual(policy.DNSRecords, cfg.DNSRecords) || !reflect.DeepEqual(policy.AppDNSRecords[app.ID], cfg.AppDNSRecords[app.ID]) {
		httpx.WriteError(w, 409, "mail DNS intent changed during observation; refresh")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, 200, map[string]any{"app_id": app.ID, "generation": binding.Generation, "hostname": host, "checked_at": time.Now().UTC(), "status": status, "records": records})
}
