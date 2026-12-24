package api

import (
	"net/http"
	"reflect"
	"slices"
	"strings"
	"time"

	"fugue/internal/httpx"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/store"
)

func (cfg applicationDomainConfig) siteEligibility(app model.App) string {
	if app.Route == nil || cfg.AppBaseDomain == "" || model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix) != "/" {
		return "not_platform_root"
	}
	host := app.Route.Hostname
	label, ok := strings.CutSuffix(host, "."+cfg.AppBaseDomain)
	if !ok || !appRouteLabelPattern.MatchString(label) {
		return "not_platform_root"
	}
	// Google normalizes www to the parent domain.
	if label == "www" || !cfg.isPlatformOwnedDomainBinding(host) {
		return "shared_or_reserved"
	}
	if app.Status.Phase == "disabled" || app.Status.Phase == "deleted" || app.Status.Phase == "deleting" {
		return "inactive"
	}
	return "eligible"
}

type siteRecordView struct {
	ID     string `json:"id"`
	Value  string `json:"value"`
	Status string `json:"status"`
}

func (s *Server) handleAppSiteVerifications(w http.ResponseWriter, r *http.Request) {
	principal := mustPrincipal(r)
	write := r.Method == http.MethodPost || r.Method == http.MethodDelete
	scope := "app.read"
	if write {
		scope = "app.write"
	}
	if !principal.IsPlatformAdmin() && !principal.HasScope(scope) {
		httpx.WriteError(w, 403, "missing "+scope+" scope")
		return
	}
	app, ok := s.loadAuthorizedAppMetadata(w, r, principal)
	if !ok {
		return
	}
	eligibility := s.legacyApplicationDomains().siteEligibility(app)
	host := ""
	if app.Route != nil {
		host = app.Route.Hostname
	}
	if write {
		var req struct {
			ExpectedHostname string `json:"expected_hostname"`
			Value            string `json:"value"`
		}
		action := "app.site_verification.remove"
		removeID := r.PathValue("verification_id")
		if r.Method == http.MethodPost {
			action = "app.site_verification.add"
			r.Body = http.MaxBytesReader(w, r.Body, 1024)
			if httpx.DecodeJSON(r, &req) != nil || req.ExpectedHostname == "" {
				httpx.WriteError(w, 400, "expected_hostname and a Google verification TXT value are required")
				return
			}
			if eligibility != "eligible" || req.ExpectedHostname != host {
				httpx.WriteError(w, 409, "refresh the application and select its exclusive platform hostname")
				return
			}
		}
		if err := s.store.ChangeSiteVerification(r.Context(), app, req.Value, removeID); err != nil {
			s.writeStoreError(w, err)
			return
		}
		s.appendAudit(principal, action, "app", app.ID, app.TenantID, map[string]string{"hostname": host, "verification_id": removeID})
	}
	rows, shared, err := s.store.SiteVerifications(r.Context(), app)
	if err != nil {
		s.writeStoreError(w, err)
		return
	}
	if shared && eligibility == "eligible" {
		eligibility = "shared_or_reserved"
	}
	records := make([]siteRecordView, 0, len(rows))
	if len(rows) > 0 {
		answers := s.siteAnswers(r.Context(), host)
		// Observations cannot be reused after a change of ownership or intent.
		current, err := s.store.GetAppMetadata(app.ID)
		if err != nil || current.ProjectID != app.ProjectID || current.TenantID != app.TenantID || current.Route == nil || current.Route.Hostname != host || current.Status.Phase != app.Status.Phase {
			s.writeStoreError(w, store.ErrConflict)
			return
		}
		latest, stillShared, err := s.store.SiteVerifications(r.Context(), current)
		if err != nil || stillShared != shared || !reflect.DeepEqual(rows, latest) {
			s.writeStoreError(w, store.ErrConflict)
			return
		}
		for _, v := range rows {
			records = append(records, siteRecordView{v.ID, v.Value, answers.status(v)})
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	httpx.WriteJSON(w, 200, map[string]any{"hostname": host, "eligibility": eligibility, "records": records, "checked_at": time.Now().UTC()})
}

// Use only the captured app, route and DNS inputs. Unrelated route, mail and
// certificate records are never replaced. Recalculate the generation once.
func projectSiteVerifications(result *platformIntentProjectionResponse, business store.RouteBusinessSnapshot, apps map[string]model.App, cfg applicationDomainConfig) error {
	changed := false
	for _, v := range business.SiteVerifications {
		app, ok := apps[v.AppID]
		if !ok || v.WithdrawnAt != nil || !v.Matches(app) || cfg.siteEligibility(app) != "eligible" {
			continue
		}
		if mergeSiteTXT(&result.Intent, v) {
			changed = true
		}
	}
	if !changed {
		return nil
	}
	result.Intent = platformconfig.NormalizePlatformIntent(result.Intent)
	gen, err := platformconfig.PlatformIntentGeneration(result.Intent)
	if err != nil {
		return err
	}
	result.Intent.Generation = gen
	result.RuntimeSnapshot.IntentGeneration = gen
	return nil
}

func mergeSiteTXT(intent *platformconfig.PlatformIntent, v store.SiteVerification) bool {
	root := false
	for _, r := range intent.Routes {
		if strings.HasSuffix(r.Hostname, "."+v.Hostname) {
			return false
		}
		if r.Hostname != v.Hostname {
			continue
		}
		if r.AppID != v.AppID || r.TenantID != v.TenantID || model.NormalizeAppRoutePathPrefix(r.PathPrefix) != "/" {
			return false
		}
		root = true
	}
	if !root {
		return false
	}
	var txt *platformconfig.DNSIntent
	assigned := false
	for i := range intent.DNS {
		r := &intent.DNS[i]
		if strings.HasSuffix(r.Hostname, "."+v.Hostname) && (r.AppID != "" && r.AppID != v.AppID || r.TenantID != "" && r.TenantID != v.TenantID || r.Type == "NS") {
			return false
		}
		if r.Hostname != v.Hostname {
			continue
		}
		if r.Type == "CNAME" || r.Type == "NS" || r.AppID != "" && r.AppID != v.AppID || r.TenantID != "" && r.TenantID != v.TenantID {
			return false
		}
		if r.Type == "FUGUE_ROUTE" && r.AppID == v.AppID && r.TenantID == v.TenantID && r.RecordKind == model.EdgeDNSRecordKindPlatform {
			assigned = true
		}
		if r.Type == "TXT" {
			txt = r
		}
	}
	if !assigned || len(intent.DNS) >= 10000 && txt == nil {
		return false
	}
	if txt != nil {
		if len(txt.Values) >= 4096 || slices.Contains(txt.Values, v.Value) || txt.TTL > 86400 || len(txt.ValueExpirations) > 0 {
			return false
		}
		txt.Values = append(txt.Values, v.Value)
	} else {
		intent.DNS = append(intent.DNS, platformconfig.DNSIntent{Hostname: v.Hostname, AppID: v.AppID, TenantID: v.TenantID, Type: "TXT", Values: []string{v.Value}, TTL: 300, RecordKind: model.EdgeDNSRecordKindPlatform})
	}
	return true
}
