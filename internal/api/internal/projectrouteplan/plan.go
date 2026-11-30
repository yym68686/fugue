package projectrouteplan

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"fugue/internal/api/internal/applicationdns"
	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/projectrouting"
	"fugue/internal/store/contract"
)

var ErrDomainNotReady = errors.New("hostname must have a verified DNS and ready TLS binding")
var ErrOwnerPath = errors.New("at least one effective path must continue serving the hostname owner")

func ValidEdit(edit model.ProjectHostRouteEdit) bool {
	seen := make(map[string]bool)
	add := func(path string) bool {
		key := strings.ToLower(path)
		if path == "" || len(path) > 1024 || strings.ContainsAny(path, "*?#%\\ \t\r\n") || model.NormalizeAppRoutePathPrefix(path) != path || seen[key] {
			return false
		}
		seen[key] = true
		return true
	}
	for path, app := range edit.Paths {
		if app == "" || len(app) > 256 || app != strings.TrimSpace(app) || !add(path) {
			return false
		}
	}
	for _, path := range edit.RemovePaths {
		if !add(path) {
			return false
		}
	}
	return len(seen) > 0 && len(seen) <= 64
}

func Build(in contract.ProjectHostRouteInputs, edit model.ProjectHostRouteEdit) (model.ProjectHostRoutePlan, model.ProjectRouteTable, bool, error) {
	var plan model.ProjectHostRoutePlan
	domain := in.Domain
	apps := make(map[string]model.App, len(in.Apps))
	inherited := map[string]string{"/": domain.AppID}
	for _, app := range in.Apps {
		if app.TenantID != in.Project.TenantID || app.ProjectID != in.Project.ID {
			continue
		}
		apps[app.ID] = app
		if app.Route != nil && applicationdns.NormalizeHostname(app.Route.Hostname) == edit.Hostname {
			path := model.NormalizeAppRoutePathPrefix(app.Route.PathPrefix)
			if path == "/" && app.ID != domain.AppID || inherited[path] != "" && inherited[path] != app.ID {
				return plan, in.Table, false, contract.ErrConflict
			}
			inherited[path] = app.ID
		}
	}
	if domain.Hostname != edit.Hostname || domain.TenantID != in.Project.TenantID || apps[domain.AppID].ID == "" {
		return plan, in.Table, false, contract.ErrNotFound
	}
	if domain.Status != model.AppDomainStatusVerified || domain.DNSStatus != model.AppDomainDNSStatusReady || domain.TLSStatus != model.AppDomainTLSStatusReady {
		return plan, in.Table, false, ErrDomainNotReady
	}
	var dnsIdentity any
	if domain.DNSMode == model.AppDomainDNSModeManaged {
		record := in.DNS
		app, ok := applicationdns.ResolveIntentApp(record, apps)
		if in.Zone.Status != model.HostedZoneStatusActive || in.Zone.TenantID != domain.TenantID ||
			!ok || app.ID != domain.AppID || record.Status != model.DNSRecordStatusActive || record.Type != model.DNSRecordTypeFUGUEAPP ||
			record.Source != model.DNSRecordSourceAppDomain || record.SourceRefType != model.DNSRecordSourceRefTypeAppDomain || record.SourceRefID != domain.Hostname ||
			applicationdns.NormalizeHostname(record.FQDN) != domain.Hostname {
			return plan, in.Table, false, ErrDomainNotReady
		}
		dnsIdentity = []any{record.ID, record.TTL, record.Values, record.FlattenIPv4Policy, record.FlattenIPv6Policy, record.FlattenTTLPolicy, record.FlattenFallbackPolicy}
	}
	for _, id := range edit.Paths {
		app, ok := apps[id]
		if !ok {
			return plan, in.Table, false, contract.ErrNotFound
		}
		if app.Spec.Replicas < 1 {
			return plan, in.Table, false, fmt.Errorf("%w: target application is not enabled", contract.ErrInvalidInput)
		}
	}
	// App primary routes and domain claims already project independently.
	// Do not persist the synthetic project route view; that could override
	// routes belonging to other hostnames.
	current := model.NormalizeProjectRouteTable(in.Table)
	current.ProjectID, current.TenantID = in.Project.ID, in.Project.TenantID
	original, err := projectrouting.CompileBindings(current, in.Apps)
	if err != nil {
		return plan, in.Table, false, err
	}
	before := projectHostEffectiveRoutes(edit.Hostname, inherited, original)
	next := model.NormalizeProjectRouteTable(current)
	names := map[string]string{}
	for _, d := range next.Domains {
		if d.Name != "" {
			names[strings.ToLower(d.Name)] = applicationdns.NormalizeHostname(d.Hostname)
		}
	}
	remove := make(map[string]bool)
	for _, path := range edit.RemovePaths {
		remove[path] = true
	}
	for path := range edit.Paths {
		remove[path] = true
	}
	changed := false
	for i := range next.Entrypoints {
		ep := &next.Entrypoints[i]
		host := names[strings.ToLower(ep.Domain)]
		if host == "" {
			host = applicationdns.NormalizeHostname(ep.Domain)
		}
		if host == "" && len(next.Domains) == 1 {
			host = applicationdns.NormalizeHostname(next.Domains[0].Hostname)
		}
		if host != edit.Hostname {
			continue
		}
		ep.Routes = slices.DeleteFunc(ep.Routes, func(route model.ProjectRouteEntrypointRoute) bool {
			if !remove[route.PathPrefix] {
				return false
			}
			if target, set := edit.Paths[route.PathPrefix]; set && target == route.AppID && !route.StripPrefix && route.Rewrite == "" {
				delete(remove, route.PathPrefix)
				return false
			}
			changed = true
			return true
		})
	}
	var additions []model.ProjectRouteEntrypointRoute
	for _, path := range slices.Sorted(maps.Keys(edit.Paths)) {
		if remove[path] {
			additions = append(additions, model.ProjectRouteEntrypointRoute{PathPrefix: path, AppID: edit.Paths[path]})
		}
	}
	if len(additions) != 0 {
		// A domain alias may itself equal a hostname. Refuse to create a
		// route through an alias that resolves to some other domain.
		if host, ok := names[edit.Hostname]; ok && host != edit.Hostname {
			return plan, in.Table, false, contract.ErrConflict
		}
		next.Entrypoints = append(next.Entrypoints, model.ProjectRouteEntrypoint{Name: edit.Hostname, Domain: edit.Hostname, Routes: additions})
		changed = true
	}
	bindings, err := projectrouting.CompileBindings(next, in.Apps)
	if err != nil {
		return plan, in.Table, false, err
	}
	after := projectHostEffectiveRoutes(edit.Hostname, inherited, bindings)
	if !slices.Contains(slices.Collect(maps.Values(after)), domain.AppID) {
		return plan, in.Table, false, ErrOwnerPath
	}
	// Only the reviewed hostname is the compare-and-swap unit. The store
	// serializes this write with whole-table writers and the updated table
	// above is built from that locked, current input (never the plan's old
	// table). In particular a rollback cannot restore another host's rows.
	scoped, err := projectrouting.ForHost(current, edit.Hostname)
	if err != nil {
		return plan, in.Table, false, err
	}
	hostBindings := func(all []model.ProjectRouteBinding) []model.ProjectRouteBinding {
		var out []model.ProjectRouteBinding
		for _, b := range all {
			if applicationdns.NormalizeHostname(b.Hostname) == edit.Hostname {
				out = append(out, b)
			}
		}
		return out
	}
	id, err := platformconfig.Digest([]any{"project-host-routes-v2", in.Project.ID, in.Project.TenantID, scoped.Domains, scoped.Entrypoints, hostBindings(original), hostBindings(bindings), edit, inherited, domain.AppID, domain.DNSMode, domain.DNSZoneID, domain.DNSRecordID, domain.RouteTarget, domain.CreatedAt, dnsIdentity})
	plan = model.ProjectHostRoutePlan{PlanID: id, ProjectID: in.Project.ID, Edit: edit, HostnameOwnerAppID: domain.AppID, Before: before, After: after, State: "planned"}
	return plan, next, changed, err
}

func projectHostEffectiveRoutes(host string, inherited map[string]string, bindings []model.ProjectRouteBinding) map[string]string {
	out := maps.Clone(inherited)
	for _, b := range bindings {
		if applicationdns.NormalizeHostname(b.Hostname) == host {
			out[b.PathPrefix] = b.AppID
		}
	}
	return out
}
