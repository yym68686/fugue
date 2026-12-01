// Package projectrouting resolves and validates project-specific route declarations.
package projectrouting

import (
	"fmt"
	"sort"
	"strings"

	"fugue/internal/model"
	"fugue/internal/store/contract"
)

func CompileBindings(table model.ProjectRouteTable, apps []model.App) ([]model.ProjectRouteBinding, error) {
	return compileProjectRouteTableBindings(table, apps, true)
}

func TryCompileBindings(table model.ProjectRouteTable, apps []model.App) []model.ProjectRouteBinding {
	bindings, _ := compileProjectRouteTableBindings(table, apps, false)
	return bindings
}

func compileProjectRouteTableBindings(table model.ProjectRouteTable, apps []model.App, strict bool) ([]model.ProjectRouteBinding, error) {
	table = model.NormalizeProjectRouteTable(table)
	appByID := make(map[string]model.App, len(apps))
	appByService := make(map[string]model.App, len(apps)*2)
	for _, app := range apps {
		if strings.TrimSpace(app.ProjectID) != strings.TrimSpace(table.ProjectID) {
			continue
		}
		appByID[strings.TrimSpace(app.ID)] = app
		for _, key := range projectRouteAppServiceKeys(app) {
			if _, exists := appByService[key]; !exists {
				appByService[key] = app
			}
		}
	}

	domainsByName := make(map[string]model.ProjectRouteDomain, len(table.Domains))
	domainsByHost := make(map[string]model.ProjectRouteDomain, len(table.Domains))
	for _, domain := range table.Domains {
		normalized := model.NormalizeProjectRouteDomain(domain)
		if normalized.Name != "" {
			key := strings.ToLower(normalized.Name)
			if _, exists := domainsByName[key]; exists && strict {
				return nil, contract.ErrConflict
			}
			domainsByName[key] = normalized
		}
		if normalized.Hostname != "" {
			key := strings.ToLower(normalized.Hostname)
			if _, exists := domainsByHost[key]; exists && strict {
				return nil, contract.ErrConflict
			}
			domainsByHost[key] = normalized
		}
	}

	bindings := make([]model.ProjectRouteBinding, 0)
	seenRoutes := make(map[string]struct{})
	for _, entrypoint := range table.Entrypoints {
		entrypoint = model.NormalizeProjectRouteEntrypoint(entrypoint)
		domain, ok := resolveProjectRouteEntrypointDomain(entrypoint.Domain, table.Domains, domainsByName, domainsByHost)
		if !ok {
			if strict {
				return nil, contract.ErrInvalidInput
			}
			continue
		}
		for _, route := range entrypoint.Routes {
			app, ok := resolveProjectRouteApp(route, appByID, appByService)
			if !ok {
				if strict {
					return nil, contract.ErrNotFound
				}
				continue
			}
			servicePort := model.AppPublicServicePort(app.Spec)
			if servicePort <= 0 && app.Route != nil {
				servicePort = app.Route.ServicePort
			}
			if servicePort <= 0 {
				if strict {
					return nil, contract.ErrInvalidInput
				}
				continue
			}
			pathPrefix := route.PathPrefix
			routeKey := strings.ToLower(domain.Hostname) + "\x00" + strings.ToLower(pathPrefix)
			if _, exists := seenRoutes[routeKey]; exists {
				if strict {
					return nil, contract.ErrConflict
				}
				continue
			}
			seenRoutes[routeKey] = struct{}{}
			serviceName := strings.TrimSpace(route.Service)
			if serviceName == "" {
				serviceName = app.Name
			}
			bindings = append(bindings, model.ProjectRouteBinding{
				Hostname:       domain.Hostname,
				PathPrefix:     pathPrefix,
				PublicURL:      model.AppRoutePublicURL(domain.Hostname, pathPrefix),
				DomainName:     domain.Name,
				EntrypointName: entrypoint.Name,
				Service:        serviceName,
				AppID:          app.ID,
				AppName:        app.Name,
				ServicePort:    servicePort,
				TLS:            domain.TLS,
				StripPrefix:    route.StripPrefix,
				Rewrite:        strings.TrimSpace(route.Rewrite),
			})
		}
	}
	sort.SliceStable(bindings, func(i, j int) bool {
		if bindings[i].Hostname != bindings[j].Hostname {
			return bindings[i].Hostname < bindings[j].Hostname
		}
		if bindings[i].PathPrefix != bindings[j].PathPrefix {
			return bindings[i].PathPrefix < bindings[j].PathPrefix
		}
		return bindings[i].AppName < bindings[j].AppName
	})
	return bindings, nil
}

func resolveProjectRouteEntrypointDomain(raw string, domains []model.ProjectRouteDomain, byName, byHost map[string]model.ProjectRouteDomain) (model.ProjectRouteDomain, bool) {
	raw = strings.TrimSpace(raw)
	if raw != "" {
		if domain, ok := byName[strings.ToLower(raw)]; ok && domain.Hostname != "" {
			return domain, true
		}
		if domain, ok := byHost[strings.ToLower(raw)]; ok && domain.Hostname != "" {
			return domain, true
		}
		normalized := model.NormalizeProjectRouteDomain(model.ProjectRouteDomain{Hostname: raw})
		if normalized.Hostname != "" {
			return normalized, true
		}
	}
	if len(domains) == 1 {
		domain := model.NormalizeProjectRouteDomain(domains[0])
		return domain, domain.Hostname != ""
	}
	return model.ProjectRouteDomain{}, false
}

func resolveProjectRouteApp(route model.ProjectRouteEntrypointRoute, byID, byService map[string]model.App) (model.App, bool) {
	if appID := strings.TrimSpace(route.AppID); appID != "" {
		app, ok := byID[appID]
		return app, ok
	}
	if service := strings.TrimSpace(route.Service); service != "" {
		app, ok := byService[strings.ToLower(service)]
		return app, ok
	}
	return model.App{}, false
}

func projectRouteAppServiceKeys(app model.App) []string {
	keys := []string{strings.ToLower(strings.TrimSpace(app.Name))}
	if source := model.AppOriginSource(app); source != nil {
		if service := strings.TrimSpace(source.ComposeService); service != "" {
			keys = append(keys, strings.ToLower(service))
		}
	}
	return keys
}

// FindApp resolves the longest matching prefix from the caller's active apps.
func FindApp(apps []model.App, tables []model.ProjectRouteTable, hostname, requestPath string, exact bool) (model.App, bool) {
	hostname = normalizeHostname(hostname)
	requestPath = model.NormalizeAppRoutePathPrefix(requestPath)
	appByID := make(map[string]model.App, len(apps))
	appsByProject := make(map[string][]model.App)
	for _, app := range apps {
		appByID[strings.TrimSpace(app.ID)] = app
		appsByProject[strings.TrimSpace(app.ProjectID)] = append(appsByProject[strings.TrimSpace(app.ProjectID)], app)
	}
	var (
		best    model.ProjectRouteBinding
		bestLen int
		matched bool
	)
	for _, table := range tables {
		for _, binding := range TryCompileBindings(table, appsByProject[strings.TrimSpace(table.ProjectID)]) {
			if !strings.EqualFold(normalizeHostname(binding.Hostname), hostname) {
				continue
			}
			prefix := model.NormalizeAppRoutePathPrefix(binding.PathPrefix)
			if exact {
				if prefix != requestPath {
					continue
				}
			} else if !routePathPrefixMatches(prefix, requestPath) {
				continue
			}
			if !matched || len(prefix) > bestLen {
				best = binding
				bestLen = len(prefix)
				matched = true
			}
		}
	}
	if !matched {
		return model.App{}, false
	}
	app, ok := appByID[strings.TrimSpace(best.AppID)]
	return app, ok
}

func SortTables(tables []model.ProjectRouteTable) {
	sort.SliceStable(tables, func(i, j int) bool {
		if tables[i].CreatedAt.Equal(tables[j].CreatedAt) {
			return tables[i].ProjectID < tables[j].ProjectID
		}
		return tables[i].CreatedAt.Before(tables[j].CreatedAt)
	})
}

// Isolate a hostname for a read-only comparison against its actual saved
// intent. Resolve aliases and the implicit single-domain case BEFORE
// filtering: deleting the other domains first would misassign an unnamed
// entrypoint. Never persist this projected view as the entire project table.
func ForHost(table model.ProjectRouteTable, host string) (model.ProjectRouteTable, error) {
	table = model.NormalizeProjectRouteTable(table)
	if host == "" || host != strings.ToLower(strings.TrimSpace(host)) {
		return model.ProjectRouteTable{}, contract.ErrInvalidInput
	}
	byName, byHost := map[string]model.ProjectRouteDomain{}, map[string]model.ProjectRouteDomain{}
	out := model.ProjectRouteTable{ProjectID: table.ProjectID, TenantID: table.TenantID}
	for _, d := range table.Domains {
		name := strings.ToLower(d.Name)
		if name != "" {
			if prev, exists := byName[name]; exists && (prev.Hostname == host || d.Hostname == host) {
				return out, contract.ErrConflict
			}
			byName[name] = d
		}
		if d.Hostname != "" {
			if _, exists := byHost[d.Hostname]; exists && d.Hostname == host {
				return out, contract.ErrConflict
			}
			byHost[d.Hostname] = d
		}
	}
	for _, ep := range table.Entrypoints {
		d, ok := resolveProjectRouteEntrypointDomain(ep.Domain, table.Domains, byName, byHost)
		if !ok || d.Hostname != host {
			continue
		}
		// Freeze the already-resolved hostname, not its mutable alias.
		ep.Domain = host
		out.Entrypoints = append(out.Entrypoints, ep)
	}
	if d, ok := byHost[host]; ok {
		d.Name = host
		out.Domains = []model.ProjectRouteDomain{d}
	}
	return out, nil
}

func routePathPrefixMatches(prefix, requestPath string) bool {
	prefix = model.NormalizeAppRoutePathPrefix(prefix)
	requestPath = model.NormalizeAppRoutePathPrefix(requestPath)
	if prefix == "/" {
		return true
	}
	return requestPath == prefix || strings.HasPrefix(requestPath, prefix+"/")
}

func normalizeHostname(hostname string) string {
	return strings.Trim(strings.TrimSpace(strings.ToLower(hostname)), ".")
}

// LegacyTable projects the older per-app configuration as a read-only table.
func LegacyTable(project model.Project, apps []model.App) model.ProjectRouteTable {
	domains := make([]model.ProjectRouteDomain, 0)
	domainNamesByHost := make(map[string]string)
	entrypointByDomain := make(map[string]int)
	entrypoints := make([]model.ProjectRouteEntrypoint, 0)
	for _, app := range apps {
		if app.Route == nil || strings.TrimSpace(app.Route.Hostname) == "" {
			continue
		}
		route := model.NormalizeAppRoute(*app.Route)
		hostname := strings.TrimSpace(strings.ToLower(route.Hostname))
		domainName := domainNamesByHost[hostname]
		if domainName == "" {
			domainName = strings.TrimSpace(route.DomainName)
			if domainName == "" {
				domainName = fmt.Sprintf("legacy-%d", len(domains)+1)
			}
			domainNamesByHost[hostname] = domainName
			domains = append(domains, model.ProjectRouteDomain{
				Name:     domainName,
				Hostname: hostname,
				Host:     hostname,
				TLS:      "auto",
			})
		}
		entrypointIndex, ok := entrypointByDomain[domainName]
		if !ok {
			entrypointName := strings.TrimSpace(route.EntrypointName)
			if entrypointName == "" {
				entrypointName = domainName
			}
			entrypoints = append(entrypoints, model.ProjectRouteEntrypoint{
				Name:   entrypointName,
				Domain: domainName,
			})
			entrypointIndex = len(entrypoints) - 1
			entrypointByDomain[domainName] = entrypointIndex
		}
		entrypoints[entrypointIndex].Routes = append(entrypoints[entrypointIndex].Routes, model.ProjectRouteEntrypointRoute{
			Path:       route.PathPrefix,
			PathPrefix: route.PathPrefix,
			Service:    app.Name,
			AppID:      app.ID,
		})
	}
	return model.NormalizeProjectRouteTable(model.ProjectRouteTable{
		TenantID:    project.TenantID,
		ProjectID:   project.ID,
		Domains:     domains,
		Entrypoints: entrypoints,
		Legacy:      true,
		CreatedAt:   project.CreatedAt,
		UpdatedAt:   project.UpdatedAt,
	})
}
