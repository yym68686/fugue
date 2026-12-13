package api

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"fugue/internal/api/internal/appproxy"
	"fugue/internal/model"
)

const routeServiceConcurrency = 8

type routeProjectionStats struct {
	safety                                               *trafficSafetySnapshot
	apps, routes, hosts, services, queries, hits, legacy int
	advance                                              func(string)
}

func (p *routeProjectionStats) phase(name string) {
	if p.advance != nil {
		p.advance(name)
	}
}

// Only active routes whose readiness checks have passed need a service host.
// Keep the host stable for the whole snapshot, even when the shared TTL expires.
func (s *Server) resolveRouteServices(ctx context.Context, bindings []model.EdgeRouteBinding, apps map[string]model.App, stats *routeProjectionStats) error {
	type service struct {
		names   appproxy.ServiceNames
		host    string
		queries int
		cached  bool
	}
	unique := make(map[appproxy.ServiceNames]int)
	services := make([]service, 0, len(apps))
	indices := make([]int, len(bindings))
	for i := range bindings {
		if err := ctx.Err(); err != nil {
			return err
		}
		b := &bindings[i]
		if b.Status != model.EdgeRouteStatusActive || b.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService {
			continue
		}
		app, ok := apps[strings.TrimSpace(b.AppID)]
		if !ok || app.TenantID != b.TenantID {
			return errors.New("route service identity changed during projection")
		}
		names := appproxy.NamesForApp(app)
		index, ok := unique[names]
		if !ok {
			index = len(services)
			unique[names] = index
			services = append(services, service{names: names})
		}
		indices[i] = index + 1
	}
	stats.services = len(services)
	if len(services) == 0 {
		return ctx.Err()
	}
	proxy := s.appProxy
	if proxy == nil {
		proxy = s.newApplicationProxy(nil)
	}
	var next atomic.Int64
	var workers sync.WaitGroup
	for range min(routeServiceConcurrency, len(services)) {
		workers.Go(func() {
			for ctx.Err() == nil {
				i := int(next.Add(1) - 1)
				if i >= len(services) {
					return
				}
				svc := &services[i]
				var err error
				svc.host, svc.queries, svc.cached, err = proxy.ResolveServiceHost(ctx, svc.names)
				if err != nil {
					svc.host = ""
					return
				}
			}
		})
	}
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, svc := range services {
		if svc.host == "" {
			return errors.New("route service hostname unavailable")
		}
		stats.queries += svc.queries
		if svc.cached {
			stats.hits++
		}
		if svc.host != svc.names.Primary {
			stats.legacy++
		}
	}
	for i, index := range indices {
		if index == 0 {
			continue
		}
		bindings[i].UpstreamURL = "http://" + services[index-1].host + ":" + strconv.Itoa(bindings[i].ServicePort)
	}
	return nil
}
