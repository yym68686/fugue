package api

import (
	"context"
	"net"
	"net/http"

	"fugue/internal/api/internal/appproxy"
	"fugue/internal/model"
)

func (s *Server) newApplicationProxy(transport http.RoundTripper) *appproxy.Proxy {
	deps := appproxy.Dependencies{
		ReservedHost:  s.isReservedAppHostname,
		AppBaseDomain: func() string { return s.appBaseDomain },
		OverlayStatus: s.overlayManagedAppStatusCached,
		RouteStatus: func(app model.App, runtimeID string) string {
			status, _ := edgeRouteStatus(app, runtimeID, true)
			return status
		},
		LookupIPAddr: func(ctx context.Context, host string) ([]net.IPAddr, error) {
			if s.dnsResolver == nil {
				return nil, nil
			}
			return s.dnsResolver.LookupIPAddr(ctx, host)
		},
		Transport: transport,
		Log:       s.log,
	}
	if s.store != nil {
		deps.LookupRoute = s.store.GetAppByRoute
	}
	return appproxy.New(deps)
}

func (s *Server) serviceURLForApp(ctx context.Context, app model.App) string {
	proxy := s.appProxy
	if proxy == nil {
		proxy = s.newApplicationProxy(nil)
	}
	return proxy.ServiceURL(ctx, app)
}
