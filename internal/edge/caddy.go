package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"fugue/internal/model"
	"fugue/internal/proxyproto"
	"fugue/internal/routeproof"
	"fugue/internal/tlscertificate"
)

const (
	edgeClientProtocolHeader      = "X-Fugue-Edge-Client-Protocol"
	caddyConfigReapplyInterval    = 5 * time.Minute
	caddySharedTLSRefreshInterval = time.Hour
	defaultCaddyDataDir           = "/data/caddy"
	defaultCaddyIssuerStorage     = "acme-v02.api.letsencrypt.org-directory"

	caddyTLSModeOff            = "off"
	caddyTLSModeInternal       = "internal"
	caddyTLSModePublicOnDemand = "public-on-demand"
	caddyTLSModeSharedOnly     = "shared-only"
)

func (s *Service) applyCurrentCaddyConfig(ctx context.Context) error {
	if !s.Config.CaddyEnabled {
		return nil
	}
	bundle, ok := s.Bundle()
	if !ok {
		return nil
	}
	configSignature, err := s.applyCaddyConfigOnly(ctx, bundle)
	if err != nil {
		return err
	}
	s.scheduleCurrentCaddyWarmup(bundle, configSignature)
	return nil
}

func (s *Service) applyCaddyConfig(ctx context.Context, bundle model.EdgeRouteBundle) error {
	configSignature, err := s.applyCaddyConfigOnly(ctx, bundle)
	if err != nil {
		return err
	}
	s.warmCurrentCaddyConfig(ctx, bundle, configSignature)
	return nil
}

func (s *Service) applyCaddyConfigOnly(ctx context.Context, bundle model.EdgeRouteBundle) (string, error) {
	if !s.Config.CaddyEnabled {
		return "", nil
	}
	if s.RouteBundleSource.RequireListenerPreparation {
		if err := s.checkWorkerListenerPreparation(bundle); err != nil {
			return "", err
		}
	}
	version := strings.TrimSpace(bundle.Version)
	if version == "" {
		version = "unknown"
	}
	inputs := s.caddyInputs(bundle)
	configSignature, err := s.caddyInputSignature(inputs)
	if err != nil {
		s.recordCaddyApply(version, 0, "", err)
		return "", err
	}
	if s.needsCaddyApply(configSignature) {
		configBody, routeCount, err := s.renderCaddyConfig(inputs)
		if err != nil {
			s.recordCaddyApply(version, 0, configSignature, err)
			return "", err
		}
		endpoint, err := s.caddyAdminEndpoint("/load")
		if err != nil {
			s.recordCaddyApply(version, 0, configSignature, err)
			return "", err
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(configBody))
		if err != nil {
			err = fmt.Errorf("build caddy config request: %w", err)
			s.recordCaddyApply(version, 0, configSignature, err)
			return "", err
		}
		req.Header.Set("Content-Type", "application/json")
		s.mu.Lock()
		changed := strings.TrimSpace(s.metrics.CaddyAppliedSignature) != strings.TrimSpace(configSignature)
		s.mu.Unlock()
		if changed {
			req.Header.Set("Cache-Control", "must-revalidate")
		}
		// Building a configuration can outlive the selected preparation.
		if s.RouteBundleSource.RequireListenerPreparation {
			if err := s.checkWorkerListenerPreparation(bundle); err != nil {
				return "", err
			}
		}
		resp, err := s.HTTPClient.Do(req)
		if err != nil {
			err = fmt.Errorf("apply caddy config: %w", err)
			s.recordCaddyApply(version, 0, configSignature, err)
			return "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			err = fmt.Errorf("apply caddy config returned status %d", resp.StatusCode)
			s.recordCaddyApply(version, 0, configSignature, err)
			return "", err
		}
		s.recordCaddyApply(version, routeCount, configSignature, nil)
		if s.Logger != nil {
			s.Logger.Printf("edge caddy config applied; version=%s hosts=%d listen=%s tls_mode=%s proxy=%s", version, routeCount, strings.TrimSpace(s.Config.CaddyListenAddr), s.normalizedCaddyTLSMode(), caddyProxyDialAddress(s.Config.CaddyProxyListenAddr))
		}
	} else {
		s.recordCaddyEquivalentVersion(version, configSignature)
	}
	return configSignature, nil
}

func (s *Service) warmCurrentCaddyConfig(ctx context.Context, bundle model.EdgeRouteBundle, configSignature string) {
	version := strings.TrimSpace(bundle.Version)
	if version == "" {
		version = "unknown"
	}
	if err := s.maybeWarmupCurrentCaddyTLS(ctx, bundle, configSignature); err != nil && s.Logger != nil {
		s.Logger.Printf("edge caddy TLS warmup failed; version=%s error=%s", version, s.redact(err.Error()))
	}
	if err := s.maybeWarmupCurrentEdgeCache(ctx, bundle, configSignature); err != nil && s.Logger != nil {
		s.Logger.Printf("edge cache warmup failed; version=%s error=%s", version, s.redact(err.Error()))
	}
}

func (s *Service) scheduleCurrentCaddyWarmup(bundle model.EdgeRouteBundle, configSignature string) {
	if s == nil || !s.Config.CaddyEnabled || strings.TrimSpace(configSignature) == "" {
		return
	}
	tlsWarmupSignature := s.caddyTLSWarmupSignature(bundle, configSignature)
	cacheWarmupSignature := s.edgeCacheWarmupSignature(bundle, configSignature)
	tlsWarmupNeeded := tlsWarmupSignature != "" && s.needsCaddyWarmup(tlsWarmupSignature)
	cacheWarmupNeeded := cacheWarmupSignature != "" && s.needsEdgeCacheWarmup(cacheWarmupSignature)
	if cacheWarmupNeeded {
		_, cacheWarmupNeeded = s.cacheWarmupActivation()
	}
	if !tlsWarmupNeeded && !cacheWarmupNeeded {
		return
	}
	warmupIdentity := tlsWarmupSignature + "|" + cacheWarmupSignature

	s.caddyWarmupMu.Lock()
	if s.caddyWarmupIdentity == warmupIdentity && s.caddyWarmupDone != nil {
		select {
		case <-s.caddyWarmupDone:
		default:
			s.caddyWarmupMu.Unlock()
			return
		}
	}
	if s.caddyWarmupCancel != nil {
		s.caddyWarmupCancel()
	}
	previousDone := s.caddyWarmupDone
	s.caddyWarmupSequence++
	sequence := s.caddyWarmupSequence
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.caddyWarmupCancel = cancel
	s.caddyWarmupDone = done
	s.caddyWarmupIdentity = warmupIdentity
	s.caddyWarmupMu.Unlock()

	go func() {
		defer close(done)
		if previousDone != nil {
			select {
			case <-previousDone:
			case <-ctx.Done():
				return
			}
		}
		if ctx.Err() != nil || !s.caddyWarmupRunIsCurrent(sequence) || !s.bundleIsCurrent(bundle) {
			return
		}
		s.warmCurrentCaddyConfig(ctx, bundle, configSignature)
	}()
}

func (s *Service) caddyWarmupRunIsCurrent(sequence uint64) bool {
	if s == nil {
		return false
	}
	s.caddyWarmupMu.Lock()
	defer s.caddyWarmupMu.Unlock()
	return s.caddyWarmupSequence == sequence
}

func (s *Service) bundleIsCurrent(bundle model.EdgeRouteBundle) bool {
	if s == nil {
		return false
	}
	current, ok := s.Bundle()
	if !ok {
		return false
	}
	return strings.TrimSpace(current.Version) == strings.TrimSpace(bundle.Version) &&
		strings.TrimSpace(current.Generation) == strings.TrimSpace(bundle.Generation)
}

func (s *Service) cancelCurrentCaddyWarmup() {
	if s == nil {
		return
	}
	s.caddyWarmupMu.Lock()
	defer s.caddyWarmupMu.Unlock()
	if s.caddyWarmupCancel != nil {
		s.caddyWarmupCancel()
		s.caddyWarmupCancel = nil
	}
}

func (s *Service) needsCaddyApply(signature string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if strings.TrimSpace(s.metrics.CaddyAppliedSignature) != strings.TrimSpace(signature) {
		return true
	}
	if strings.TrimSpace(s.metrics.CaddyLastError) != "" {
		return true
	}
	if s.metrics.CaddyLastApplyAt == nil {
		return true
	}
	return time.Since(*s.metrics.CaddyLastApplyAt) >= caddyConfigReapplyInterval
}

// Fingerprint and render the same paths within one apply. Each subsequent
// apply rediscovers the files so a renewal is visible without a route change.
type caddyInputs struct {
	hosts        []string
	certificates []caddyCertificateFiles
}

type caddyCertificateFiles struct {
	host, cert, key, fingerprint string
}

func (s *Service) caddyInputs(bundle model.EdgeRouteBundle) caddyInputs {
	inputs := caddyInputs{hosts: s.uniqueBundleHosts(bundle)}
	mode := s.normalizedCaddyTLSMode()
	if mode == caddyTLSModePublicOnDemand || mode == caddyTLSModeSharedOnly {
		for _, host := range s.customDomainTLSHosts(bundle) {
			cert, key, fingerprint, ok := s.loadedCaddyTLSFiles(host)
			if ok {
				inputs.certificates = append(inputs.certificates, caddyCertificateFiles{host, cert, key, fingerprint})
			}
		}
	}
	return inputs
}

func (s *Service) buildCaddyConfig(bundle model.EdgeRouteBundle) ([]byte, int, error) {
	return s.renderCaddyConfig(s.caddyInputs(bundle))
}

func (s *Service) renderCaddyConfig(inputs caddyInputs) ([]byte, int, error) {
	if err := s.validateHTTP3(); err != nil {
		return nil, 0, err
	}
	adminURL, err := s.normalizedCaddyAdminURL()
	if err != nil {
		return nil, 0, err
	}
	listenAddr := strings.TrimSpace(s.Config.CaddyListenAddr)
	if listenAddr == "" {
		return nil, 0, fmt.Errorf("FUGUE_EDGE_CADDY_LISTEN_ADDR is required when caddy mode is enabled")
	}
	proxyDial := caddyProxyDialAddress(s.Config.CaddyProxyListenAddr)
	if proxyDial == "" {
		return nil, 0, fmt.Errorf("FUGUE_EDGE_PROXY_LISTEN_ADDR is required when caddy mode is enabled")
	}
	tlsMode := s.normalizedCaddyTLSMode()

	hosts := inputs.hosts
	responseHandlers := append(rejectedRouteProofResponseHandlers(), successfulProofResponse(""))
	if s.Config.CaddyHTTP3ExternalIngress {
		// Caddy matches handle_response before removing hop headers (including
		// Alt-Svc). Restore only the exact announcement authorized by the Worker
		// after copying the response. Ordinary application errors can match too.
		discovery := map[string]any{
			"match": map[string]any{"headers": map[string][]string{"Alt-Svc": {externalHTTP3Announcement}}},
			"routes": []any{map[string]any{"handle": []any{
				caddyAltSvcHeader(externalHTTP3Announcement),
				map[string]any{"handler": "copy_response"},
			}}},
		}
		responseHandlers = append([]any{successfulProofResponse(externalHTTP3Announcement), discovery}, responseHandlers...)
	}
	tcpRoutes := caddyProxyRoutes(hosts, proxyDial, responseHandlers, s.localHTTP3AdvertisePort())
	server := map[string]any{
		"listen":    []string{listenAddr},
		"protocols": caddyHTTPProtocols(),
		"routes":    tcpRoutes,
		"logs": map[string]any{
			"default_logger_name": "fugue_edge_access",
		},
	}
	if s.Config.CaddyProxyProtocolEnabled {
		listenerWrappers, err := s.caddyListenerWrappers(tlsMode)
		if err != nil {
			return nil, 0, err
		}
		server["listener_wrappers"] = listenerWrappers
	}
	apps := map[string]any{
		"http": map[string]any{
			"servers": map[string]any{
				"fugue_edge": server,
			},
		},
	}
	if httpListen := strings.TrimSpace(s.Config.CaddyHTTPListenAddr); httpListen != "" {
		if _, _, err := net.SplitHostPort(httpListen); err != nil || httpListen == listenAddr {
			return nil, 0, fmt.Errorf("invalid independent HTTP challenge listener")
		}
		httpServer := map[string]any{"listen": []string{httpListen}, "automatic_https": map[string]any{"disable": true}, "routes": []any{
			map[string]any{"match": []any{map[string]any{"path": []string{"/.well-known/acme-challenge/*"}}}, "handle": []any{map[string]any{"handler": "reverse_proxy", "upstreams": []any{map[string]string{"dial": proxyDial}}}}, "terminal": true},
			map[string]any{"handle": []any{map[string]any{"handler": "static_response", "status_code": 308, "headers": map[string][]string{"Location": {"https://{http.request.host}{http.request.uri}"}}}}, "terminal": true},
		}}
		if s.Config.CaddyProxyProtocolEnabled {
			wrappers, err := s.caddyListenerWrappers(caddyTLSModeOff)
			if err != nil {
				return nil, 0, err
			}
			httpServer["listener_wrappers"] = wrappers
		}
		apps["http"].(map[string]any)["servers"].(map[string]any)["fugue_http_challenges"] = httpServer
		server["automatic_https"] = map[string]any{"disable_redirects": true}
	}
	switch tlsMode {
	case caddyTLSModeOff:
		server["automatic_https"] = map[string]any{
			"disable": true,
		}
	case caddyTLSModeInternal:
		server["tls_connection_policies"] = []any{map[string]any{}}
		if len(hosts) > 0 {
			apps["tls"] = map[string]any{
				"automation": map[string]any{
					"policies": []any{
						map[string]any{
							"subjects": hosts,
							"issuers": []any{
								map[string]any{"module": "internal"},
							},
						},
					},
				},
			}
		}
	case caddyTLSModePublicOnDemand:
		askURL, err := s.normalizedCaddyTLSAskURL()
		if err != nil {
			return nil, 0, err
		}
		server["tls_connection_policies"] = []any{map[string]any{}}
		apps["tls"] = map[string]any{
			"automation": map[string]any{
				"policies": []any{
					map[string]any{"on_demand": true},
				},
				"on_demand": map[string]any{
					"permission": map[string]any{
						"module":   "http",
						"endpoint": askURL,
					},
				},
			},
		}
	case caddyTLSModeSharedOnly:
		// A certificate consumer has no issuance authority. Load the validated
		// shared material as unmanaged certificates, so a probe cannot start
		// ACME account registration, renewal or ARI refresh on this executor.
		server["tls_connection_policies"] = []any{map[string]any{}}
		server["automatic_https"] = map[string]any{"disable_certificates": true, "disable_redirects": true}
	default:
		return nil, 0, fmt.Errorf("FUGUE_EDGE_CADDY_TLS_MODE must be off, internal, public-on-demand, or shared-only")
	}
	loadFiles := make([]any, 0, 1)
	if certFile, keyFile := strings.TrimSpace(s.Config.CaddyStaticTLSCertFile), strings.TrimSpace(s.Config.CaddyStaticTLSKeyFile); certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, 0, fmt.Errorf("FUGUE_EDGE_CADDY_STATIC_TLS_CERT_FILE and FUGUE_EDGE_CADDY_STATIC_TLS_KEY_FILE must be configured together")
		}
		if tlsMode == caddyTLSModeOff {
			return nil, 0, fmt.Errorf("static Caddy TLS files require TLS mode to be internal or public-on-demand")
		}
		loadFiles = append(loadFiles, map[string]any{"certificate": certFile, "key": keyFile})
	}
	for _, file := range inputs.certificates {
		loadFiles = append(loadFiles, map[string]any{"certificate": file.cert, "key": file.key})
	}
	if len(loadFiles) > 0 {
		ensureCaddyTLSApp(apps)["certificates"] = map[string]any{"load_files": loadFiles}
	}
	if addr := s.Config.CaddyHTTP3ListenAddr; addr != "" {
		// A separate UDP-only server avoids advertising Caddy's private slot
		// port on TCP. The TCP PROXY listener wrapper never handles datagrams.
		servers := apps["http"].(map[string]any)["servers"].(map[string]any)
		servers["fugue_http3"] = map[string]any{
			"listen": []string{addr}, "protocols": []string{"h3"},
			"tls_connection_policies": server["tls_connection_policies"],
			"automatic_https":         map[string]any{"disable_certificates": true, "disable_redirects": true},
			"routes":                  caddyProxyRoutes(hosts, proxyDial, []any{successfulProofResponse("")}, ""), "logs": server["logs"],
		}
	}

	config := map[string]any{
		"admin": map[string]any{
			"listen": adminURL.Host,
		},
		"logging": map[string]any{
			"logs": map[string]any{
				"default": map[string]any{
					"encoder": caddySecretRedactionEncoder(),
					"exclude": []string{"http.log.access.fugue_edge_access"},
				},
				"fugue_edge_access": map[string]any{
					"writer": map[string]any{
						"output": "stdout",
					},
					"encoder": caddySecretRedactionEncoder(),
					"include": []string{"http.log.access.fugue_edge_access"},
				},
			},
		},
		"apps": apps,
	}
	data, err := json.Marshal(config)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal caddy config: %w", err)
	}
	return data, len(hosts), nil
}

func caddyAltSvcHeader(value string) map[string]any {
	return map[string]any{"handler": "headers", "response": map[string]any{
		"set": map[string][]string{"Alt-Svc": {value}}, "deferred": true,
	}}
}

func caddyProxyRoutes(hosts []string, proxyDial string, responseHandlers []any, advertisePort string) []any {
	// The pinned Caddy uses a case-sensitive fast path above 100 names.
	// Batch consecutive exact hosts below that threshold, leaving wildcard
	// matches at their original sorted positions. The Worker canonicalizes
	// exact request hosts. A wildcard must retain its literal route key.
	const batch = 100
	routes := make([]any, 0, len(hosts)/batch+3)
	for start := 0; start < len(hosts); {
		end := start + 1
		key := hosts[start]
		if !strings.ContainsAny(key, "*{") {
			for end < len(hosts) && end-start < batch && !strings.ContainsAny(hosts[end], "*{") {
				end++
			}
			key = "{http.request.host}"
		}
		routes = append(routes, map[string]any{
			"group":  "fugue_route_host",
			"match":  []any{map[string]any{"host": hosts[start:end]}},
			"handle": []any{map[string]any{"handler": "vars", "fugue_route_host": key, "fugue_matched": "yes"}},
		})
		start = end
	}
	if len(hosts) > 0 {
		handlers := make([]any, 0, 2)
		if advertisePort != "" {
			handlers = append(handlers, caddyAltSvcHeader(`h3=":`+advertisePort+`"; ma=60`))
		}
		handlers = append(handlers, map[string]any{
			"handler": "reverse_proxy",
			"upstreams": []any{
				map[string]string{"dial": proxyDial},
			},
			"handle_response": responseHandlers,
			"headers": map[string]any{
				"request": map[string]any{
					"set": map[string][]string{
						// The Worker authorizes the original authority, including when
						// the local transport uses TLS with a different server name.
						"Host":                            {"{http.request.hostport}"},
						edgeClientProtocolHeader:          {"{http.request.proto}"},
						"X-Fugue-Edge-Route-Host":         []string{"{http.vars.fugue_route_host}"},
						"X-Fugue-Edge-Client-Remote-Addr": []string{"{http.request.remote}"},
						"X-Forwarded-For":                 []string{"{http.request.remote.host}"},
						"X-Forwarded-Host":                []string{"{http.request.hostport}"},
						"X-Forwarded-Proto":               []string{"{http.request.scheme}"},
					},
				},
			},
		})
		routes = append(routes, map[string]any{
			"match":    []any{map[string]any{"vars": map[string][]string{"fugue_matched": {"yes"}}}},
			"handle":   handlers,
			"terminal": true,
		})
	}
	routes = append(routes, map[string]any{
		"handle": []any{
			map[string]any{
				"handler":     "static_response",
				"status_code": 404,
				"body":        "fugue route not found\n",
			},
		},
		"terminal": true,
	})

	return routes
}

// Connection is hop-by-hop: the worker's rejection cannot itself drain the
// observer's TLS connection through Caddy. Preserve the rejection status and
// make only rejected route-probe responses close gracefully at the TLS edge.
// Ordinary application errors are copied unchanged by the fallback route.
// Caddy writes Connection: close for this handler. HTTP/3 forbids that
// field, so leave the Worker response intact on the UDP server.
func rejectedRouteProofResponseHandlers() []any {
	return []any{map[string]any{
		"match": map[string]any{"status_code": []int{400, 404, 503}},
		"routes": []any{
			map[string]any{
				"match": []any{map[string]any{"header": map[string][]string{routeproof.RequestHeader: {"1"}}}},
				"handle": []any{map[string]any{
					"handler": "static_response", "status_code": "{http.reverse_proxy.status_code}",
					"headers": map[string][]string{"Cache-Control": {"no-store"}}, "close": true,
				}},
				"terminal": true,
			},
			map[string]any{"handle": []any{map[string]any{"handler": "copy_response"}}},
		},
	}}
}

// A request header alone must never suppress access logs. Only the Worker
// can complete a HEAD proof and return the nonce, digest and no-store response.
// All rejected probes and ordinary application responses keep their logs.
func successfulProofResponse(announcement string) map[string]any {
	headers := map[string][]string{
		routeproof.DigestHeader: {"sha256:*"}, routeproof.NonceHeader: {}, "Cache-Control": {"no-store"},
	}
	copyHandlers := []any{map[string]any{"handler": "copy_response"}}
	if announcement != "" {
		headers["Alt-Svc"] = []string{announcement}
		copyHandlers = append([]any{caddyAltSvcHeader(announcement)}, copyHandlers...)
	}
	return map[string]any{
		"match": map[string]any{"status_code": []int{http.StatusNoContent}, "headers": headers},
		"routes": []any{
			map[string]any{
				"match":  []any{map[string]any{"method": []string{http.MethodHead}, "header": map[string][]string{routeproof.RequestHeader: {"1"}}}},
				"handle": []any{map[string]any{"handler": "vars", "log_skip": true}},
			},
			map[string]any{"handle": copyHandlers},
		},
	}
}

func caddySecretRedactionEncoder() map[string]any {
	fields := map[string]any{}
	for _, header := range []string{"Authorization", "Cookie", "Proxy-Authorization", "X-Api-Key", "Api-Key", "X-Auth-Token", "X-Tailscale-Handshake", routeproof.OriginDispatchAuthorizationHeader} {
		fields["request>headers>"+header] = map[string]string{"filter": "delete"}
	}
	return map[string]any{"format": "filter", "wrap": map[string]string{"format": "json"}, "fields": fields}
}

func (s *Service) caddyListenerWrappers(tlsMode string) ([]any, error) {
	trustedCIDRs, err := s.caddyProxyProtocolTrustedCIDRs()
	if err != nil {
		return nil, err
	}
	wrappers := []any{
		map[string]any{
			"wrapper":         "proxy_protocol",
			"timeout":         2 * time.Second,
			"fallback_policy": "USE",
			"allow":           trustedCIDRs,
		},
	}
	if tlsMode != caddyTLSModeOff {
		wrappers = append(wrappers, map[string]any{"wrapper": "tls"})
	}
	return wrappers, nil
}

func (s *Service) caddyProxyProtocolTrustedCIDRs() ([]string, error) {
	values := s.Config.CaddyProxyProtocolTrustedCIDRs
	if len(values) == 0 {
		values = []string{
			"127.0.0.1/32",
			"::1/128",
			"10.0.0.0/8",
			"172.16.0.0/12",
			"192.168.0.0/16",
			"100.64.0.0/10",
			"fc00::/7",
		}
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, _, err := net.ParseCIDR(value); err != nil {
			return nil, fmt.Errorf("invalid FUGUE_EDGE_CADDY_PROXY_PROTOCOL_TRUSTED_CIDRS entry %q", value)
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("FUGUE_EDGE_CADDY_PROXY_PROTOCOL_TRUSTED_CIDRS must not be empty when proxy protocol is enabled")
	}
	return out, nil
}

func ensureCaddyTLSApp(apps map[string]any) map[string]any {
	if existing, ok := apps["tls"].(map[string]any); ok {
		return existing
	}
	tlsApp := map[string]any{}
	apps["tls"] = tlsApp
	return tlsApp
}

func (s *Service) caddyAdminEndpoint(path string) (string, error) {
	adminURL, err := s.normalizedCaddyAdminURL()
	if err != nil {
		return "", err
	}
	adminURL.Path = strings.TrimRight(adminURL.Path, "/") + "/" + strings.TrimLeft(path, "/")
	adminURL.RawQuery = ""
	adminURL.Fragment = ""
	return adminURL.String(), nil
}

func (s *Service) normalizedCaddyAdminURL() (*url.URL, error) {
	raw := strings.TrimSpace(s.Config.CaddyAdminURL)
	if raw == "" {
		raw = "http://127.0.0.1:2019"
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return nil, fmt.Errorf("invalid FUGUE_EDGE_CADDY_ADMIN_URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return nil, fmt.Errorf("FUGUE_EDGE_CADDY_ADMIN_URL must use http or https")
	}
	host := parsed.Hostname()
	if !isLoopbackHost(host) {
		return nil, fmt.Errorf("FUGUE_EDGE_CADDY_ADMIN_URL must point to localhost")
	}
	parsed.User = nil
	return parsed, nil
}

func (s *Service) normalizedCaddyTLSMode() string {
	mode := strings.ToLower(strings.TrimSpace(s.Config.CaddyTLSMode))
	if mode == "" {
		return caddyTLSModeOff
	}
	return mode
}

func (s *Service) normalizedCaddyTLSAskURL() (string, error) {
	raw := strings.TrimSpace(s.Config.CaddyTLSAskURL)
	if raw == "" {
		raw = "http://" + caddyProxyDialAddress(s.Config.ListenAddr) + "/edge/tls/ask"
	}
	parsed, err := url.Parse(raw)
	if err != nil || parsed.Scheme == "" || parsed.Host == "" {
		return "", fmt.Errorf("invalid FUGUE_EDGE_CADDY_TLS_ASK_URL")
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("FUGUE_EDGE_CADDY_TLS_ASK_URL must use http or https")
	}
	if parsed.RawQuery != "" {
		return "", fmt.Errorf("FUGUE_EDGE_CADDY_TLS_ASK_URL must not include query parameters")
	}
	return parsed.String(), nil
}

func (s *Service) uniqueBundleHosts(bundle model.EdgeRouteBundle) []string {
	seen := map[string]struct{}{}
	for _, route := range bundle.Routes {
		if !s.routeAllowedForThisEdge(route) {
			continue
		}
		host := normalizeRouteHost(route.Hostname)
		if host == "" {
			continue
		}
		seen[host] = struct{}{}
	}
	hosts := make([]string, 0, len(seen))
	for host := range seen {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)
	return hosts
}

func (s *Service) caddyConfigSignature(bundle model.EdgeRouteBundle) (string, error) {
	return s.caddyInputSignature(s.caddyInputs(bundle))
}

func (s *Service) caddyInputSignature(inputs caddyInputs) (string, error) {
	parts := []string{
		"proxy_pool=shared-v3",
		"hosts=" + strings.Join(inputs.hosts, ","),
		"listen=" + strings.TrimSpace(s.Config.CaddyListenAddr),
		"h3_listen=" + s.Config.CaddyHTTP3ListenAddr,
		"h3_public_port=" + s.localHTTP3AdvertisePort(),
		fmt.Sprintf("h3_external_ingress=%t", s.Config.CaddyHTTP3ExternalIngress),
		"h3_ready_url=" + s.Config.CaddyHTTP3ReadyURL,
		"http_challenge_listen=" + strings.TrimSpace(s.Config.CaddyHTTPListenAddr),
		"protocols=" + strings.Join(caddyHTTPProtocols(), ","),
		"proxy=" + caddyProxyDialAddress(s.Config.CaddyProxyListenAddr),
		"tls_mode=" + s.normalizedCaddyTLSMode(),
	}
	if s.Config.CaddyProxyProtocolEnabled {
		trustedCIDRs, err := s.caddyProxyProtocolTrustedCIDRs()
		if err != nil {
			return "", err
		}
		parts = append(parts, "proxy_protocol=true", "proxy_protocol_trusted="+strings.Join(trustedCIDRs, ","))
	} else {
		parts = append(parts, "proxy_protocol=false")
	}
	if s.normalizedCaddyTLSMode() == caddyTLSModePublicOnDemand {
		askURL, err := s.normalizedCaddyTLSAskURL()
		if err != nil {
			return "", err
		}
		parts = append(parts, "tls_ask="+askURL)
	}
	if certFile, keyFile := strings.TrimSpace(s.Config.CaddyStaticTLSCertFile), strings.TrimSpace(s.Config.CaddyStaticTLSKeyFile); certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return "", fmt.Errorf("FUGUE_EDGE_CADDY_STATIC_TLS_CERT_FILE and FUGUE_EDGE_CADDY_STATIC_TLS_KEY_FILE must be configured together")
		}
		fingerprint, err := staticTLSFileFingerprint(certFile, keyFile)
		if err != nil {
			return "", err
		}
		parts = append(parts, "static_tls="+fingerprint)
	}
	for _, file := range inputs.certificates {
		parts = append(parts, "imported_tls="+file.host+":"+file.fingerprint)
	}
	sum := sha256.Sum256([]byte(strings.Join(parts, "\n")))
	return hex.EncodeToString(sum[:]), nil
}

func caddyHTTPProtocols() []string {
	return []string{"h1", "h2"}
}

func (s *Service) validateHTTP3() error {
	addr, public := s.Config.CaddyHTTP3ListenAddr, s.Config.CaddyHTTP3AdvertisePort
	external := s.Config.CaddyHTTP3ExternalIngress
	if addr == "" && public == "" && !external && s.Config.CaddyHTTP3ReadyURL == "" {
		return nil
	}
	if s.normalizedCaddyTLSMode() == caddyTLSModeOff || !s.Config.CaddyEnabled {
		return errors.New("HTTP/3 requires a TLS-enabled Caddy listener")
	}
	validPort := func(value string) bool {
		n, err := strconv.ParseUint(value, 10, 16)
		return err == nil && n > 0 && strconv.FormatUint(n, 10) == value
	}
	if external && public != "443" {
		return errors.New("external HTTP/3 ingress requires public UDP 443")
	}
	if external {
		if err := validateExternalHTTP3ReadyURL(s.Config.CaddyHTTP3ReadyURL); err != nil {
			return err
		}
		if s.Config.EdgeGroupID == "" || s.Config.EdgeID == "" ||
			(s.Config.EdgeSlot != "a" && s.Config.EdgeSlot != "b") ||
			s.RouteBundleSource.ActivationStateFile == "" || !physicalSource.MatchString(s.Config.EdgeReleaseEpoch) {
			return errors.New("external HTTP/3 advertisement requires the exact Worker group, node, slot and release identity")
		}
	} else if s.Config.CaddyHTTP3ReadyURL != "" {
		return errors.New("FUGUE_EDGE_CADDY_HTTP3_READY_URL requires external HTTP/3 ingress")
	}
	if addr != "" {
		host, port, err := net.SplitHostPort(addr)
		if err != nil || (host != "" && net.ParseIP(host) == nil) || !validPort(port) {
			return errors.New("FUGUE_EDGE_CADDY_HTTP3_LISTEN_ADDR requires a UDP address and port")
		}
	} else if public != "" && !external {
		return errors.New("HTTP/3 advertisement requires a local listener or an external ingress declaration")
	}
	if public != "" && !validPort(public) {
		return errors.New("FUGUE_EDGE_CADDY_HTTP3_ADVERTISE_PORT requires a verified public UDP port")
	}
	return nil
}

func (s *Service) localHTTP3AdvertisePort() string {
	if s.Config.CaddyHTTP3ExternalIngress {
		return ""
	}
	return s.Config.CaddyHTTP3AdvertisePort
}

// Caddy replaces this header on its loopback-only data connection. Never
// infer a public protocol from an untrusted header or the local transport.
func (s *Service) clientProtocol(r *http.Request) string {
	if !s.Config.CaddyEnabled {
		return r.Proto
	}
	if edgeRemoteAddressIsLoopback(r.RemoteAddr) {
		return reportedClientProtocol(r.Header.Get(edgeClientProtocolHeader))
	}
	return "unknown"
}

func reportedClientProtocol(p string) string {
	switch p {
	case "HTTP/1.0", "HTTP/1.1", "HTTP/2.0", "HTTP/3.0":
		return p
	default:
		return "unknown"
	}
}

func staticTLSFileFingerprint(certFile, keyFile string) (string, error) {
	cert, err := os.ReadFile(certFile)
	if err != nil {
		return "", fmt.Errorf("read Caddy static TLS certificate file: %w", err)
	}
	key, err := os.ReadFile(keyFile)
	if err != nil {
		return "", fmt.Errorf("read Caddy static TLS key file: %w", err)
	}
	h := sha256.New()
	_, _ = h.Write([]byte("cert\x00"))
	_, _ = h.Write(cert)
	_, _ = h.Write([]byte("\x00key\x00"))
	_, _ = h.Write(key)
	return hex.EncodeToString(h.Sum(nil)), nil
}

func (s *Service) importedCaddyTLSFiles(host string) (certFile, keyFile, fingerprint string, ok bool) {
	host = normalizeRouteHost(host)
	if !validCaddyStorageSegment(host) {
		return "", "", "", false
	}
	dir := filepath.Join(s.caddyDataDir(), "certificates", tlscertificate.ImportedIssuerStorage, host)
	certFile, keyFile = filepath.Join(dir, host+".crt"), filepath.Join(dir, host+".key")
	certPEM, certErr := os.ReadFile(certFile)
	keyPEM, keyErr := os.ReadFile(keyFile)
	if certErr != nil || keyErr != nil {
		return "", "", "", false
	}
	if _, err := tlscertificate.ValidatePublic(host, string(certPEM), string(keyPEM), time.Now().UTC(), s.caddyImportedTLSRoots); err != nil {
		return "", "", "", false
	}
	h := sha256.New()
	_, _ = h.Write(certPEM)
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(keyPEM)
	return certFile, keyFile, hex.EncodeToString(h.Sum(nil)), true
}

func (s *Service) loadedCaddyTLSFiles(host string) (certFile, keyFile, fingerprint string, ok bool) {
	if s.normalizedCaddyTLSMode() != caddyTLSModeSharedOnly {
		return s.importedCaddyTLSFiles(host)
	}
	host = normalizeRouteHost(host)
	if !validCaddyStorageSegment(host) {
		return "", "", "", false
	}
	bundle, err := s.readLocalCaddyTLSCertificate(host)
	if err != nil || !validCaddyStorageSegment(bundle.IssuerStorage) {
		return "", "", "", false
	}
	if bundle.IssuerStorage == tlscertificate.ImportedIssuerStorage || bundle.IssuerStorage == "fugue-central-acme" {
		_, err = tlscertificate.ValidatePublic(host, bundle.CertificatePEM, bundle.PrivateKeyPEM, time.Now().UTC(), s.caddyImportedTLSRoots)
	} else {
		_, err = tlscertificate.Validate(host, bundle.CertificatePEM, bundle.PrivateKeyPEM, time.Now().UTC())
	}
	if err != nil {
		return "", "", "", false
	}
	dir := filepath.Join(s.caddyDataDir(), "certificates", bundle.IssuerStorage, host)
	sum := sha256.Sum256([]byte(bundle.CertificatePEM + "\x00" + bundle.PrivateKeyPEM))
	if s.normalizedCaddyTLSMode() == caddyTLSModeSharedOnly {
		cert, key, err := s.immutableCaddyTLSFiles(host, bundle, hex.EncodeToString(sum[:]))
		if err != nil {
			return "", "", "", false
		}
		return cert, key, hex.EncodeToString(sum[:]), true
	}
	return filepath.Join(dir, host+".crt"), filepath.Join(dir, host+".key"), hex.EncodeToString(sum[:]), true
}

// Configurations reference immutable material so a rejected load or restart
// retains the exact previous certificate and key, even after a renewal arrives.
func (s *Service) immutableCaddyTLSFiles(host string, bundle caddyTLSCertificateBundle, fingerprint string) (string, string, error) {
	parent := filepath.Join(s.caddyDataDir(), "fugue-loaded-certificates", host)
	dir := filepath.Join(parent, fingerprint)
	cert, key := filepath.Join(dir, "certificate.pem"), filepath.Join(dir, "private.pem")
	if existing, err := os.ReadFile(cert); err == nil {
		private, keyErr := os.ReadFile(key)
		if keyErr == nil && string(existing) == bundle.CertificatePEM+"\n" && string(private) == bundle.PrivateKeyPEM+"\n" {
			return cert, key, nil
		}
		return "", "", fmt.Errorf("immutable certificate material differs")
	}
	if err := os.MkdirAll(parent, 0700); err != nil {
		return "", "", err
	}
	stage, err := os.MkdirTemp(parent, ".stage-")
	if err != nil {
		return "", "", err
	}
	defer os.RemoveAll(stage)
	if err = writeSyncedFile(filepath.Join(stage, "certificate.pem"), []byte(bundle.CertificatePEM+"\n"), 0644); err != nil {
		return "", "", err
	}
	if err = writeSyncedFile(filepath.Join(stage, "private.pem"), []byte(bundle.PrivateKeyPEM+"\n"), 0600); err != nil {
		return "", "", err
	}
	if err = syncDirectory(stage); err != nil {
		return "", "", err
	}
	if err = os.Rename(stage, dir); err != nil {
		// Another warmup may have published the same immutable generation.
		existing, readErr := os.ReadFile(cert)
		private, keyErr := os.ReadFile(key)
		if readErr != nil || keyErr != nil || string(existing) != bundle.CertificatePEM+"\n" || string(private) != bundle.PrivateKeyPEM+"\n" {
			return "", "", err
		}
	}
	if err = syncDirectory(parent); err != nil {
		return "", "", err
	}
	return cert, key, nil
}

func (s *Service) maybeWarmupCurrentCaddyTLS(ctx context.Context, bundle model.EdgeRouteBundle, configSignature string) error {
	hosts := s.caddyWarmupHosts(bundle)
	dialAddress := caddyProxyDialAddress(s.Config.CaddyListenAddr)
	warmupSignature := s.caddyTLSWarmupSignature(bundle, configSignature)
	if warmupSignature == "" {
		return nil
	}
	if !s.needsCaddyWarmup(warmupSignature) {
		return nil
	}
	customDomainHosts := s.customDomainTLSHosts(bundle)
	if syncErr := s.syncSharedCaddyTLSCertificates(ctx, customDomainHosts); syncErr != nil && s.Logger != nil {
		s.Logger.Printf("edge caddy shared TLS sync failed; hosts=%d error=%s", len(customDomainHosts), s.redact(syncErr.Error()))
	}
	if updatedSignature, applyErr := s.applyCaddyConfigOnly(ctx, bundle); applyErr != nil {
		return applyErr
	} else {
		warmupSignature = s.caddyTLSWarmupSignature(bundle, updatedSignature)
	}
	warmup := s.caddyWarmup
	if warmup == nil {
		warmup = warmupCaddyTLS
	}
	if s.Config.CaddyProxyProtocolEnabled {
		warmup = warmupCaddyTLSWithProxyProtocol
	}
	reportHosts := s.customDomainTLSReportHosts(bundle)
	if s.cellCertificateIdentityConfigured() {
		// A cell reports runtime readiness through its authenticated artifact
		// assignments. Warmup cannot write legacy business-domain state or
		// export certificate material using a global Edge credential.
		reportHosts = nil
	}
	started := time.Now()
	var firstErr error
	for _, host := range hosts {
		if err := ctx.Err(); err != nil {
			firstErr = err
			break
		}
		err := warmup(ctx, dialAddress, host)
		if err != nil && firstErr == nil {
			firstErr = err
		}
		if currentTLSStatus, ok := reportHosts[host]; ok {
			currentReady := strings.EqualFold(strings.TrimSpace(currentTLSStatus), model.AppDomainTLSStatusReady)
			if err != nil && currentReady {
				continue
			}
			status := model.AppDomainTLSStatusReady
			message := ""
			if err != nil {
				status = model.AppDomainTLSStatusPending
				message = fmt.Sprintf("waiting for edge certificate issuance: %v", err)
			}
			var certBundle *caddyTLSCertificateBundle
			if err == nil && s.caddySharedTLSEnabled() {
				localBundle, certErr := s.readLocalCaddyTLSCertificate(host)
				if certErr != nil {
					if currentReady {
						continue
					}
					status = model.AppDomainTLSStatusPending
					message = fmt.Sprintf("certificate issued locally but shared bundle export failed: %v", certErr)
				} else {
					certBundle = &localBundle
				}
			}
			if reportErr := s.reportCustomDomainTLSStatus(ctx, host, status, message, certBundle); reportErr != nil && firstErr == nil {
				firstErr = reportErr
			}
		}
	}
	duration := time.Since(started)
	if errors.Is(ctx.Err(), context.Canceled) {
		return ctx.Err()
	}
	s.recordCaddyWarmup(warmupSignature, strings.Join(hosts, ","), duration, firstErr)
	if firstErr != nil {
		return firstErr
	}
	if s.Logger != nil {
		s.Logger.Printf("edge caddy TLS warmup complete; hosts=%d listen=%s duration=%s", len(hosts), dialAddress, duration)
	}
	return nil
}

func (s *Service) caddyTLSWarmupSignature(bundle model.EdgeRouteBundle, configSignature string) string {
	if s == nil || (s.normalizedCaddyTLSMode() != caddyTLSModePublicOnDemand && s.normalizedCaddyTLSMode() != caddyTLSModeSharedOnly) {
		return ""
	}
	hosts := s.caddyWarmupHosts(bundle)
	if len(hosts) == 0 || caddyProxyDialAddress(s.Config.CaddyListenAddr) == "" {
		return ""
	}
	return strings.TrimSpace(configSignature) + ":" + strings.Join(hosts, ",")
}

type caddyTLSCertificateBundle struct {
	CertificatePEM string `json:"certificate_pem"`
	PrivateKeyPEM  string `json:"private_key_pem"`
	MetadataJSON   string `json:"metadata_json,omitempty"`
	IssuerStorage  string `json:"issuer_storage,omitempty"`
}

func (s *Service) caddyWarmupHosts(bundle model.EdgeRouteBundle) []string {
	seen := map[string]struct{}{}
	for _, route := range bundle.Routes {
		if !s.routeWarmupAllowedForThisEdge(route) {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(route.Status), model.EdgeRouteStatusActive) {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(route.TLSPolicy), model.EdgeRouteTLSPolicyPlatform) {
			continue
		}
		host := normalizeRouteHost(route.Hostname)
		if host == "" {
			continue
		}
		seen[host] = struct{}{}
	}
	for host := range s.customDomainTLSReportHosts(bundle) {
		seen[host] = struct{}{}
	}
	for _, host := range s.customDomainTLSHosts(bundle) {
		seen[host] = struct{}{}
	}
	if len(seen) == 0 {
		return nil
	}
	hosts := make([]string, 0, len(seen))
	for host := range seen {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)
	return hosts
}

func (s *Service) customDomainTLSReportHosts(bundle model.EdgeRouteBundle) map[string]string {
	allowlist := map[string]string{}
	for _, entry := range bundle.TLSAllowlist {
		host := normalizeRouteHost(entry.Hostname)
		if host == "" {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(entry.Status), model.AppDomainStatusVerified) {
			continue
		}
		allowlist[host] = model.NormalizeAppDomainTLSStatus(entry.TLSStatus)
	}
	if len(allowlist) == 0 {
		return nil
	}
	out := map[string]string{}
	for _, route := range bundle.Routes {
		if !s.routeWarmupAllowedForThisEdge(route) {
			continue
		}
		host := normalizeRouteHost(route.Hostname)
		if host == "" {
			continue
		}
		tlsStatus, ok := allowlist[host]
		if !ok {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(route.RouteKind), model.EdgeRouteKindCustomDomain) {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(route.TLSPolicy), model.EdgeRouteTLSPolicyCustomDomain) {
			continue
		}
		if !s.routeCanIssueTLS(route, bundle.TLSAllowlist) {
			continue
		}
		out[host] = tlsStatus
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func (s *Service) customDomainTLSHosts(bundle model.EdgeRouteBundle) []string {
	seen := map[string]struct{}{}
	for host := range s.customDomainTLSReportHosts(bundle) {
		seen[host] = struct{}{}
	}
	for _, route := range bundle.Routes {
		if !s.routeWarmupAllowedForThisEdge(route) {
			continue
		}
		host := normalizeRouteHost(route.Hostname)
		if host == "" {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(route.RouteKind), model.EdgeRouteKindCustomDomain) {
			continue
		}
		if !strings.EqualFold(strings.TrimSpace(route.TLSPolicy), model.EdgeRouteTLSPolicyCustomDomain) {
			continue
		}
		if !s.routeCanIssueTLS(route, bundle.TLSAllowlist) {
			continue
		}
		seen[host] = struct{}{}
	}
	if len(seen) == 0 {
		return nil
	}
	hosts := make([]string, 0, len(seen))
	for host := range seen {
		hosts = append(hosts, host)
	}
	sort.Strings(hosts)
	return hosts
}

func (s *Service) syncSharedCaddyTLSCertificates(ctx context.Context, hosts []string) error {
	if !s.caddySharedTLSEnabled() || len(hosts) == 0 {
		return nil
	}
	var firstErr error
	for _, host := range hosts {
		bundle, err := s.fetchSharedCaddyTLSCertificate(ctx, host)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if bundle == nil {
			continue
		}
		installed, err := s.installSharedCaddyTLSCertificate(host, *bundle)
		if err != nil {
			if firstErr == nil {
				firstErr = err
			}
			continue
		}
		if installed && s.Logger != nil {
			s.Logger.Printf("edge caddy shared TLS certificate installed; host=%s issuer_storage=%s", host, strings.TrimSpace(bundle.IssuerStorage))
		}
	}
	return firstErr
}

func (s *Service) fetchSharedCaddyTLSCertificate(ctx context.Context, hostname string) (*caddyTLSCertificateBundle, error) {
	hostname = normalizeRouteHost(hostname)
	if hostname == "" {
		return nil, nil
	}
	if s.cellCertificateIdentityConfigured() {
		return s.fetchCellTLSCertificate(ctx, hostname)
	}
	base, err := url.Parse(strings.TrimRight(strings.TrimSpace(s.Config.APIURL), "/"))
	if err != nil || base.Scheme == "" || base.Host == "" {
		return nil, fmt.Errorf("invalid FUGUE_API_URL")
	}
	token := strings.TrimSpace(s.Config.EdgeToken)
	if token == "" {
		return nil, fmt.Errorf("FUGUE_EDGE_TOKEN is required to fetch shared TLS certificates")
	}
	base.Path = strings.TrimRight(base.Path, "/") + "/v1/edge/domains/" + url.PathEscape(hostname) + "/tls-bundle"
	query := base.Query()
	query.Set("token", token)
	base.RawQuery = query.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, base.String(), nil)
	if err != nil {
		return nil, fmt.Errorf("build shared TLS certificate request: %w", err)
	}
	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch shared TLS certificate for %s: %w", hostname, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, statusError{
			StatusCode: resp.StatusCode,
			Body:       s.redact(strings.TrimSpace(string(body))),
		}
	}
	var out struct {
		Certificate caddyTLSCertificateBundle `json:"certificate"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, 4<<20)).Decode(&out); err != nil {
		return nil, fmt.Errorf("decode shared TLS certificate for %s: %w", hostname, err)
	}
	if strings.TrimSpace(out.Certificate.CertificatePEM) == "" || strings.TrimSpace(out.Certificate.PrivateKeyPEM) == "" {
		return nil, fmt.Errorf("shared TLS certificate for %s is incomplete", hostname)
	}
	return &out.Certificate, nil
}

func (s *Service) installSharedCaddyTLSCertificate(hostname string, bundle caddyTLSCertificateBundle) (bool, error) {
	hostname = normalizeRouteHost(hostname)
	if hostname == "" {
		return false, nil
	}
	if !validCaddyStorageSegment(hostname) {
		return false, fmt.Errorf("shared TLS certificate hostname is invalid")
	}
	bundle = normalizeCaddyTLSCertificateBundle(bundle)
	if !validCaddyStorageSegment(bundle.IssuerStorage) {
		return false, fmt.Errorf("shared TLS certificate issuer storage for %s is invalid", hostname)
	}
	var certErr error
	if bundle.IssuerStorage == tlscertificate.ImportedIssuerStorage || bundle.IssuerStorage == "fugue-central-acme" {
		_, certErr = tlscertificate.ValidatePublic(hostname, bundle.CertificatePEM, bundle.PrivateKeyPEM, time.Now().UTC(), s.caddyImportedTLSRoots)
	} else {
		_, certErr = tlscertificate.Validate(hostname, bundle.CertificatePEM, bundle.PrivateKeyPEM, time.Now().UTC())
	}
	if certErr != nil {
		return false, certErr
	}
	s.caddyTLSInstallMu.Lock()
	defer s.caddyTLSInstallMu.Unlock()
	if current, err := s.readLocalCaddyTLSCertificate(hostname); err == nil && normalizeCaddyTLSCertificateBundle(current) == bundle {
		return false, nil
	}
	if current, err := s.readLocalCaddyTLSCertificate(hostname); err == nil {
		oldLeaf, oldErr := tlscertificate.Validate(hostname, current.CertificatePEM, current.PrivateKeyPEM, time.Now())
		newLeaf, newErr := tlscertificate.Validate(hostname, bundle.CertificatePEM, bundle.PrivateKeyPEM, time.Now())
		if oldErr == nil && newErr == nil && newLeaf.NotAfter.Before(oldLeaf.NotAfter) {
			return false, fmt.Errorf("refuse older shared certificate for %s", hostname)
		}
	}
	issuerDir := filepath.Join(s.caddyDataDir(), "certificates", bundle.IssuerStorage)
	if err := os.MkdirAll(issuerDir, 0o700); err != nil {
		return false, fmt.Errorf("create Caddy certificate directory for %s: %w", hostname, err)
	}
	// CertMagic removes empty site directories during its storage sweep.
	// Stage outside certificates/ on the same volume, then publish atomically.
	stagedDir, err := os.MkdirTemp(s.caddyDataDir(), ".fugue-tls-*")
	if err != nil {
		return false, fmt.Errorf("stage Caddy certificate directory for %s: %w", hostname, err)
	}
	defer os.RemoveAll(stagedDir) //nolint:errcheck
	if err := os.Chmod(stagedDir, 0o700); err != nil {
		return false, fmt.Errorf("secure staged Caddy certificate directory for %s: %w", hostname, err)
	}
	for _, file := range []struct {
		name string
		data string
		mode os.FileMode
	}{
		{name: hostname + ".crt", data: bundle.CertificatePEM + "\n", mode: 0o644},
		{name: hostname + ".key", data: bundle.PrivateKeyPEM + "\n", mode: 0o600},
		{name: hostname + ".json", data: bundle.MetadataJSON + "\n", mode: 0o644},
	} {
		if err := writeSyncedFile(filepath.Join(stagedDir, file.name), []byte(file.data), file.mode); err != nil {
			return false, fmt.Errorf("stage Caddy certificate file %s for %s: %w", file.name, hostname, err)
		}
	}
	if err := syncDirectory(stagedDir); err != nil {
		return false, fmt.Errorf("sync staged Caddy certificate directory for %s: %w", hostname, err)
	}
	hostDir := filepath.Join(issuerDir, hostname)
	if info, err := os.Lstat(hostDir); errors.Is(err, os.ErrNotExist) {
		if err := os.Rename(stagedDir, hostDir); err != nil {
			return false, fmt.Errorf("install Caddy certificate directory for %s: %w", hostname, err)
		}
	} else if err != nil {
		return false, fmt.Errorf("inspect Caddy certificate directory for %s: %w", hostname, err)
	} else if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
		return false, fmt.Errorf("Caddy certificate path for %s must be a directory", hostname)
	} else if err := exchangeDirectories(stagedDir, hostDir); err != nil {
		return false, fmt.Errorf("atomically replace Caddy certificate directory for %s: %w", hostname, err)
	}
	if err := errors.Join(syncDirectory(issuerDir), syncDirectory(s.caddyDataDir())); err != nil {
		return false, fmt.Errorf("sync Caddy certificate parent directory for %s: %w", hostname, err)
	}
	return true, nil
}

func validCaddyStorageSegment(value string) bool {
	value = strings.TrimSpace(value)
	return value != "" && value != "." && value != ".." && !filepath.IsAbs(value) &&
		filepath.Clean(value) == value && !strings.ContainsAny(value, `/\\`)
}

func writeSyncedFile(path string, data []byte, mode os.FileMode) error {
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, mode)
	if err != nil {
		return err
	}
	if _, err := file.Write(data); err != nil {
		_ = file.Close()
		return err
	}
	if err := file.Sync(); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func syncDirectory(path string) error {
	directory, err := os.Open(path)
	if err != nil {
		return err
	}
	if err := directory.Sync(); err != nil {
		_ = directory.Close()
		return err
	}
	return directory.Close()
}

func normalizeCaddyTLSCertificateBundle(bundle caddyTLSCertificateBundle) caddyTLSCertificateBundle {
	bundle.CertificatePEM = strings.TrimSpace(bundle.CertificatePEM)
	bundle.PrivateKeyPEM = strings.TrimSpace(bundle.PrivateKeyPEM)
	bundle.MetadataJSON = strings.TrimSpace(bundle.MetadataJSON)
	if bundle.MetadataJSON == "" {
		bundle.MetadataJSON = "{}"
	}
	bundle.IssuerStorage = strings.Trim(strings.TrimSpace(bundle.IssuerStorage), "/")
	if bundle.IssuerStorage == "" {
		bundle.IssuerStorage = defaultCaddyIssuerStorage
	}
	return bundle
}

func (s *Service) readLocalCaddyTLSCertificate(hostname string) (caddyTLSCertificateBundle, error) {
	hostname = normalizeRouteHost(hostname)
	if hostname == "" {
		return caddyTLSCertificateBundle{}, fmt.Errorf("hostname is required")
	}
	if certPath, keyPath, _, ok := s.importedCaddyTLSFiles(hostname); ok {
		certPEM, certErr := os.ReadFile(certPath)
		keyPEM, keyErr := os.ReadFile(keyPath)
		if certErr == nil && keyErr == nil {
			metadata, _ := os.ReadFile(filepath.Join(filepath.Dir(certPath), hostname+".json"))
			return caddyTLSCertificateBundle{
				CertificatePEM: strings.TrimSpace(string(certPEM)), PrivateKeyPEM: strings.TrimSpace(string(keyPEM)),
				MetadataJSON: strings.TrimSpace(string(metadata)), IssuerStorage: tlscertificate.ImportedIssuerStorage,
			}, nil
		}
	}
	pattern := filepath.Join(s.caddyDataDir(), "certificates", "*", hostname, hostname+".crt")
	matches, err := filepath.Glob(pattern)
	if err != nil {
		return caddyTLSCertificateBundle{}, fmt.Errorf("search Caddy certificate for %s: %w", hostname, err)
	}
	sort.Strings(matches)
	var best caddyTLSCertificateBundle
	var bestLeaf *x509.Certificate
	for _, certPath := range matches {
		hostDir := filepath.Dir(certPath)
		keyPath := filepath.Join(hostDir, hostname+".key")
		certPEM, certErr := os.ReadFile(certPath)
		if certErr != nil {
			continue
		}
		keyPEM, keyErr := os.ReadFile(keyPath)
		if keyErr != nil {
			continue
		}
		metadataPath := filepath.Join(hostDir, hostname+".json")
		metadata, _ := os.ReadFile(metadataPath)
		issuerStorage := filepath.Base(filepath.Dir(hostDir))
		leaf, validateErr := tlscertificate.Validate(hostname, string(certPEM), string(keyPEM), time.Now())
		if issuerStorage == "fugue-central-acme" {
			leaf, validateErr = tlscertificate.ValidatePublic(hostname, string(certPEM), string(keyPEM), time.Now(), s.caddyImportedTLSRoots)
		}
		if validateErr != nil || bestLeaf != nil && !leaf.NotAfter.After(bestLeaf.NotAfter) {
			continue
		}
		bestLeaf = leaf
		best = caddyTLSCertificateBundle{
			CertificatePEM: strings.TrimSpace(string(certPEM)),
			PrivateKeyPEM:  strings.TrimSpace(string(keyPEM)),
			MetadataJSON:   strings.TrimSpace(string(metadata)),
			IssuerStorage:  strings.Trim(strings.TrimSpace(issuerStorage), "/"),
		}
	}
	if bestLeaf != nil {
		return best, nil
	}
	return caddyTLSCertificateBundle{}, fmt.Errorf("Caddy certificate files for %s were not found under %s", hostname, filepath.Join(s.caddyDataDir(), "certificates"))
}

func (s *Service) caddySharedTLSEnabled() bool {
	return s.Config.CaddySharedTLSEnabled && strings.TrimSpace(s.caddyDataDir()) != ""
}

func (s *Service) caddyDataDir() string {
	if value := strings.TrimSpace(s.Config.CaddyDataDir); value != "" {
		return value
	}
	return defaultCaddyDataDir
}

func (s *Service) reportCustomDomainTLSStatus(ctx context.Context, hostname, tlsStatus, tlsLastMessage string, certBundle *caddyTLSCertificateBundle) error {
	hostname = normalizeRouteHost(hostname)
	tlsStatus = model.NormalizeAppDomainTLSStatus(tlsStatus)
	if hostname == "" || tlsStatus == "" {
		return nil
	}
	base, err := url.Parse(strings.TrimRight(strings.TrimSpace(s.Config.APIURL), "/"))
	if err != nil || base.Scheme == "" || base.Host == "" {
		return fmt.Errorf("invalid FUGUE_API_URL")
	}
	token := strings.TrimSpace(s.Config.EdgeToken)
	if token == "" {
		return fmt.Errorf("FUGUE_EDGE_TOKEN is required to report custom-domain TLS status")
	}
	base.Path = strings.TrimRight(base.Path, "/") + "/v1/edge/domains/tls-report"
	query := base.Query()
	query.Set("token", token)
	base.RawQuery = query.Encode()

	payloadMap := map[string]string{
		"hostname":         hostname,
		"tls_status":       tlsStatus,
		"tls_last_message": strings.TrimSpace(tlsLastMessage),
	}
	if certBundle != nil {
		payloadMap["certificate_pem"] = strings.TrimSpace(certBundle.CertificatePEM)
		payloadMap["private_key_pem"] = strings.TrimSpace(certBundle.PrivateKeyPEM)
		payloadMap["metadata_json"] = strings.TrimSpace(certBundle.MetadataJSON)
		payloadMap["issuer_storage"] = strings.Trim(strings.TrimSpace(certBundle.IssuerStorage), "/")
	}
	payload, err := json.Marshal(payloadMap)
	if err != nil {
		return fmt.Errorf("marshal custom-domain TLS report: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, base.String(), bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("build custom-domain TLS report request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := s.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("send custom-domain TLS report for %s: %w", hostname, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return statusError{
			StatusCode: resp.StatusCode,
			Body:       s.redact(strings.TrimSpace(string(body))),
		}
	}
	return nil
}

func warmupCaddyTLS(ctx context.Context, dialAddress, host string) error {
	dialAddress = strings.TrimSpace(dialAddress)
	host = normalizeRouteHost(host)
	if dialAddress == "" || host == "" {
		return nil
	}
	dialer := &tls.Dialer{
		NetDialer: &net.Dialer{Timeout: 5 * time.Second},
		Config: &tls.Config{
			MinVersion: tls.VersionTLS12,
			ServerName: host,
		},
	}
	conn, err := dialer.DialContext(ctx, "tcp", dialAddress)
	if err != nil {
		return fmt.Errorf("warm SNI %s via %s: %w", host, dialAddress, err)
	}
	_ = conn.Close()
	return nil
}

func warmupCaddyTLSWithProxyProtocol(ctx context.Context, dialAddress, host string) error {
	dialAddress = strings.TrimSpace(dialAddress)
	host = normalizeRouteHost(host)
	if dialAddress == "" || host == "" {
		return nil
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	rawConn, err := dialer.DialContext(ctx, "tcp", dialAddress)
	if err != nil {
		return fmt.Errorf("warm SNI %s via %s: %w", host, dialAddress, err)
	}
	defer rawConn.Close()
	if _, err := io.WriteString(rawConn, proxyproto.HeaderV1(rawConn.LocalAddr(), rawConn.RemoteAddr())); err != nil {
		return fmt.Errorf("write PROXY header for SNI warmup %s via %s: %w", host, dialAddress, err)
	}
	tlsConn := tls.Client(rawConn, &tls.Config{
		MinVersion: tls.VersionTLS12,
		ServerName: host,
	})
	defer tlsConn.Close()
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("warm SNI %s via %s: %w", host, dialAddress, err)
	}
	return nil
}

func caddyProxyDialAddress(addr string) string {
	addr = strings.TrimSpace(addr)
	if addr == "" {
		return ""
	}
	if strings.Contains(addr, "://") {
		if parsed, err := url.Parse(addr); err == nil && parsed.Host != "" {
			addr = parsed.Host
		}
	}
	if strings.HasPrefix(addr, ":") {
		return "127.0.0.1" + addr
	}
	return addr
}

func isLoopbackHost(host string) bool {
	host = strings.TrimSpace(strings.ToLower(host))
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}
