package edge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/config"
	"fugue/internal/controlbootstrap"
	"fugue/internal/model"
)

// serveWorker is only reachable from this generation's private HAProxy socket.
// Reuse the Worker for cache, WebSockets, body policy and non-mesh Services.
// A failed admission or failed origin is never redirected to this path.
func (p *eventPlane) serveWorker(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	draining := p.draining
	if !draining {
		p.requests++
	}
	p.mu.Unlock()
	if draining {
		w.WriteHeader(503)
		return
	}
	defer p.endRequest()
	now := time.Now()
	if !p.acceptsTLS(normalizeRouteHost(r.Host), now) || !p.service.hostRequestAllowed(r, r.Header.Get("X-Fugue-Edge-Route-Host"), now) {
		w.WriteHeader(421)
		return
	}
	switch proto := r.Header.Get(edgeClientProtocolHeader); proto {
	case "HTTP/2.0", "HTTP/3.0", "HTTP/1.1":
		// Route proofs and telemetry describe the public protocol,
		// independent of the local Worker connection.
		r.Proto = proto
		r.ProtoMajor, r.ProtoMinor, _ = http.ParseHTTPVersion(proto)
	default:
		w.WriteHeader(400)
		return
	}
	// Only the private listener may replace the peer address. Give the
	// ReverseProxy the original peer once, so SetXForwarded cannot add
	// a synthetic localhost hop or propagate a caller's address chain.
	ip, err := netip.ParseAddr(r.Header.Get("X-Forwarded-For"))
	port, ok := strings.CutPrefix(r.Header.Get(edgeClientRemoteAddrHeader), ip.String()+":")
	if err != nil || ip.Zone() != "" || !ok {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	r.RemoteAddr = net.JoinHostPort(ip.String(), port)
	r.Header.Del("X-Forwarded-For")
	r.Header.Set(edgeClientRemoteAddrHeader, r.RemoteAddr)
	p.service.handleProxy(w, r)
}

// A missing endpoint file means compatibility-only operation. A present
// but invalid grant set fails the generation instead of silently rerouting.
func (s *Service) hostPools(root string, now time.Time) (*eventPlane, []byte, error) {
	idx := s.currentRouteIndex()
	if idx == nil || !idx.validUntil.After(now) || idx.publication.Candidate {
		return nil, nil, errors.New("no current host publication")
	}
	// The installed trust roots remain immutable. Refreshable leases are
	// written atomically by the issuer into a separate read-only mount.
	grants := os.Getenv("FUGUE_EDGE_INSTANCE_LEASE_DIR")
	if grants != "" {
		if !filepath.IsAbs(grants) || filepath.Clean(grants) != grants {
			return nil, nil, errors.New("invalid instance lease directory")
		}
	} else {
		grants = root
	}
	if _, err := os.Lstat(filepath.Join(root, "endpoint.pub")); os.IsNotExist(err) {
		if _, err := os.Lstat(filepath.Join(grants, "endpoints.json")); !os.IsNotExist(err) || grants != root {
			return nil, nil, errors.New("instance grants need a pinned authority")
		}
		return &eventPlane{service: s, pools: map[string]*eventPool{}, active: map[string]*eventStream{}}, nil, nil
	}
	key, err := readBoundedPrivateFile(filepath.Join(root, "endpoint.pub"), ed25519.PublicKeySize)
	if err != nil || len(key) != ed25519.PublicKeySize {
		return nil, nil, errors.New("invalid endpoint authority")
	}
	ca, err := readBoundedPrivateFile(filepath.Join(root, "ca.pem"), 1<<20)
	if err != nil || !x509.NewCertPool().AppendCertsFromPEM(ca) {
		return nil, nil, errors.New("invalid endpoint trust")
	}
	p, err := s.loadEventSnapshot(grants, key, ca, now)
	return p, ca, err
}

// RunHost uses the installed identity projection for both listener engines. It cannot take over an
// existing cluster Worker or update its activation record. A signed source
// and a finite, shared cgroup are mandatory even on a cold start.
func RunHost(ctx context.Context, cfg config.EdgeConfig, src RouteBundleSourceConfig, logger *log.Logger, engine, root, address string) error {
	return runHost(ctx, cfg, src, logger, engine, root, address, nil)
}

// HostCheck reports only public digests and counts. It never publishes a
// heartbeat, takes a listener, writes the active cache or contacts a tenant.
type HostCheck struct {
	Publication    string    `json:"publication"`
	Expires        time.Time `json:"expires"`
	Active         int       `json:"active"`
	Hosts          int       `json:"hosts"`
	Certificates   int       `json:"certificates"`
	ServiceTargets int       `json:"service_targets"`
	ControlTargets int       `json:"control_targets"`
}

func CheckHost(ctx context.Context, cfg config.EdgeConfig, src RouteBundleSourceConfig, logger *log.Logger, engine, root, address string) (HostCheck, error) {
	var result HostCheck
	dir, err := os.MkdirTemp("", "edge-check-")
	if err != nil {
		return result, err
	}
	defer os.RemoveAll(dir)
	cfg.CachePath = filepath.Join(dir, "current.json")
	err = runHost(ctx, cfg, src, logger, engine, root, address, &result)
	return result, err
}

// syncHostStartup keeps an installed host recoverable across an authority
// outage without consuming systemd's restart budget. Preflight is a single
// online check. Neither a failed poll nor a 304 renews the signed lease.
func (s *Service) syncHostStartup(ctx context.Context, preflight bool) error {
	for first := true; ; first = false {
		err := s.SyncOnce(ctx)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if preflight && err != nil {
			return fmt.Errorf("cold publication: %w", err)
		}
		if s.hostPublicationCurrent(time.Now()) {
			return nil
		}
		if preflight {
			return errors.New("cold publication: no current selected routes")
		}
		if first && s.Logger != nil {
			s.Logger.Print("standalone Edge awaiting a current signed publication before opening listeners")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(s.syncInterval()):
		}
	}
}

func runHost(ctx context.Context, cfg config.EdgeConfig, src RouteBundleSourceConfig, logger *log.Logger, engine, root, address string, check *HostCheck) error {
	listen, err := netip.ParseAddrPort(address)
	if err != nil || listen.Port() == 0 || listen.Addr().Zone() != "" || listen.Addr().Is4In6() || !filepath.IsAbs(root) || filepath.Clean(root) != root || cfg.EdgeID == "" || cfg.EdgeGroupID == "" || cfg.Draining || cfg.CachePath == "" ||
		src.CandidateURL != "" || src.ReporterImageRef != nil || src.PrewarmPredecessor != nil || src.VerifierKeyringFile == "" || !strings.HasPrefix(src.URL, "https://") || src.BootstrapIP == "" || src.BootstrapCAFile == "" {
		return errors.New("missing standalone identity, HTTPS authority, bootstrap or listener")
	}
	if engine != "serve-worker" && engine != "serve-haproxy" {
		return errors.New("unknown standalone forwarding engine")
	}
	cfg = standaloneHostConfig(cfg)
	if listen.Addr().IsGlobalUnicast() {
		if listen.Addr().Is4() {
			cfg.PublicIPv4 = listen.Addr().String()
		} else {
			cfg.PublicIPv6 = listen.Addr().String()
		}
	}
	// The control API and the signed route authority have separate trust
	// roots. No DNS resolver, HTTP proxy or redirect may change either hop.
	core, err := controlbootstrap.Transport(cfg.APIURL, os.Getenv("FUGUE_EDGE_CORE_BOOTSTRAP_IP"), os.Getenv("FUGUE_EDGE_CORE_BOOTSTRAP_CA_FILE"), cfg.HTTPTimeout)
	if err != nil {
		return fmt.Errorf("standalone Core API bootstrap: %w", err)
	}
	defer core.CloseIdleConnections()
	s := NewServiceWithEdgeSources(cfg, src, InventoryProducerConfig{}, logger)
	s.hostDrain = new(atomic.Bool)
	s.hostDrain.Store(true)
	s.PlatformTokenFile = os.Getenv("FUGUE_EDGE_PLATFORM_TOKEN_FILE")
	s.HTTPClient = newEdgeRouteBundleHTTPClient(cfg.HTTPTimeout)
	s.HTTPClient.Transport = core
	if !s.heartbeatEnabled() {
		return errors.New("standalone Edge requires an unfenced projected heartbeat identity")
	}
	if err := s.installRouteBundleBootstrap(); err != nil {
		return err
	}
	if gateway := os.Getenv("FUGUE_EDGE_SERVICE_GATEWAY_DIR"); gateway != "" {
		closeGateway, err := s.startServiceGateway(ctx, gateway)
		if err != nil {
			return err
		}
		defer closeGateway()
		if s.gateway == nil {
			return errors.New("standalone Edge needs a sender")
		}
	}
	if err := s.validateConfig(); err != nil {
		return err
	}
	defer s.closeEdgeProxyTransports()
	if err := s.reserveHostedRoutesOnRestart(); err != nil {
		return err
	}
	if err := s.LoadCache(); err != nil {
		return err
	}
	if engine == "serve-haproxy" {
		s.flows.streamBytes = eventBufferBytes
	}
	s.flows.sample = hostResources
	if r := hostResources(); r.containerLimit <= 0 || r.containerUsed < 0 {
		return errors.New("host requires a shared finite memory limit")
	}
	if err := s.syncHostStartup(ctx, check != nil); err != nil {
		return err
	}
	now := time.Now()
	certs, err := s.hostCertificates(ctx, root, now)
	if err != nil {
		return err
	}
	for _, items := range s.currentRouteIndex().byHost {
		for _, item := range items {
			if item.route.Status == model.EdgeRouteStatusActive && item.route.UpstreamKind == model.EdgeRouteUpstreamKindKubernetesService && !s.routeExcluded(item.route) && s.gateway == nil {
				return errors.New("standalone Service routes need an authenticated cluster gateway")
			}
		}
	}
	if check != nil {
		if engine == "serve-haproxy" {
			if _, _, err := s.hostPools(root, now); err != nil {
				return err
			}
		}
		return s.checkHostTargets(check, certs, time.Now())
	}
	runCtx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	if err := s.startHostDiscovery(runCtx, root, listen, certs); err != nil {
		return err
	}
	if cfg.CaddyHTTPListenAddr != "" {
		closeHTTP, err := s.startHostHTTP(listen, cancel)
		if err != nil {
			return err
		}
		defer closeHTTP()
	}
	go s.runHTTPCacheGC(runCtx)
	var dir string
	p := &eventPlane{service: s}
	if engine == "serve-haproxy" {
		var ca []byte
		p, ca, err = s.hostPools(root, now)
		if err != nil {
			return err
		}
		p.host, p.quic = true, true
		dir, err = os.MkdirTemp("", "fugue-host-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(dir)
		if err := p.stageHost(dir, listen, ca, certs); err != nil {
			return err
		}
	}
	if err := p.setReceipts(filepath.Join(filepath.Dir(cfg.CachePath), "receipts")); err != nil {
		return err
	}
	// A return to Worker still delivers the previous engine's outbox.
	go p.receipts.run(runCtx, s)
	closeActivity, err := p.listenActivity(runCtx, os.Getenv("RUNTIME_DIRECTORY"), dir)
	if err != nil {
		return err
	}
	defer closeActivity()
	if engine == "serve-worker" {
		err := s.runHostWorker(runCtx, root, listen, certs)
		if errors.Is(err, context.Canceled) {
			return context.Cause(runCtx)
		}
		return err
	}
	pendingCertificates := make(map[string]time.Time)
	retiring, uncertain := false, false
	err = p.run(runCtx, dir, func() error {
		if err := s.SyncOnce(runCtx); err != nil && runCtx.Err() != nil {
			return runCtx.Err()
		}
		// A lost acknowledgement may mean the proxy changed state. Reassert
		// even if the owner reversed the drain in the meantime. Keep the
		// listener running on a control error and retry on the next sync.
		if wanted := s.draining(); uncertain || wanted != retiring {
			err := setHostRetirement(runCtx, dir, wanted)
			if err != nil && !uncertain && s.Logger != nil {
				s.Logger.Printf("host keep-alive update pending: %v", err)
			}
			retiring, uncertain = wanted, err != nil
		}
		now := time.Now()
		// Requests check the publication and grant at dispatch. An outage
		// cannot extend either lease. Keep polling instead of trapping an
		// otherwise healthy listener in a drain behind long-lived streams.
		if !s.hostPublicationCurrent(now) {
			return nil
		}
		next, _, err := s.hostPools(root, now)
		if err != nil || !p.refresh(next) {
			p.suspendDirect()
		}
		fresh, err := s.selectHostCertificates(runCtx, root, now, pendingCertificates)
		if err != nil {
			return err
		}
		if !sameCertificates(certs, fresh) {
			if err := p.rotateHostCertificates(runCtx, dir, certs, fresh); err != nil {
				return err
			}
			certs = fresh
		}
		return nil
	})
	if errors.Is(err, context.Canceled) {
		return context.Cause(runCtx)
	}
	return err
}

// A standalone host listener terminates TLS itself. Caddy's PROXY protocol
// setting belongs to the cluster Caddy listener and must not leak into the
// host's direct TLS probes when EdgeFromEnv supplies its cluster defaults.
func standaloneHostConfig(cfg config.EdgeConfig) config.EdgeConfig {
	cfg.CaddyEnabled = false
	cfg.CaddyProxyProtocolEnabled = false
	cfg.CaddyProxyProtocolTrustedCIDRs = nil
	cfg.PeerFallbackEnabled = false
	cfg.CacheWarmupEnabled = false
	cfg.CaddyHTTP3ExternalIngress = false
	cfg.CaddyHTTP3AdvertisePort = ""
	return cfg
}

func sameCertificates(a, b map[string][]byte) bool {
	if len(a) != len(b) {
		return false
	}
	for h, pem := range a {
		if !bytes.Equal(pem, b[h]) {
			return false
		}
	}
	return true
}

func (p *eventPlane) stageHost(dir string, listener netip.AddrPort, ca []byte, certs map[string][]byte) error {
	if !p.host || len(certs) == 0 {
		return errors.New("missing host listener credentials")
	}
	cfg, err := p.render(listener)
	if err != nil {
		return err
	}
	p.listener = listener
	if d := p.service.hostDiscovery; d != nil {
		p.listenerTLS = &d.leaves
	} else {
		p.listenerTLS = new(atomic.Pointer[hostLeaves])
	}
	parsed, err := parseWorkerCertificates(certs)
	if err != nil {
		return err
	}
	p.listenerTLS.Store(parsed.leaves())
	entries := hostCertEntries(certs)
	for file, entry := range entries {
		if err := os.WriteFile(filepath.Join(dir, file), entry.pem, 0600); err != nil {
			return err
		}
	}
	cfg = strings.ReplaceAll(cfg, " crt tls.pem ", " crt-list certificates.list ")
	cfg = strings.Replace(cfg, "global\n", "global\n  stats socket unix@admin.sock mode 600 level admin\n", 1)
	files := map[string][]byte{"haproxy.cfg": []byte(cfg), "certificates.list": []byte(entries.list())}
	if len(p.pools) > 0 {
		files["meter.lua"], files["ca.pem"] = eventMeter, ca
	}
	for name, data := range files {
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			return err
		}
	}
	return nil
}

// Validate each eligible release against the very same identity and origin
// rules the sender will enforce on a real request. A valid decision is not
// proof that an origin has received a request.
func (s *Service) checkHostTargets(out *HostCheck, certs map[string][]byte, now time.Time) error {
	idx := s.currentRouteIndex()
	if idx == nil || !idx.validUntil.After(now) || idx.publication.Candidate || idx.bundleVersion == "" {
		return errors.New("no current publication for host check")
	}
	out.Publication = eventHash([]byte(idx.bundleVersion))
	out.Expires = idx.validUntil
	out.Certificates = len(certs)
	for host, items := range idx.byHost {
		active := false
		for _, item := range items {
			route := item.route
			if route.Status != model.EdgeRouteStatusActive || s.routeExcluded(route) {
				continue
			}
			active = true
			out.Active++
			if certs[host] == nil {
				return errors.New("active host lacks a certificate")
			}
			if route.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService {
				return errors.New("no private Service proof for this origin kind")
			}
			if s.gateway == nil {
				return errors.New("missing Service gateway")
			}
			var releases []string
			if len(route.Upstreams) == 0 {
				releases = []string{""}
			}
			for _, up := range route.Upstreams {
				if up.Weight > 0 && (up.Status == "" || up.Status == model.EdgeRouteStatusActive) {
					releases = append(releases, up.ReleaseID)
				}
			}
			if len(releases) == 0 {
				return errors.New("no eligible Service release")
			}
			for _, id := range releases {
				target, err := s.gateway.target(host, item.pathPrefix, id, now)
				if err != nil || target.route.RouteGeneration != route.RouteGeneration || target.route.AppID != route.AppID || target.route.TenantID != route.TenantID {
					return errors.New("signed route does not resolve to its own Service")
				}
				out.ServiceTargets++
				if target.route.UpstreamScope == model.EdgeRouteUpstreamScopeCluster {
					out.ControlTargets++
				}
			}
		}
		if active {
			out.Hosts++
		}
	}
	if out.Active == 0 {
		return errors.New("no active route in cold publication")
	}
	return nil
}
