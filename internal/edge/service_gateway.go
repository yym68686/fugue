package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
	"fugue/internal/originbinding"
	"k8s.io/apimachinery/pkg/util/validation"
)

// A private hop bound to one sender and its signed group publication.
// No origin URL is accepted on the wire. The peer certificate identifies
// exactly one Edge in this group. There is no alternate dispatch on error.
const gatewayProof = "X-Fugue-Service-Proof"
const gatewayOutcome = "X-Fugue-Service-Outcome"

// Only a verified Service response can establish an application 5xx.
// An uninstrumented receiver or a session change leaves the cause unknown.
func serviceFailureSource(value string) string {
	switch value {
	case "service", "transport", "admission", "withdrawn":
		return value
	default:
		return "unknown"
	}
}

type serviceGateway struct {
	service    *Service
	peer       string
	address    string
	transport  *http.Transport
	readMu     sync.Mutex
	reads      map[string]*gatewayReadPool
	projection *routeProjection
	observer   *hostObserver
	published  atomic.Pointer[peerPublication]
	factsIn    *factReceiver
	factsOut   *factSender
}

type gatewayConfig struct {
	Role      string         `json:"role"`
	RouteHost string         `json:"route_host,omitempty"`
	Address   netip.AddrPort `json:"address"`
	Peer      string         `json:"peer"`
	PeerSAN   string         `json:"peer_san"`
	Node      string         `json:"node"`
	Group     string         `json:"group"`
}

// A pinned overlay peer may use shared address space (RFC 6598).
// Keep the exact Node, group and certificate checks for every address.
func privateGatewayAddress(ip netip.Addr) bool {
	return ip.IsLoopback() || ip.IsPrivate() || netip.MustParsePrefix("100.64.0.0/10").Contains(ip)
}

func (s *Service) configureGateway(root string) (*http.Server, net.Listener, error) {
	if !filepath.IsAbs(root) || filepath.Clean(root) != root || !s.edgeControlRouteSourceEnabled() {
		return nil, nil, errors.New("service gateway needs a private directory and signed group source")
	}
	raw, err := readBoundedPrivateFile(filepath.Join(root, "gateway.json"), 4096)
	if err != nil {
		return nil, nil, err
	}
	pin := os.Getenv("FUGUE_EDGE_GATEWAY_SHA256")
	_, inPod := os.LookupEnv("FUGUE_EDGE_GATEWAY_POD_IP")
	if (inPod || pin != "") && pin != fmt.Sprintf("%x", sha256.Sum256(raw)) {
		return nil, nil, errors.New("gateway configuration differs from assigned digest")
	}
	var c gatewayConfig
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(&c) != nil || d.Decode(new(any)) != io.EOF || c.Group == "" || c.Group != s.Config.EdgeGroupID ||
		c.Node == "" || c.Node != s.Config.EdgeID || c.Peer == "" || c.Peer == c.Node || len(validation.IsDNS1123Subdomain(c.PeerSAN)) != 0 ||
		!c.Address.IsValid() || c.Address.Port() == 0 || c.Address.Addr().Zone() != "" || c.Address.Addr().Is4In6() ||
		!privateGatewayAddress(c.Address.Addr()) {
		return nil, nil, errors.New("invalid service gateway identity or private endpoint")
	}
	cert, err := readBoundedPrivateFile(filepath.Join(root, "identity.pem"), 1<<20)
	if err != nil {
		return nil, nil, err
	}
	defer zeroBytes(cert)
	identity, err := tls.X509KeyPair(cert, cert)
	if err != nil {
		return nil, nil, err
	}
	roots := x509.NewCertPool()
	ca, err := readBoundedPrivateFile(filepath.Join(root, "ca.pem"), 1<<20)
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return nil, nil, errors.New("missing service gateway trust")
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{identity},
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 || !relayCertificateName(state.PeerCertificates[0], c.PeerSAN) {
				return errors.New("unexpected service gateway peer")
			}
			return nil
		}}
	g := &serviceGateway{service: s, peer: c.Peer, address: c.Address.String()}
	if c.RouteHost != "" {
		projection, err := s.gatewayProjection(root, c, identity)
		if err != nil {
			return nil, nil, err
		}
		g.projection = projection
	}
	switch c.Role {
	case "sender":
		cfg.RootCAs, cfg.ServerName = roots, c.PeerSAN
		// Fresh TLS for non-pooled requests prevents an implicit HTTP retry
		// on a previously used connection, including POST with idempotency keys.
		tr := newDefaultEdgeProxyTransport().(*http.Transport)
		tr.Proxy = nil
		tr.TLSClientConfig = cfg
		tr.Protocols = new(http.Protocols)
		tr.Protocols.SetHTTP1(true)
		tr.MaxIdleConnsPerHost = -1
		g.transport = tr
		g.reads = make(map[string]*gatewayReadPool)
		s.gateway = g
		return nil, nil, nil
	case "receiver":
		if g.projection != nil {
			g.factsIn = newFactReceiver()
		}
		if ip, enabled := os.LookupEnv("FUGUE_EDGE_GATEWAY_PEER_PUBLIC_IP"); enabled {
			if g.projection == nil {
				return nil, nil, errors.New("observation requires paired publication")
			}
			g.observer, err = newHostObserver(ip)
			if err != nil {
				return nil, nil, err
			}
		}
		cfg.ClientCAs, cfg.ClientAuth = roots, tls.RequireAndVerifyClientCert
		bind, err := gatewayListen(c.Address)
		if err != nil {
			return nil, nil, err
		}
		listener, err := net.Listen("tcp", bind.String())
		if err != nil {
			return nil, nil, err
		}
		srv := &http.Server{Handler: g, TLSConfig: cfg, ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second, MaxHeaderBytes: 1 << 20}
		return srv, listener, nil
	default:
		return nil, nil, errors.New("invalid service gateway role")
	}
}

// A Kubernetes external IP belongs to the node. The selected Worker
// listens on the downward-API Pod address behind a Local Service. Never
// substitute a wildcard, public interface or a port selected by an HTTP peer.
func gatewayListen(endpoint netip.AddrPort) (netip.AddrPort, error) {
	raw, set := os.LookupEnv("FUGUE_EDGE_GATEWAY_POD_IP")
	if !set {
		return endpoint, nil
	}
	ip, err := netip.ParseAddr(raw)
	if err != nil || ip.Zone() != "" || ip.Is4In6() || !ip.IsPrivate() || ip.BitLen() != endpoint.Addr().BitLen() {
		return netip.AddrPort{}, errors.New("private Pod identity required for gateway receiver")
	}
	return netip.AddrPortFrom(ip, endpoint.Port()), nil
}

type gatewayTarget struct {
	route   model.EdgeRouteBinding
	proof   string
	release string
	role    string
}

// Both ends verify the exact decision for the sender. A Service address only
// authorizes the final connection, never an instance connection pool.
func (g *serviceGateway) target(host, path, release string, now time.Time) (gatewayTarget, error) {
	s := g.service
	idx := s.currentRouteIndex()
	match, fallback, owner := idx.match(host, path)
	if match == nil || owner != idx || fallback || idx.publication.Candidate || !idx.validUntil.After(now) ||
		match.proofDigest == "" || s.Config.Draining {
		return gatewayTarget{}, originbinding.ErrInvalid
	}
	gen, active := s.cacheWarmupActivation()
	if !active {
		return gatewayTarget{}, originbinding.ErrInvalid
	}
	match = g.peerRoute(idx, match, host, path, gen, now)
	if match == nil {
		return gatewayTarget{}, originbinding.ErrInvalid
	}
	route := match.route
	if route.Status != model.EdgeRouteStatusActive || route.EdgeGroupID != s.Config.EdgeGroupID ||
		s.routeExcluded(route) || slices.Contains(route.ExcludedEdgeIDs, g.peer) ||
		route.RouteGeneration == "" || route.Hostname != host || s.originDirectApplication(route) {
		return gatewayTarget{}, originbinding.ErrInvalid
	}
	var role string
	if len(route.Upstreams) > 0 {
		found := false
		for _, u := range route.Upstreams {
			if u.ReleaseID != release {
				continue
			}
			if found || release == "" || u.OriginBinding != nil || u.Weight <= 0 || (u.Status != "" && u.Status != model.EdgeRouteStatusActive) {
				return gatewayTarget{}, originbinding.ErrInvalid
			}
			route = edgeRouteWithUpstream(route, u)
			role = u.Role
			found = true
		}
		if !found {
			return gatewayTarget{}, originbinding.ErrInvalid
		}
	} else if release != "" {
		return gatewayTarget{}, originbinding.ErrInvalid
	}
	if route.UpstreamKind != model.EdgeRouteUpstreamKindKubernetesService {
		return gatewayTarget{}, originbinding.ErrInvalid
	}
	switch route.UpstreamScope {
	case model.EdgeRouteUpstreamScopeLocalService:
		if route.TenantID == "" || route.AppID == "" {
			return gatewayTarget{}, originbinding.ErrInvalid
		}
	case model.EdgeRouteUpstreamScopeCluster:
		if route.RouteKind != model.EdgeRouteKindControlPlaneAPI && route.RouteKind != "control-plane-mesh" {
			return gatewayTarget{}, originbinding.ErrInvalid
		}
		// Control publications name the Service and port in the signed
		// URL. They do not necessarily duplicate the port in ServicePort.
		// An explicit, conflicting port still fails the common validation.
		if route.ServicePort == 0 {
			u, err := url.Parse(route.UpstreamURL)
			if err != nil {
				return gatewayTarget{}, originbinding.ErrInvalid
			}
			route.ServicePort, err = strconv.Atoi(u.Port())
			if err != nil {
				return gatewayTarget{}, originbinding.ErrInvalid
			}
		}
	default:
		return gatewayTarget{}, originbinding.ErrInvalid
	}
	if _, err := originbinding.ServiceAddress(route.UpstreamURL, route.ServicePort); err != nil {
		return gatewayTarget{}, err
	}
	// The route proof deliberately excludes generations and decision IDs.
	// Bind these separately so a grant from an earlier rollout is unusable.
	binding, _ := json.Marshal([4]string{match.proofDigest, route.RouteGeneration, route.DecisionID, release})
	proof := fmt.Sprintf("%x", sha256.Sum256(binding))
	return gatewayTarget{route: route, proof: proof, release: release, role: role}, nil
}

// A pool belongs to one configured mTLS pair and one exact route proof.
// The proof includes the tenant, deployment decision and selected release.
// This is the private hop only. The receiver still dials the Service afresh.
type gatewayReadPool struct {
	host, prefix, release string
	until                 time.Time
	transport             *http.Transport
}

// Even an empty POST with an idempotency key stays on a fresh socket.
// Upgrades require HTTP/1.1 and uploads must not share read-side credit.
func gatewayRead(req *http.Request) bool {
	if req == nil || (req.Method != http.MethodGet && req.Method != http.MethodHead) {
		return false
	}
	if req.Header.Get("Upgrade") != "" || req.ContentLength != 0 || len(req.TransferEncoding) != 0 {
		return false
	}
	return req.Body == nil || req.Body == http.NoBody
}

func (g *serviceGateway) transportFor(req *http.Request, target gatewayTarget) *http.Transport {
	if target.route.UpstreamScope != model.EdgeRouteUpstreamScopeLocalService || !gatewayRead(req) {
		return g.transport
	}

	g.readMu.Lock()
	defer g.readMu.Unlock()
	if pool := g.reads[target.proof]; pool != nil {
		if time.Now().Before(pool.until) {
			return pool.transport
		}
		pool.transport.CloseIdleConnections()
		delete(g.reads, target.proof)
	}
	leaf := g.transport.TLSClientConfig.Certificates[0].Leaf
	if leaf == nil {
		return g.transport
	}
	tr := g.transport.Clone()
	tr.Protocols = new(http.Protocols)
	tr.Protocols.SetHTTP2(true)
	tr.MaxIdleConnsPerHost = 1
	tr.IdleConnTimeout = 30 * time.Second
	pool := &gatewayReadPool{
		host: target.route.Hostname, prefix: model.NormalizeAppRoutePathPrefix(target.route.PathPrefix),
		release: target.release, until: leaf.NotAfter, transport: tr,
	}
	verify := tr.TLSClientConfig.VerifyConnection
	tr.TLSClientConfig.VerifyConnection = func(state tls.ConnectionState) error {
		if err := verify(state); err != nil {
			return err
		}
		if state.NegotiatedProtocol != "h2" {
			return errors.New("private gateway did not negotiate HTTP/2")
		}
		// A reused connection has no new handshake. Stop issuing streams
		// at the earliest certificate expiry in this pool.
		g.readMu.Lock()
		defer g.readMu.Unlock()
		for _, cert := range state.VerifiedChains[0] {
			if cert.NotAfter.Before(pool.until) {
				pool.until = cert.NotAfter
			}
		}
		return nil
	}
	g.reads[target.proof] = pool
	return tr
}

func (g *serviceGateway) reconcileReads() {
	g.readMu.Lock()
	defer g.readMu.Unlock()
	now := time.Now()
	for proof, pool := range g.reads {
		current, err := g.target(pool.host, pool.prefix, pool.release, now)
		if err == nil && current.proof == proof && now.Before(pool.until) {
			continue
		}
		delete(g.reads, proof)
		pool.transport.CloseIdleConnections()
	}
}

func (g *serviceGateway) closeIdleConnections() {
	g.readMu.Lock()
	defer g.readMu.Unlock()
	g.transport.CloseIdleConnections()
	for _, pool := range g.reads {
		pool.transport.CloseIdleConnections()
	}
	clear(g.reads)
}

// Pin the actual selection, including policy-only changes where even the
// release ID and Service address are identical. No caller header selects it.
type gatewayTransport struct {
	gateway              *serviceGateway
	generation, decision string
	observation          *edgeProxyObservation
}

func (t gatewayTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	g := t.gateway
	host, release := req.Header.Get("X-Fugue-Edge-Route"), req.Header.Get("X-Fugue-Release-Id")
	target, err := g.target(host, req.URL.Path, release, time.Now())
	if err == nil {
		origin, _ := url.Parse(target.route.UpstreamURL)
		if t.generation != target.route.RouteGeneration || t.decision != target.route.DecisionID ||
			origin.Host != req.URL.Host || origin.Scheme != req.URL.Scheme ||
			req.Header.Get("X-Fugue-Edge-App-Id") != target.route.AppID || req.Header.Get("X-Fugue-Release-Role") != target.role {
			err = originbinding.ErrInvalid
		}
	}
	if err != nil {
		if req.Body != nil {
			_ = req.Body.Close()
		}
		return nil, err
	}
	out := req.Clone(req.Context())
	out.GetBody = nil
	out.URL.Scheme, out.URL.Host, out.Host = "https", g.address, host
	out.Header.Set(gatewayProof, target.proof)
	out.Header.Del(gatewayOutcome)
	if g.factsOut != nil {
		if session := g.factsOut.session.Load(); session != nil {
			out.Header.Set(gatewayOutcome, *session)
		}
	}
	res, err := g.transportFor(out, target).RoundTrip(out)
	if res == nil {
		return nil, err
	}
	if edgeServerError(res.StatusCode) && t.observation != nil {
		source := "unknown"
		if out.Header.Get(gatewayOutcome) != "" && len(res.Header.Values(gatewayOutcome)) == 1 {
			source = serviceFailureSource(res.Header.Get(gatewayOutcome))
		}
		t.observation.withOriginTraceUpdate(func(o *edgeProxyObservation) {
			o.ServiceOutcome = source
		})
	}
	res.Header.Del(gatewayOutcome)
	return res, err
}

func (g *serviceGateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	now := time.Now()
	if r.TLS == nil || len(r.TLS.VerifiedChains) == 0 || len(r.TLS.PeerCertificates) == 0 ||
		!now.Before(r.TLS.PeerCertificates[0].NotAfter) || now.Before(r.TLS.PeerCertificates[0].NotBefore) || r.Method == http.MethodConnect ||
		r.URL.IsAbs() || r.URL.Host != "" || !strings.HasPrefix(r.URL.Path, "/") {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	if g.projection != nil && r.Host == g.projection.authority {
		if r.URL.Path == factPath {
			g.receiveFacts(w, r)
			return
		}
		g.serveGroupPublication(w, r)
		return
	}
	if len(r.Header.Values(gatewayProof)) != 1 || len(r.Header.Values("X-Fugue-Release-Id")) > 1 {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	target, err := g.target(r.Host, r.URL.Path, r.Header.Get("X-Fugue-Release-Id"), now)
	if err != nil || r.Header.Get(gatewayProof) != target.proof || r.Header.Get("X-Fugue-Edge-Route") != target.route.Hostname ||
		r.Header.Get("X-Fugue-Edge-App-Id") != target.route.AppID || r.Header.Get("X-Fugue-Release-Role") != target.role {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	// This private marker is consumed here. Neither a client nor the
	// Service can choose a diagnosis by supplying a header.
	report := g.factsIn != nil && len(r.Header.Values(gatewayOutcome)) == 1 && r.Header.Get(gatewayOutcome) == g.factsIn.session
	r.Header.Del(gatewayOutcome)
	s := g.service
	shape := requestFlow(r)
	shape.originKey = edgeOriginTransportKeyForRoute(target.route, target.release)
	flow, err := s.flows.acquireRequest(r.Context(), target.route.TenantID, shape)
	if err != nil {
		if report {
			w.Header().Set(gatewayOutcome, "admission")
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer flow.finish()
	// Revalidate after queuing, before consuming the body or dialing.
	fresh, err := g.target(r.Host, r.URL.Path, target.release, time.Now())
	if err != nil || target.proof != fresh.proof || target.route.UpstreamURL != fresh.route.UpstreamURL {
		if report {
			w.Header().Set(gatewayOutcome, "withdrawn")
		}
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	flow.trackUpload(r)
	origin, _ := url.Parse(target.route.UpstreamURL)
	observed := &edgeProxyObservation{Route: target.route, ReleaseID: target.release}
	proxy := httputil.ReverseProxy{
		BufferPool: flow.responseBuffers(edgeRequestWantsSSE(r)),
		// Share the public transport's origin feedback rule. A peer disconnect
		// is not a Service failure. The receiver already verified its target.
		Transport: &edgeProxyTransport{base: s.edgeProxyBaseForObservation(observed), flow: flow},
		Rewrite: func(pr *httputil.ProxyRequest) {
			out := pr.Out
			out.GetBody = nil
			out.URL.Scheme, out.URL.Host, out.Host = origin.Scheme, origin.Host, origin.Host
			out.Header.Del(gatewayProof)
			stripOriginRelayHeaders(out.Header)
			for _, k := range []string{"X-Forwarded-For", "X-Forwarded-Proto", "X-Forwarded-Host"} {
				if v := pr.In.Header.Get(k); v != "" {
					out.Header.Set(k, v)
				}
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Del(gatewayOutcome)
			if report && edgeServerError(resp.StatusCode) {
				w.Header().Set(gatewayOutcome, "service")
			}
			flow.headers()
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, _ error) {
			if report {
				w.Header().Set(gatewayOutcome, "transport")
			}
			w.WriteHeader(http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(w, r)
}

func (s *Service) startServiceGateway(ctx context.Context, root string) (func(), error) {
	srv, listener, err := s.configureGateway(root)
	if err != nil {
		return nil, fmt.Errorf("service gateway: %w", err)
	}
	if srv == nil {
		stopFacts := s.gateway.startFacts(ctx)
		return func() { stopFacts(); s.gateway.closeIdleConnections() }, nil
	}
	go func() {
		if err := srv.ServeTLS(listener, "", ""); err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.Logger.Printf("private service gateway unavailable: %v", err)
		}
	}()
	return func() {
		stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		if srv.Shutdown(stop) != nil {
			_ = srv.Close()
		}
	}, nil
}
