package edge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httputil"
	"net/netip"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/proxyproto"
	"fugue/internal/routeproof"
	"fugue/internal/tlsissuance"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"golang.org/x/sync/singleflight"
)

// A listener consumes certificates for the selected Worker only. It has
// no ability to publish routes, write activation, issue certificates or
// choose a different transport in response to a client header.
type http3Ingress struct {
	name, node, activationFile, certDir string
	expected                            edgegroupfront.ActivationState
	target                              string
	nodeIP                              netip.Addr
	workerTransport                     string
	perSlotCertificates                 bool
	roots                               *x509.CertPool
	// An empty staticDir preserves the single-authority mount contract.
	staticDir                             string
	mu                                    sync.Mutex
	proofs                                map[string]*http3Proof
	checking                              singleflight.Group
	probes                                chan struct{}
	draining                              atomic.Bool
	flows                                 edgeFlowControl
	connections, active, served, failures atomic.Int64
}

type http3Proof struct {
	cert       *tls.Certificate
	until      time.Time
	generation uint64
}

func (g *http3Ingress) selectedAt(expected edgegroupfront.ActivationState, target string) bool {
	live, ok, err := edgegroupfront.ReadActivationState(g.activationFile)
	current, currentTarget := g.activation()
	return err == nil && ok && live == expected && current == expected && currentTarget == target
}

func (g *http3Ingress) activation() (edgegroupfront.ActivationState, string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.expected, g.target
}

func (g *http3Ingress) cached(name string) *http3Proof {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.proofs[name]
}

func (g *http3Ingress) store(name string, generation uint64, proof *http3Proof) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if generation != g.expected.Generation {
		return
	}
	if proof == nil {
		delete(g.proofs, name)
		return
	}
	if g.proofs == nil {
		g.proofs = make(map[string]*http3Proof)
	}
	g.proofs[name] = proof
}

func (g *http3Ingress) current(name string) *http3Proof {
	expected, target := g.activation()
	p := g.cached(name)
	if p == nil || p.generation != expected.Generation || g.draining.Load() ||
		!time.Now().Before(p.until) || !g.selectedAt(expected, target) {
		return nil
	}
	return p
}

// Only successful route checks populate the shared cache. Collapse concurrent
// misses by authority, independently of request admission. A burst of new SNI
// values must never reserve a probe goroutine or socket per client.
func (g *http3Ingress) lookup(ctx context.Context, name string) *http3Proof {
	if p := g.current(name); p != nil {
		return p
	}
	if g.staticDir == "" || !tlsissuance.ValidHostname(name) || net.ParseIP(name) != nil || g.current(g.name) == nil {
		return nil
	}
	result, err, _ := g.checking.Do(name, func() (any, error) {
		if p := g.current(name); p != nil {
			return p, nil
		}
		select {
		case g.probes <- struct{}{}:
			defer func() { <-g.probes }()
		default:
			return nil, errors.New("certificate verification busy")
		}
		if err := g.check(ctx, name); err != nil {
			return nil, err
		}
		return g.current(name), nil
	})
	if err != nil {
		return nil
	}
	p, _ := result.(*http3Proof)
	return p
}

func (g *http3Ingress) refresh(ctx context.Context) error {
	if err := g.followSelectedActivation(); err != nil {
		g.mu.Lock()
		g.proofs = nil
		g.mu.Unlock()
		return err
	}
	g.mu.Lock()
	now := time.Now()
	for host, p := range g.proofs {
		if !now.Before(p.until) {
			delete(g.proofs, host)
		}
	}
	g.mu.Unlock()
	return g.check(ctx, g.name)
}

// Only a fixed-rotation Front can authorize slot reuse. Resolve the same
// bootstrap pins and sealed journals as the TCP path. A slot letter by
// itself cannot distinguish a fixed listener from an overlap listener.
func (g *http3Ingress) followSelectedActivation() error {
	expected, _ := g.activation()
	live, ok, err := edgegroupfront.ReadActivationState(g.activationFile)
	if err != nil || !ok {
		return errors.New("Worker activation is unavailable")
	}
	if live == expected {
		return nil
	}
	if g.workerTransport == "" || live.GroupID != expected.GroupID || live.Generation <= expected.Generation {
		return errors.New("Worker activation changed")
	}
	cfg := edgegroupfront.Config{
		EdgeID: g.node, EdgeGroupID: expected.GroupID, ActiveSlotFile: g.activationFile,
		RequireActivationState: true, WorkerTransport: g.workerTransport, NodeHost: g.nodeIP.String(),
		Slots: map[string]edgegroupfront.SlotTargets{},
	}
	for _, slot := range []string{"a", "b"} {
		ports := edgegroupfront.FixedWorkerPorts(slot)
		cfg.Slots[slot] = edgegroupfront.SlotTargets{
			HTTPAddress:  netip.AddrPortFrom(g.nodeIP, ports[0]).String(),
			HTTPSAddress: netip.AddrPortFrom(g.nodeIP, ports[1]).String(),
		}
	}
	bound, err := edgegroupfront.ObserveFixedWorkerRotation(cfg, edgegroupfront.NativeRecipient{Node: g.node, Group: expected.GroupID})
	if err != nil || bound != live {
		return errors.New("HTTP/3 Worker not bound to the Front transport")
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.expected != expected {
		return errors.New("concurrent Worker change")
	}
	g.expected, g.target = live, cfg.Slots[live.ActiveSlot].HTTPSAddress
	g.proofs = nil
	return nil
}

// Match the public certificate actually served by this Worker. A directory
// can contain old generations during renewal. Neither mtime nor filename
// constitutes evidence that the Worker selected a given certificate.
func (g *http3Ingress) matchingPair(name string, leaf []byte, active edgegroupfront.ActivationState) (*tls.Certificate, error) {
	if p := g.cached(name); p != nil && p.generation == active.Generation && bytes.Equal(p.cert.Certificate[0], leaf) {
		return p.cert, nil
	}
	// Read the shared wildcard only when its leaf exactly matches the
	// authenticated certificate, including after a projected Secret rotation.
	if g.staticDir != "" {
		if !tlsissuance.ValidHostname(name) || net.ParseIP(name) != nil {
			return nil, errors.New("invalid authority")
		}
		chain, err := os.ReadFile(filepath.Join(g.staticDir, "tls.crt"))
		if err == nil {
			block, _ := pem.Decode(chain)
			if block != nil && bytes.Equal(block.Bytes, leaf) {
				key, err := os.ReadFile(filepath.Join(g.staticDir, "tls.key"))
				if err != nil {
					return nil, err
				}
				pair, err := tls.X509KeyPair(chain, key)
				if err != nil {
					return nil, err
				}
				return &pair, nil
			}
		}
	}
	// Resolve the directory from the same authenticated activation as the
	// TLS probe. Never try the other slot if a certificate is unavailable.
	dirName := g.certDir
	if g.perSlotCertificates {
		if active.ActiveSlot != "a" && active.ActiveSlot != "b" {
			return nil, errors.New("unknown HTTP/3 certificate slot")
		}
		dirName = filepath.Join(dirName, active.ActiveSlot)
	}
	root, err := os.OpenRoot(dirName)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	if g.staticDir != "" {
		host, err := root.OpenRoot(name)
		if err != nil {
			return nil, err
		}
		defer host.Close()
		root = host
	}
	dir, err := root.Open(".")
	if err != nil {
		return nil, err
	}
	defer dir.Close()
	dirs, err := dir.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	for _, d := range dirs {
		if !d.IsDir() || len(d.Name()) != 64 {
			continue
		}
		if _, err := hex.DecodeString(d.Name()); err != nil {
			continue
		}
		chain, err := root.ReadFile(filepath.Join(d.Name(), "certificate.pem"))
		if err != nil {
			continue
		}
		block, _ := pem.Decode(chain)
		if block == nil || block.Type != "CERTIFICATE" || !bytes.Equal(block.Bytes, leaf) {
			continue
		}
		key, err := root.ReadFile(filepath.Join(d.Name(), "private.pem"))
		if err != nil {
			return nil, err
		}
		cert, err := tls.X509KeyPair(chain, key)
		if err != nil {
			return nil, err
		}
		return &cert, nil
	}
	return nil, errors.New("no published certificate matches the selected Worker")
}

// Each TLS connection carries one PROXY address. Never pool across peers,
// even after a QUIC path change. A new upstream also prevents net/http
// from replaying a POST after a stale keepalive connection fails.
func (g *http3Ingress) transport(name string, peer *net.TCPAddr, proof *http3Proof) *http.Transport {
	return &http.Transport{DisableKeepAlives: true, DisableCompression: true,
		DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			expected, target := g.activation()
			if proof != nil && proof.generation != expected.Generation {
				return nil, errors.New("route proof belongs to a previous Worker activation")
			}
			if !g.selectedAt(expected, target) {
				return nil, errors.New("Worker activation changed")
			}
			raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", target)
			if err != nil {
				return nil, err
			}
			addr := peer
			if addr == nil {
				addr = raw.LocalAddr().(*net.TCPAddr)
			}
			if addr.IP.To4() == nil || raw.RemoteAddr().(*net.TCPAddr).IP.To4() == nil {
				raw.Close()
				return nil, errors.New("incompatible peer address")
			}
			deadline, _ := ctx.Deadline()
			if err = raw.SetWriteDeadline(deadline); err == nil {
				_, err = io.WriteString(raw, proxyproto.HeaderV1(addr, raw.RemoteAddr()))
			}
			if err != nil {
				raw.Close()
				return nil, err
			}
			conn := tls.Client(raw, &tls.Config{ServerName: name, RootCAs: g.roots, NextProtos: []string{"http/1.1"}})
			if err = conn.HandshakeContext(ctx); err != nil {
				conn.Close()
				return nil, err
			}
			if !g.selectedAt(expected, target) {
				conn.Close()
				return nil, errors.New("Worker activation changed during handshake")
			}
			if proof != nil {
				current := g.current(name)
				if current == nil || current.generation != expected.Generation || current.cert != proof.cert ||
					!bytes.Equal(conn.ConnectionState().PeerCertificates[0].Raw, current.cert.Certificate[0]) {
					conn.Close()
					return nil, errors.New("Worker or certificate changed before dispatch")
				}
			}
			if err = conn.SetDeadline(time.Time{}); err != nil {
				conn.Close()
				return nil, err
			}
			return conn, nil
		}}
}

func (g *http3Ingress) check(ctx context.Context, name string) (err error) {
	expected, target := g.activation()
	defer func() {
		if err != nil {
			g.store(name, expected.Generation, nil)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()

	if !g.selectedAt(expected, target) {
		return errors.New("Worker activation changed before route proof")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "https://"+name+"/", nil)
	if err != nil {
		return err
	}
	var challenge [16]byte
	rand.Read(challenge[:])
	nonce := hex.EncodeToString(challenge[:])
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, nonce)
	resp, err := g.transport(name, nil, nil).RoundTrip(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	h := resp.Header
	now := time.Now()
	digest, err := hex.DecodeString(strings.TrimPrefix(h.Get(routeproof.DigestHeader), "sha256:"))
	if err != nil || len(digest) != 32 || !strings.HasPrefix(h.Get(routeproof.DigestHeader), "sha256:") || h.Get(routeproof.VersionHeader) == "" {
		return errors.New("invalid route identity")
	}
	until, err := time.Parse(time.RFC3339Nano, h.Get(routeproof.ExpiryHeader))
	if err != nil || !until.After(now) || resp.StatusCode != http.StatusNoContent || h.Get(routeproof.NonceHeader) != nonce ||
		h.Get(routeproof.EdgeHeader) != g.node || h.Get(routeproof.GroupHeader) != expected.GroupID ||
		h.Get(routeproof.ModeHeader) != "" || resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 {
		return errors.New("missing fresh route proof from selected Worker")
	}
	leaf := resp.TLS.PeerCertificates[0]
	pair, err := g.matchingPair(name, leaf.Raw, expected)
	if err != nil {
		return err
	}
	if leaf.NotAfter.Before(until) {
		until = leaf.NotAfter
	}
	if limit := now.Add(45 * time.Second); limit.Before(until) {
		until = limit
	}
	if !g.selectedAt(expected, target) {
		return errors.New("Worker activation changed during route proof")
	}
	g.store(name, expected.Generation, &http3Proof{cert: pair, until: until, generation: expected.Generation})
	return nil
}

func (g *http3Ingress) certificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	if p := g.lookup(hello.Context(), strings.ToLower(hello.ServerName)); p != nil {
		return p.cert, nil
	}
	return nil, errors.New("HTTP/3 authority unavailable")
}

func (g *http3Ingress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor != 3 || r.TLS == nil {
		w.WriteHeader(http.StatusMisdirectedRequest)
		return
	}
	name := strings.ToLower(r.TLS.ServerName)
	if name == "" || !strings.EqualFold(strings.TrimSuffix(r.Host, ":443"), name) {
		w.WriteHeader(http.StatusMisdirectedRequest)
		return
	}
	if r.Method == http.MethodConnect {
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}
	if r.Header.Get("Early-Data") != "" {
		w.WriteHeader(http.StatusTooEarly)
		return
	}
	addr, err := netipPeer(r.RemoteAddr)
	if err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	p := g.lookup(r.Context(), name)
	if p == nil {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	g.active.Add(1)
	defer g.active.Add(-1)
	g.flows.observeProtocol(r.Proto)
	f, err := g.flows.acquireRequest(r.Context(), name, requestFlow(r))
	if err != nil {
		if rejection, ok := err.(*flowRejection); ok {
			writeEdgeStructuredLog(log.Writer(), map[string]any{"event_type": "edge_http3_rejection", "edge_capacity": rejection})
		}
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer f.finish()
	start := time.Now()
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = &edgeProxyObservedRequestBody{ReadCloser: r.Body, flow: f}
		f.trackUpload(r)
	}
	writer := newEdgeProxyObservationResponseWriter(w, start, nil)
	writer.flow = f
	proxy := httputil.ReverseProxy{
		BufferPool: f.responseBuffers(edgeRequestWantsSSE(r)),
		Transport:  g.transport(name, addr, p),
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.GetBody = nil
			pr.Out.URL.Scheme = "https"
			pr.Out.URL.Host = name
			pr.Out.Host = pr.In.Host
			pr.Out.URL.RawQuery = pr.In.URL.RawQuery
			pr.Out.Header.Del(edgeClientProtocolHeader)
			pr.Out.Header.Del("X-Fugue-Edge-Client-Remote-Addr")
		},
		ModifyResponse: func(resp *http.Response) error {
			resp.Header.Del("Alt-Svc")
			g.served.Add(1)
			log.Printf("edge_http3_response status=%d headers_ms=%d edge_request_id=%q", resp.StatusCode, time.Since(start).Milliseconds(), resp.Header.Get(edgeRequestIDHeader))
			return nil
		},
		ErrorHandler: func(w http.ResponseWriter, _ *http.Request, _ error) {
			g.failures.Add(1)
			w.Header().Set("Cache-Control", "no-store")
			w.WriteHeader(http.StatusBadGateway)
		},
	}
	proxy.ServeHTTP(writer, r)
}

func netipPeer(raw string) (*net.TCPAddr, error) {
	p, err := netip.ParseAddrPort(raw)
	if err != nil || p.Port() == 0 || !p.Addr().Is4() || p.Addr().IsUnspecified() {
		return nil, errors.New("invalid QUIC address")
	}
	return net.TCPAddrFromAddrPort(p), nil
}

func (g *http3Ingress) health() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/livez", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("/readyz", func(w http.ResponseWriter, r *http.Request) {
		p := g.current(g.name)
		activation, target := g.activation()
		if p == nil || p.generation != activation.Generation || !g.selectedAt(activation, target) {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(http3Readiness{
			Status: "ready", Group: activation.GroupID, Node: g.node, Generation: activation.Generation,
			Slot: activation.ActiveSlot, Worker: activation.WorkerSourceCommit, Image: activation.WorkerImageDigest,
			// Withdrawal of discovery must not remove the UDP endpoint
			// underneath established QUIC connections.
			Authorities: g.staticDir != "" && g.flows.admissionLimit(time.Now()) == flowAvailable, ValidUntil: p.until,
		})
	})
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, "fugue_http3_connections %d\nfugue_http3_requests_active %d\nfugue_http3_responses_total %d\nfugue_http3_forward_errors_total %d\n", g.connections.Load(), g.active.Load(), g.served.Load(), g.failures.Load())
		g.flows.writeMetrics(w)
	})
	return mux
}

func (g *http3Ingress) server() *http3.Server {
	return &http3.Server{
		TLSConfig:  &tls.Config{GetCertificate: g.certificate, SessionTicketsDisabled: true},
		QUICConfig: &quic.Config{Allow0RTT: false, MaxIdleTimeout: 60 * time.Second},
		Handler:    g, MaxHeaderBytes: 1 << 20,
		ConnContext: func(ctx context.Context, c *quic.Conn) context.Context {
			g.connections.Add(1)
			context.AfterFunc(c.Context(), func() { g.connections.Add(-1) })
			return ctx
		},
	}
}

// RunHTTP3Ingress is a separate, read-only role. No route-reader, API
// credentials, signing authority, admin listener or writable host directory.
// The Worker host port can lag a new Pod's process startup. Recheck that
// read-only proof promptly, without retrying any client traffic. On success
// allow time for a fresh proof before the current one expires.
func nextHTTP3Check(validFor, previousDelay time.Duration) time.Duration {
	const interval = 15 * time.Second
	if validFor > 0 {
		return min(interval, max(time.Second, validFor/2))
	}
	return min(interval, max(time.Second, 2*previousDelay))
}

func RunHTTP3Ingress(ctx context.Context) error {
	g := &http3Ingress{name: os.Getenv("FUGUE_HTTP3_NAME"), node: os.Getenv("FUGUE_HTTP3_NODE"),
		activationFile: "/activation/activation.json", certDir: "/tls"}
	switch os.Getenv("FUGUE_HTTP3_AUTHORITIES") {
	case "":
	case "worker":
		g.staticDir = "/static"
		g.probes = make(chan struct{}, max(2, runtime.GOMAXPROCS(0)))
	default:
		return errors.New("unrecognized HTTP/3 certificate policy")
	}
	ip, err := netip.ParseAddr(os.Getenv("FUGUE_HTTP3_NODE_IP"))
	if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() || g.node == "" || !tlsissuance.ValidHostname(g.name) || net.ParseIP(g.name) != nil {
		return errors.New("invalid HTTP/3 listener identity")
	}
	if err = json.Unmarshal([]byte(os.Getenv("FUGUE_HTTP3_ACTIVATION")), &g.expected); err != nil || edgegroupfront.FixedWorkerPorts(g.expected.ActiveSlot)[1] == 0 {
		return errors.New("HTTP/3 requires the declared live Worker")
	}
	g.workerTransport = os.Getenv("FUGUE_HTTP3_WORKER_TRANSPORT")
	switch os.Getenv("FUGUE_HTTP3_CERTIFICATE_LAYOUT") {
	case "":
	case "fixed":
		if g.staticDir == "" || g.workerTransport == "" {
			return errors.New("per-slot certificates require Worker authorities and fixed rotation")
		}
		g.perSlotCertificates = true
	default:
		return errors.New("unrecognized HTTP/3 certificate layout")
	}
	g.nodeIP = ip
	g.target = netip.AddrPortFrom(ip, edgegroupfront.FixedWorkerPorts(g.expected.ActiveSlot)[1]).String()
	sock, err := net.ListenPacket("udp4", ":8443")
	if err != nil {
		return err
	}
	defer sock.Close()
	srv := g.server()
	health := &http.Server{Addr: ":7834", Handler: g.health(), ReadHeaderTimeout: 5 * time.Second}
	defer health.Close()
	errs := make(chan error, 2)
	go func() { errs <- health.ListenAndServe() }()
	go func() { errs <- srv.Serve(sock) }()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	var next time.Time
	var observed uint64
	var retry time.Duration
	for {
		live, _, _ := edgegroupfront.ReadActivationState(g.activationFile)
		if live.Generation != observed {
			observed = live.Generation
			next, retry = time.Time{}, 0
		}
		if !time.Now().Before(next) {
			if err := g.refresh(ctx); err != nil {
				log.Printf("HTTP/3 readiness withheld: %v", err)
			}
			now := time.Now()
			if proof := g.current(g.name); proof != nil {
				retry = 0
				next = now.Add(nextHTTP3Check(proof.until.Sub(now), 0))
			} else {
				retry = nextHTTP3Check(0, retry)
				next = now.Add(retry)
			}
		}
		select {
		case <-ctx.Done():
			g.draining.Store(true)
			return srv.Shutdown(context.Background())
		case err := <-errs:
			return err
		case <-ticker.C:
		}
	}
}
