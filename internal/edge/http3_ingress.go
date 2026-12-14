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
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/proxyproto"
	"fugue/internal/routeproof"
	"fugue/internal/tlsissuance"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// One ingress is a certificate consumer for one declared authority. It has
// no ability to publish routes, write activation, issue certificates or
// choose a different transport in response to a client header.
type http3Ingress struct {
	name, node, target, activationFile, certDir string
	expected                                    edgegroupfront.ActivationState
	roots                                       *x509.CertPool
	proof                                       atomic.Pointer[http3Proof]
	flows                                       edgeFlowControl
	connections, active, served, failures       atomic.Int64
}

type http3Proof struct {
	cert  *tls.Certificate
	until time.Time
}

func (g *http3Ingress) selected() bool {
	live, ok, err := edgegroupfront.ReadActivationState(g.activationFile)
	return err == nil && ok && live == g.expected
}

func (g *http3Ingress) current() *http3Proof {
	p := g.proof.Load()
	if p == nil || !time.Now().Before(p.until) || !g.selected() {
		return nil
	}
	return p
}

// Match the public certificate actually served by this Worker. A directory
// can contain old generations during renewal. Neither mtime nor filename
// constitutes evidence that the Worker selected a given certificate.
func (g *http3Ingress) matchingPair(leaf []byte) (*tls.Certificate, error) {
	if p := g.proof.Load(); p != nil && bytes.Equal(p.cert.Certificate[0], leaf) {
		return p.cert, nil
	}
	root, err := os.OpenRoot(g.certDir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	dirs, err := os.ReadDir(g.certDir)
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
func (g *http3Ingress) transport(peer *net.TCPAddr, proof *http3Proof) *http.Transport {
	return &http.Transport{DisableKeepAlives: true, DisableCompression: true,
		DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			if !g.selected() {
				return nil, errors.New("Worker activation changed")
			}
			raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", g.target)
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
			conn := tls.Client(raw, &tls.Config{ServerName: g.name, RootCAs: g.roots, NextProtos: []string{"http/1.1"}})
			if err = conn.HandshakeContext(ctx); err != nil {
				conn.Close()
				return nil, err
			}
			if !g.selected() {
				conn.Close()
				return nil, errors.New("Worker activation changed during handshake")
			}
			if proof != nil {
				current := g.proof.Load()
				if current == nil || current.cert != proof.cert || !time.Now().Before(current.until) || !bytes.Equal(conn.ConnectionState().PeerCertificates[0].Raw, current.cert.Certificate[0]) {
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

func (g *http3Ingress) refresh(ctx context.Context) (err error) {
	defer func() {
		if err != nil {
			g.proof.Store(nil)
		}
	}()
	ctx, cancel := context.WithTimeout(ctx, 6*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "https://"+g.name+"/", nil)
	if err != nil {
		return err
	}
	var challenge [16]byte
	rand.Read(challenge[:])
	nonce := hex.EncodeToString(challenge[:])
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, nonce)
	resp, err := g.transport(nil, nil).RoundTrip(req)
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
		h.Get(routeproof.EdgeHeader) != g.node || h.Get(routeproof.GroupHeader) != g.expected.GroupID ||
		h.Get(routeproof.ModeHeader) != "" || resp.TLS == nil || len(resp.TLS.VerifiedChains) == 0 {
		return errors.New("missing fresh route proof from selected Worker")
	}
	leaf := resp.TLS.PeerCertificates[0]
	pair, err := g.matchingPair(leaf.Raw)
	if err != nil {
		return err
	}
	if leaf.NotAfter.Before(until) {
		until = leaf.NotAfter
	}
	if limit := now.Add(45 * time.Second); limit.Before(until) {
		until = limit
	}
	g.proof.Store(&http3Proof{pair, until})
	return nil
}

func (g *http3Ingress) certificate(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
	if strings.EqualFold(hello.ServerName, g.name) {
		if p := g.current(); p != nil {
			return p.cert, nil
		}
	}
	return nil, errors.New("HTTP/3 authority unavailable")
}

func (g *http3Ingress) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.ProtoMajor != 3 || r.TLS == nil || !strings.EqualFold(r.TLS.ServerName, g.name) ||
		!(strings.EqualFold(r.Host, g.name) || strings.EqualFold(r.Host, g.name+":443")) {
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
	p := g.current()
	if p == nil {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	g.active.Add(1)
	defer g.active.Add(-1)
	g.flows.observeProtocol(r.Proto)
	f, err := g.flows.acquire(r.Context(), g.name)
	if err != nil {
		w.Header().Set("Cache-Control", "no-store")
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	defer f.finish()
	start := time.Now()
	if r.Body != nil && r.Body != http.NoBody {
		r.Body = &edgeProxyObservedRequestBody{ReadCloser: r.Body, flow: f}
	}
	writer := newEdgeProxyObservationResponseWriter(w, start, nil)
	writer.flow = f
	proxy := httputil.ReverseProxy{
		Transport: g.transport(addr, p),
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.Out.URL.Scheme = "https"
			pr.Out.URL.Host = g.name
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
		p := g.current()
		if p == nil {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"status": "ready", "generation": g.expected.Generation, "slot": g.expected.ActiveSlot, "worker": g.expected.WorkerSourceCommit, "valid_until": p.until})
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
func RunHTTP3Ingress(ctx context.Context) error {
	g := &http3Ingress{name: os.Getenv("FUGUE_HTTP3_NAME"), node: os.Getenv("FUGUE_HTTP3_NODE"),
		activationFile: "/activation/activation.json", certDir: "/tls"}
	ip, err := netip.ParseAddr(os.Getenv("FUGUE_HTTP3_NODE_IP"))
	if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() || g.node == "" || !tlsissuance.ValidHostname(g.name) || net.ParseIP(g.name) != nil {
		return errors.New("invalid HTTP/3 listener identity")
	}
	if err = json.Unmarshal([]byte(os.Getenv("FUGUE_HTTP3_ACTIVATION")), &g.expected); err != nil || edgegroupfront.FixedWorkerPorts(g.expected.ActiveSlot)[1] == 0 {
		return errors.New("HTTP/3 requires the declared live Worker")
	}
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
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		if err := g.refresh(ctx); err != nil {
			log.Printf("HTTP/3 readiness withheld: %v", err)
		}
		select {
		case <-ctx.Done():
			g.proof.Store(nil)
			return srv.Shutdown(context.Background())
		case err := <-errs:
			return err
		case <-ticker.C:
		}
	}
}
