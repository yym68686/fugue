package edge

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"k8s.io/apimachinery/pkg/util/validation"
)

// In a service unit the root of the cgroup mount is normally the host,
// whereas a container may have a private cgroup namespace rooted at "/".
func hostResources() edgeFlowResources {
	raw, err := os.ReadFile("/proc/self/cgroup")
	if err != nil {
		return edgeFlowResources{}
	}
	for line := range strings.SplitSeq(string(raw), "\n") {
		group, ok := strings.CutPrefix(line, "0::")
		if ok && filepath.IsAbs(group) && filepath.Clean(group) == group {
			return sampleFlowResourcesAt(filepath.Join("/sys/fs/cgroup", group), false)
		}
	}
	return edgeFlowResources{}
}

func (s *Service) hostPublicationCurrent(now time.Time) bool {
	idx := s.currentRouteIndex()
	return idx != nil && !idx.publication.Candidate && idx.validUntil.After(now)
}

func (s *Service) hostRequestAllowed(r *http.Request, sni string, now time.Time) bool {
	host := normalizeRouteHost(r.Host)
	idx := s.currentRouteIndex()
	if idx == nil || idx.publication.Candidate || !idx.validUntil.After(now) ||
		host == "" || !strings.EqualFold(host, sni) || r.URL.IsAbs() || r.Method == http.MethodConnect {
		return false
	}
	item, _, owner := idx.match(host, r.URL.Path)
	return item != nil && owner != nil && owner.validUntil.After(now) &&
		s.routeAllowedForThisEdge(item.route) && !s.routeExcluded(item.route)
}

type workerCertificates map[string]*tls.Certificate

func parseWorkerCertificates(pems map[string][]byte) (workerCertificates, error) {
	out := make(workerCertificates, len(pems))
	shared := make(map[[sha256.Size]byte]*tls.Certificate)
	now := time.Now()
	for name, pem := range pems {
		if len(validation.IsDNS1123Subdomain(name)) != 0 {
			return nil, errors.New("invalid certificate name")
		}
		key := sha256.Sum256(pem)
		pair := shared[key]
		if pair == nil {
			var err error
			pair, err = validHostPair(pem, name, now)
			if err != nil {
				return nil, fmt.Errorf("invalid certificate for %s", name)
			}
			shared[key] = pair
		} else if pair.Leaf.VerifyHostname(name) != nil {
			return nil, fmt.Errorf("certificate does not cover %s", name)
		}
		out[name] = pair
	}
	return out, nil
}

// Run the existing Worker directly behind Go TLS and QUIC. No cluster
// listener, projected Pod activation or Caddy administration is required.
func (s *Service) runHostWorker(ctx context.Context, root string, addr netip.AddrPort, pems map[string][]byte) error {
	initial, err := parseWorkerCertificates(pems)
	if err != nil {
		return err
	}
	var live atomic.Pointer[workerCertificates]
	live.Store(&initial)
	valid := func(name string, now time.Time) *tls.Certificate {
		pair := (*live.Load())[strings.ToLower(name)]
		idx := s.currentRouteIndex()
		if pair == nil || idx == nil || idx.publication.Candidate || !idx.validUntil.After(now) ||
			now.Before(pair.Leaf.NotBefore) || !now.Before(pair.Leaf.NotAfter) {
			return nil
		}
		for _, item := range idx.byHost[strings.ToLower(name)] {
			if s.hostTLSAllowed(item.route, idx) {
				return pair
			}
		}
		return nil
	}
	conf := &tls.Config{MinVersion: tls.VersionTLS12, GetCertificate: func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		if pair := valid(hello.ServerName, time.Now()); pair != nil {
			return pair, nil
		}
		return nil, errors.New("no current certificate for server name")
	}}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		now := time.Now()
		if r.TLS == nil || valid(r.TLS.ServerName, now) == nil || !s.hostRequestAllowed(r, r.TLS.ServerName, now) {
			w.WriteHeader(http.StatusMisdirectedRequest)
			return
		}
		for _, header := range []string{"Forwarded", "X-Real-IP", "X-Forwarded-For", "X-Forwarded-Port", edgeClientProtocolHeader, gatewayProof} {
			r.Header.Del(header)
		}
		stripOriginRelayHeaders(r.Header)
		r.Header.Set("X-Fugue-Edge-Route-Host", normalizeRouteHost(r.Host))
		r.Header.Set("X-Forwarded-Host", r.Host)
		r.Header.Set("X-Forwarded-Proto", "https")
		r.Header.Set(edgeClientRemoteAddrHeader, r.RemoteAddr)
		s.handleProxy(w, r)
	})
	tcp, err := s.hostTCP(addr)
	if err != nil {
		return err
	}
	defer tcp.Close()
	udp, err := net.ListenPacket("udp", addr.String())
	if err != nil {
		return err
	}
	defer udp.Close()
	https := &http.Server{Handler: handler, TLSConfig: conf.Clone(), ReadHeaderTimeout: 10 * time.Second, IdleTimeout: 2 * time.Minute,
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			return edgeContextWithDownstreamConn(ctx, conn)
		}}
	h3 := &http3.Server{Handler: handler, TLSConfig: conf.Clone(), IdleTimeout: 2 * time.Minute}
	if d := s.hostDiscovery; d != nil {
		h3.ConnContext = func(ctx context.Context, conn *quic.Conn) context.Context {
			d.quic.Add(1)
			context.AfterFunc(conn.Context(), func() { d.quic.Add(-1) })
			return ctx
		}
	}
	done := make(chan error, 2)
	go func() { done <- https.ServeTLS(tcp, "", "") }()
	go func() { done <- h3.Serve(udp) }()
	runCtx, cancel := context.WithCancel(ctx)
	s.startHeartbeatLoop(runCtx)
	defer func() {
		cancel()
		// Both listeners stop admitting new connections before we wait
		// for established streams. Retirement is a separate Fleet decision.
		ended := make(chan struct{})
		go func() { _ = https.Shutdown(context.Background()); close(ended) }()
		_ = h3.Shutdown(context.Background())
		<-ended
	}()
	pendingCertificates := make(map[string]time.Time)
	tick := time.NewTicker(s.syncInterval())
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case err := <-done:
			return fmt.Errorf("standalone Worker listener exited: %w", err)
		case <-tick.C:
			_ = s.SyncOnce(ctx)
			now := time.Now()
			if !s.hostPublicationCurrent(now) {
				continue
			}
			next, err := s.selectHostCertificates(ctx, root, now, pendingCertificates)
			if err != nil {
				return err
			}
			if !sameCertificates(pems, next) {
				parsed, err := parseWorkerCertificates(next)
				if err != nil {
					return err
				}
				if s.hostDiscovery != nil {
					s.hostDiscovery.leaves.Store(nil)
				}
				live.Store(&parsed)
				if s.hostDiscovery != nil {
					s.hostDiscovery.leaves.Store(parsed.leaves())
				}
				pems = next
			}
		}
	}
}

// HTTP-01 and HTTPS redirects do not forward application requests.
// One listener is shared by both engines for the lifetime of this generation.
func (s *Service) startHostHTTP(secure netip.AddrPort, fail context.CancelCauseFunc) (func(), error) {
	addr, err := netip.ParseAddrPort(s.Config.CaddyHTTPListenAddr)
	if err != nil || addr.Addr() != secure.Addr() || addr.Port() == 0 || addr == secure {
		return nil, errors.New("invalid standalone challenge listener")
	}
	socket, err := s.hostTCP(addr)
	if err != nil {
		return nil, err
	}
	srv := &http.Server{ReadHeaderTimeout: 5 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if s.draining() {
				w.Header().Set("Connection", "close")
			}
			if r.URL.IsAbs() || !strings.HasPrefix(r.URL.Path, "/") {
				w.WriteHeader(400)
				return
			}
			if strings.HasPrefix(r.URL.Path, "/.well-known/acme-challenge/") {
				s.handleSharedHTTP01Challenge(w, r)
				return
			}
			host := normalizeRouteHost(r.Host)
			if !s.hostRequestAllowed(r, host, time.Now()) {
				w.WriteHeader(http.StatusMisdirectedRequest)
				return
			}
			w.Header().Set("Location", "https://"+host+r.URL.RequestURI())
			w.WriteHeader(http.StatusPermanentRedirect)
		})}
	go func() {
		if err := srv.Serve(socket); err != nil && !errors.Is(err, http.ErrServerClosed) {
			fail(fmt.Errorf("standalone HTTP listener: %w", err))
		}
	}()
	return func() { _ = srv.Shutdown(context.Background()) }, nil
}
