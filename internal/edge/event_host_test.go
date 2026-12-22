package edge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func startupHost(t *testing.T, fetch roundTripFunc) *Service {
	t.Helper()
	s := newTestEdgeControlCacheService(t, config.EdgeConfig{
		APIURL: "https://api.example.invalid", EdgeToken: "fixture",
		CachePath: filepath.Join(t.TempDir(), "routes.json"), SyncInterval: 15 * time.Second,
	}, log.New(io.Discard, "", 0))
	s.HTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("offline")
	})}
	// The cache-only helper does not need a usable reader, but polling does.
	mustNoErr(t, os.WriteFile(s.RouteBundleSource.TokenFile, []byte("test-route-reader-0123456789abcdef"), 0o600))
	s.RouteBundleHTTPClient = &http.Client{Transport: fetch}
	return s
}

func TestHostStartupRetainsExpiredSequenceUntilAuthorized(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		cached := testEdgeControlCacheFile("prior", 2, 0, start.Add(-time.Hour), 30*time.Minute)
		calls := 0
		s := startupHost(t, func(*http.Request) (*http.Response, error) {
			calls++
			w := httptest.NewRecorder()
			switch calls {
			case 1:
				return nil, errors.New("offline")
			case 2:
				w.Header().Set("ETag", cached.ETag)
				w.Header().Set(edgeControlGroupHeader, testCacheEdgeGroupID)
				w.Header().Set(edgeControlGenerationHeader, cached.Bundle.Generation)
				w.Header().Set(edgeControlPublicationHeader, "2")
				w.Header().Set(edgeControlRecoveryEpochHeader, "0")
				w.WriteHeader(http.StatusNotModified)
			case 3, 4, 5:
				seq := uint64(3)
				// Still signed, but older than the cached publication.
				if calls == 3 {
					seq = 1
				}
				next := testEdgeControlCacheFile("next", seq, 0, time.Now(), time.Hour)
				if calls == 4 {
					next.Bundle.Routes[0].UpstreamURL = "https://tampered.invalid"
				}
				writeTestEdgeControlBundle(w, next.Bundle, testCacheEdgeGroupID, seq)
			default:
				t.Fatalf("startup failed to accept fresh routes after %d polls", calls)
			}
			return w.Result(), nil
		})
		writeTestCache(t, s.Config.CachePath, cached)
		mustNoErr(t, s.LoadCache())
		if s.hostPublicationCurrent(start) {
			t.Fatal("expired route authorized before synchronization")
		}
		ctx, cancel := context.WithTimeout(t.Context(), 5*s.syncInterval())
		defer cancel()
		mustNoErr(t, s.syncHostStartup(ctx, false))
		pub, bundle := s.currentRoutePublicationAndBundle()
		if calls != 5 || time.Since(start) != 4*s.syncInterval() || pub.PublicationSequence != 3 || bundle == nil || bundle.Generation != "next" || !s.hostPublicationCurrent(time.Now()) {
			t.Fatalf("startup on poll %d after %s with sequence %d, want verified sequence 3 on fifth poll", calls, time.Since(start), pub.PublicationSequence)
		}
	})
}

func TestHostStartupColdPreflightAndOfflineRestart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		calls := 0
		start := time.Now()
		s := startupHost(t, func(*http.Request) (*http.Response, error) {
			calls++
			return nil, errors.New("offline")
		})
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if err := s.syncHostStartup(ctx, false); !errors.Is(err, context.DeadlineExceeded) || calls != 1 || time.Since(start) != time.Second {
			t.Fatalf("empty cache must wait until canceled, got %v after %d fetches in %s", err, calls, time.Since(start))
		}
		writeTestCache(t, s.Config.CachePath, testEdgeControlCacheFile("valid", 2, 0, start, time.Hour))
		mustNoErr(t, s.LoadCache())
		mustNoErr(t, s.syncHostStartup(t.Context(), false))
		if calls != 2 || time.Since(start) != time.Second {
			t.Fatal("restart delayed despite a current verified cache")
		}
		if err := s.syncHostStartup(t.Context(), true); err == nil || calls != 3 || time.Since(start) != time.Second {
			t.Fatalf("offline preflight must fail on its first fetch even with a current cache, got %v after %d fetches", err, calls)
		}
	})
}

func hostProxyDirectory(t *testing.T) string {
	t.Helper()
	bin := os.Getenv("FUGUE_TEST_HAPROXY_BINARY")
	if bin == "" {
		t.Skip("set FUGUE_TEST_HAPROXY_BINARY for Linux host integration")
	}
	dir := testkit.Must(os.MkdirTemp("", "host-"))(t)
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	if err := os.Symlink(bin, filepath.Join(dir, "haproxy")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	return dir
}

// The worker-only proxy, proof, TLS roots and listener are one running
// generation. Each protocol test controls its own origin and cancellation.
type workerHostFixture struct {
	plane *eventPlane
	addr  netip.AddrPort
	host  string
	certs map[string][]byte
	roots *x509.CertPool
	proof []byte
	ended <-chan error
}

func startWorkerHost(t *testing.T, ctx context.Context, dir string, origin http.RoundTripper) workerHostFixture {
	t.Helper()
	p, _, _ := fixtureEventPlane(t)
	p.host, p.quic = true, true
	p.service.hostDrain = new(atomic.Bool)
	clear(p.pools)
	p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	p.service.proxyBase = origin
	host := "app.example.test"
	crt, key := testCaddyTLSKeyPair(t, host)
	certs := map[string][]byte{host: []byte(crt + "\n" + key + "\n")}
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(crt))
	l := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
	addr := netip.MustParseAddrPort(l.Addr().String())
	_ = l.Close()
	proof := fixturePublicProbe(t, p.service, host, certs)
	p.service.hostDiscovery.address = addr
	if err := p.stageHost(dir, addr, nil, certs); err != nil {
		t.Fatal(err)
	}
	ended := make(chan error, 1)
	go func() { ended <- p.run(ctx, dir, func() error { return nil }) }()
	for {
		c, err := net.DialTimeout("tcp4", addr.String(), time.Second)
		if err == nil {
			_ = c.Close()
			break
		}
		select {
		case err := <-ended:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	return workerHostFixture{plane: p, addr: addr, host: host, certs: certs, roots: roots, proof: proof, ended: ended}
}

// Exercise the host's actual listener pair, per-SNI certificate list, and
// the Unix-socket Worker. No address or credentials from a cluster are used.
func TestEventHostWorker(t *testing.T) {
	dir := hostProxyDirectory(t)
	payload := bytes.Repeat([]byte("x"), 1456108)
	var calls atomic.Int32
	stoppedReads := make(chan string, 2)
	origin := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		if req.Method == http.MethodGet {
			reader, writer := io.Pipe()
			go func() {
				defer writer.Close()
				_, _ = io.WriteString(writer, "data: live\n\n")
				<-req.Context().Done()
				stoppedReads <- req.URL.Path
			}()
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: reader, ContentLength: -1}, nil
		}
		got, err := io.ReadAll(req.Body)
		if err != nil || !bytes.Equal(got, payload) || req.Host != "origin.example.test" || req.Header.Get("X-Fugue-Release-ID") != "release-a" ||
			req.Header.Get("X-Forwarded-For") != "127.0.0.1" {
			t.Errorf("body, host or client address changed: %v, %d, %s, %s", err, len(got), req.Host, req.Header.Get("X-Forwarded-For"))
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Alt-Svc": {`h3=":8443"`}, "Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: hello\n\n"))}, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	site := startWorkerHost(t, ctx, dir, origin)
	p, host, addr := site.plane, site.host, site.addr
	certs, roots, proof, ended := site.certs, site.roots, site.proof, site.ended
	// A host with no signed instance pools needs no transfer-filter RPC.
	// An unavailable direct policy socket must not reject Worker SSE.
	for _, name := range []string{"policy.sock", "progress.sock", "meter.lua"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(err) {
			t.Errorf("Worker-only generation depends on %s", name)
		}
	}
	if status, message, at := p.service.heartbeatTLS(ctx, Status{}); status != "ready" || at == nil {
		t.Fatalf("TCP listener without a QUIC grant should be ready: %s %s", status, message)
	}
	cfg := &tls.Config{RootCAs: roots, ServerName: host}
	h2 := &http.Transport{TLSClientConfig: cfg.Clone(), ForceAttemptHTTP2: true}
	defer h2.CloseIdleConnections()
	h3 := &http3.Transport{TLSClientConfig: cfg.Clone()}
	defer h3.Close()
	// Hold two reads across a POST on each public protocol. Closing one
	// stream must propagate to that origin without canceling its sibling.
	reads := make(map[string]io.ReadCloser)
	for path, tr := range map[string]http.RoundTripper{"/tcp": h2, "/quic": h3} {
		request := testkit.Must(http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr.String()+path, nil))(t)
		request.Host = host
		request.Header.Set("Accept", "text/event-stream")
		resp := testkit.Must(tr.RoundTrip(request))(t)
		first := make([]byte, len("data: live\n\n"))
		if _, err := io.ReadFull(resp.Body, first); err != nil || string(first) != "data: live\n\n" || resp.StatusCode != 200 {
			t.Fatalf("open %s failed: status %d, data %q, err %v", path, resp.StatusCode, first, err)
		}
		reads[path] = resp.Body
	}
	// Neither a wildcard SAN nor a pending refresh grants any other SNI.
	// Both existing streams must survive additions and withdrawals.
	wildcard, wildcardKey := testCaddyTLSKeyPair(t, "*.sites.example.test")
	shared := []byte(wildcard + "\n" + wildcardKey + "\n")
	first, second := "first.sites.example.test", "second.sites.example.test"
	other := "absent.sites.example.test"
	pair := testkit.Must(validHostPair(shared, first, time.Now()))(t)
	withFirst := map[string][]byte{host: certs[host], first: shared}
	withSecond := map[string][]byte{host: certs[host], second: shared}
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, certs, withFirst))
	testkit.NoErr(t, probePair(ctx, addr, first, pair))
	assertHostSNIAbsent(t, ctx, addr, other, pair)
	// A bad replacement must not revoke the previously authorized name.
	if err := p.rotateHostCertificates(ctx, dir, withFirst, map[string][]byte{host: certs[host], "outside.example.test": shared}); err == nil {
		t.Fatal("accepted an unrelated wildcard")
	}
	testkit.NoErr(t, probePair(ctx, addr, first, pair))
	both := map[string][]byte{host: certs[host], first: shared, second: shared}
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, withFirst, both))
	testkit.NoErr(t, probePair(ctx, addr, first, pair))
	testkit.NoErr(t, probePair(ctx, addr, second, pair))
	assertHostSNIAbsent(t, ctx, addr, other, pair)
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, both, withSecond))
	assertHostSNIAbsent(t, ctx, addr, first, pair)
	testkit.NoErr(t, probePair(ctx, addr, second, pair))
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, withSecond, withFirst))
	assertHostSNIAbsent(t, ctx, addr, second, pair)
	testkit.NoErr(t, probePair(ctx, addr, first, pair))
	// Exercise multiple bounded records, crossing the runtime command
	// size limit in aggregate. Only explicit names may match the SAN.
	many := map[string][]byte{host: certs[host], first: shared}
	for i := range 360 {
		many[fmt.Sprintf("shared%04d.sites.example.test", i)] = shared
	}
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, withFirst, many))
	testkit.NoErr(t, probePair(ctx, addr, "shared0359.sites.example.test", pair))
	assertHostSNIAbsent(t, ctx, addr, other, pair)
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, many, certs))
	assertHostSNIAbsent(t, ctx, addr, first, pair)
	select {
	case path := <-stoppedReads:
		t.Fatalf("certificate change canceled %s", path)
	default:
	}
	for i, check := range []struct {
		tr     http.RoundTripper
		major  int
		name   string
		accept string
		want   int
	}{
		{h2, 2, host, "application/json", 200}, {h3, 3, host, "text/event-stream", 200},
		{h2, 2, host, "text/event-stream", 200}, {h3, 3, "other.example.test", "application/json", 503},
		{h3, 3, strings.ToUpper(host) + ":443", "text/event-stream", 200},
		{h3, 3, host + ":8443", "text/event-stream", 503},
	} {
		advertisement := ""
		if i == 1 {
			p.service.observeHostProbe(proof, time.Now())
		}
		if i == 2 {
			advertisement = externalHTTP3Announcement
		}
		r := testkit.Must(http.NewRequestWithContext(ctx, "POST", "https://"+addr.String()+"/v1/tasks", bytes.NewReader(payload)))(t)
		r.Host = check.name
		r.GetBody = nil
		r.Header.Set("Accept", check.accept)
		r.Header.Set("X-Forwarded-For", "192.0.2.1")
		resp, err := check.tr.RoundTrip(r)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.ProtoMajor != check.major || resp.StatusCode != check.want || err != nil || resp.Header.Get("Alt-Svc") != advertisement || (check.want == 200 && string(body) != "data: hello\n\n") {
			t.Fatalf("want %d over HTTP/%d and announcement %q, got %s %d %q %v announcement=%q", check.want, check.major, advertisement, resp.Proto, resp.StatusCode, body, err, resp.Header.Get("Alt-Svc"))
		}
	}
	for _, path := range []string{"/quic", "/tcp"} {
		testkit.NoErr(t, reads[path].Close())
		select {
		case got := <-stoppedReads:
			if got != path {
				t.Fatalf("closing %s canceled %s", path, got)
			}
		case <-ctx.Done():
			t.Fatal("closed read did not cancel its origin")
		}
	}
	p.service.hostDrain.Store(true)
	state, err := p.activity(ctx, dir)
	// The origin sees cancellation before the final Worker defer retires
	// the request. Observe its completion before checking the idle sockets.
	for err == nil && state.Requests > 0 && ctx.Err() == nil {
		time.Sleep(5 * time.Millisecond)
		state, err = p.activity(ctx, dir)
	}
	if err != nil || !state.Draining || state.TCP < 1 || state.QUIC < 1 || state.Requests != 0 {
		t.Fatalf("idle established H2 and H3 must prevent handoff: %+v, %v", state, err)
	}
	p.service.hostDrain.Store(false)
	// The original H2 client trusts only the previous leaf. Reusing that
	// connection after rotation must not require accepting the new identity.
	nextCert, nextKey := testCaddyTLSKeyPair(t, host)
	next := map[string][]byte{host: []byte(nextCert + "\n" + nextKey + "\n")}
	if err := p.rotateHostCertificates(ctx, dir, certs, next); err != nil {
		t.Fatal(err)
	}
	var reused atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) }}
	request := testkit.Must(http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), "POST", "https://"+addr.String()+"/v1/tasks", bytes.NewReader(payload)))(t)
	request.Host = host
	request.GetBody = nil
	request.Header.Set("Accept", "application/json")
	res, err := h2.RoundTrip(request)
	if err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(res.Body)
	_ = res.Body.Close()
	if err != nil || !reused.Load() || res.StatusCode != 200 || string(data) != "data: hello\n\n" {
		t.Fatalf("existing session lost during renewal: %t %d %v", reused.Load(), res.StatusCode, err)
	}
	if err = p.rotateHostCertificates(ctx, dir, next, map[string][]byte{host: []byte("bad key")}); err == nil {
		t.Fatal("invalid replacement accepted")
	}
	if err = probePair(ctx, addr, host, testkit.Must(validHostPair(next[host], host, time.Now()))(t)); err != nil {
		t.Fatalf("bad rotation replaced live credentials: %v", err)
	}
	// The last removal must leave an empty, strict listener from
	// which the very same process can recover.
	empty := map[string][]byte{}
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, next, empty))
	rotated := testkit.Must(validHostPair(next[host], host, time.Now()))(t)
	assertHostSNIAbsent(t, ctx, addr, host, rotated)
	for _, tr := range []http.RoundTripper{h2, h3} {
		req := testkit.Must(http.NewRequestWithContext(ctx, http.MethodGet, "https://"+addr.String()+"/revoked", nil))(t)
		req.Host = host
		var reusedRevoked atomic.Bool
		req = req.WithContext(httptrace.WithClientTrace(ctx, &httptrace.ClientTrace{GotConn: func(in httptrace.GotConnInfo) { reusedRevoked.Store(in.Reused) }}))
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("revoked %T connection, reused=%t, calls=%d: %v", tr, reusedRevoked.Load(), calls.Load(), err)
		}
		resp.Body.Close()
		if !reusedRevoked.Load() || resp.StatusCode != http.StatusMisdirectedRequest {
			t.Fatalf("revoked host on established %s returned %d", resp.Proto, resp.StatusCode)
		}
	}
	testkit.NoErr(t, p.rotateHostCertificates(ctx, dir, empty, next))
	testkit.NoErr(t, probePair(ctx, addr, host, rotated))
	h2.CloseIdleConnections()
	_ = h3.Close()
	cancel()
	if err := <-ended; !errors.Is(err, context.Canceled) {
		t.Fatalf("drain: %v", err)
	}
	if calls.Load() != 7 {
		t.Fatalf("unexpected dispatches %d", calls.Load())
	}
}

func assertHostSNIAbsent(t *testing.T, ctx context.Context, addr netip.AddrPort, host string, pair *tls.Certificate) {
	t.Helper()
	if err := probeTCP(ctx, addr, host, pair.Leaf); err == nil || ctx.Err() != nil {
		t.Fatalf("TCP did not reject %s while the listener was live: %v", host, err)
	}
	roots := x509.NewCertPool()
	roots.AddCert(pair.Leaf)
	deadline, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	conn, err := quic.DialAddr(deadline, addr.String(), &tls.Config{RootCAs: roots, ServerName: host, NextProtos: []string{"h3"}}, nil)
	if conn != nil {
		_ = conn.CloseWithError(0, "")
	}
	var cause *quic.TransportError
	if !errors.As(err, &cause) || !cause.Remote || cause.ErrorCode < 0x100 || cause.ErrorCode > 0x1ff {
		t.Fatalf("QUIC expected a TLS rejection of %s, got %v", host, err)
	}
}

func fixturePublicProbe(t *testing.T, s *Service, host string, certs map[string][]byte) []byte {
	t.Helper()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	testkit.NoErr(t, err)
	s.Config.EdgeInstanceUID = "instance"
	s.Config.EdgeReleaseEpoch = "epoch"
	d := &hostDiscovery{pub: pub, invocation: "invocation"}
	s.hostDiscovery = d
	testkit.NoErr(t, d.setLeaves(certs))
	match, _, _ := s.currentRouteIndex().match(host, "/")
	if match == nil || match.proofDigest == "" {
		t.Fatal("missing root proof")
	}
	now := time.Now().UTC()
	proof := hostProbe{Node: s.Config.EdgeID, Group: s.Config.EdgeGroupID, Instance: s.Config.EdgeInstanceUID, Epoch: s.Config.EdgeReleaseEpoch, Invocation: d.invocation, Issued: now, Until: now.Add(90 * time.Second), Domains: map[string]domainProbe{host: {Root: match.proofDigest, Leaf: eventHash((*d.leaves.Load())[host].Raw)}}}
	proof.Signature = ed25519.Sign(priv, proof.message())
	return testkit.Must(json.Marshal(proof))(t)
}

func TestEventHostDrainPausesPeerProbes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		p, _, _ := fixtureEventPlane(t)
		s := p.service
		host := "app.example.test"
		cert, key := testCaddyTLSKeyPair(t, host)
		proof := fixturePublicProbe(t, s, host, map[string][]byte{host: []byte(cert + "\n" + key)})
		s.hostDrain = new(atomic.Bool)
		s.hostDrain.Store(true)
		s.RouteBundleSource.URL = "https://observer.example.test/routes"
		var rounds atomic.Int32
		s.RouteBundleHTTPClient = &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			if req.Header.Get("Accept") != observationMedia {
				return nil, errors.New("unexpected use of peer transport")
			}
			rounds.Add(1)
			return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {observationMedia}}, Body: io.NopCloser(bytes.NewReader(proof))}, nil
		})}
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		go s.watchHostObservations(ctx)
		synctest.Wait()
		time.Sleep(30 * time.Second)
		synctest.Wait()
		if n := rounds.Load(); n != 0 {
			t.Fatalf("a host started drained opened %d peer probe rounds", n)
		}

		s.hostDrain.Store(false)
		time.Sleep(3 * time.Second)
		synctest.Wait()
		if rounds.Load() != 1 || s.hostListenerDecision(host, time.Now()).reason != discoveryAllowed {
			t.Fatal("resuming did not obtain a fresh, verified peer observation")
		}
		time.Sleep(25 * time.Second)
		synctest.Wait()
		if rounds.Load() != 2 {
			t.Fatalf("expected two rounds at the ordinary cadence, got %d", rounds.Load())
		}
		last := s.hostDiscovery.current.Load()
		s.hostDrain.Store(true)
		time.Sleep(26 * time.Second)
		synctest.Wait()
		if rounds.Load() != 2 || s.hostDiscovery.current.Load() != last {
			t.Fatal("drain changed the last observation or initiated another QUIC probe")
		}
		if s.discoveryFor(host, time.Now()).reason != discoveryDisabled {
			t.Fatal("drained host advertised an existing observation")
		}
		time.Sleep(10 * time.Second)
		synctest.Wait()
		if s.hostListenerDecision(host, time.Now()).reason != listenerExpired {
			t.Fatal("drain extended the original proof lifetime")
		}
	})
}

func TestEventPublicProbeBindsHostInvocationAndLeaf(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.host = true
	s := p.service
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	testkit.NoErr(t, p.setReceipts(filepath.Join(t.TempDir(), "outbox")))
	host := "app.example.test"
	cert, key := testCaddyTLSKeyPair(t, host)
	proof := fixturePublicProbe(t, s, host, map[string][]byte{host: []byte(cert + "\n" + key)})
	token := claimTestStream(t, p)
	defer p.receipt(token + " abort 0 0")
	now := time.Now()
	if p.announcements(now) != "" {
		t.Fatal("unverified listener advertised")
	}
	s.observeHostProbe(proof, now)
	if p.announcements(now) == "" || p.announcements(now.Add(91*time.Second)) != "" || s.hostListenerDecision("another.example.test", now).reason == discoveryAllowed {
		t.Fatal("unexpected domain or evidence lifetime")
	}
	p.listenerTLS = &s.hostDiscovery.leaves
	offer, code := p.admit(t.Context(), streamRequest)
	if code != 200 || offer == "" {
		t.Fatalf("missing pending offer: %d", code)
	}
	table := p.listenerTLS.Swap(&hostLeaves{})
	if p.claim(offer) != "" || p.announcements(now) != "" {
		t.Fatal("withdrawal allowed a pending claim or announcement")
	}
	p.expireOffer(offer)
	if _, code := p.admit(t.Context(), streamRequest); code == 200 || p.active[token] == nil {
		t.Fatal("withdrawal must block new dispatch and retain active requests")
	}
	p.listenerTLS.Store(table)
	next := &eventPlane{service: s, pools: p.pools}
	p.suspendDirect()
	if _, code := p.admit(t.Context(), streamRequest); code == 200 || p.announcements(now) != "" || p.active[token] == nil {
		t.Fatal("suspension must block new dispatch and preserve active receipts")
	}
	if !p.refresh(next) || p.announcements(now) == "" {
		t.Fatal("a valid renewal must recover the original installation")
	}
	renewed, newKey := testCaddyTLSKeyPair(t, host)
	testkit.NoErr(t, s.hostDiscovery.setLeaves(map[string][]byte{host: []byte(renewed + "\n" + newKey)}))
	if p.announcements(now) != "" {
		t.Fatal("expired probe reused after certificate rotation")
	}
	s.hostDiscovery.invocation = "next"
	s.observeHostProbe(proof, now)
	if s.hostDiscovery.current.Load() != nil {
		t.Fatal("reused previous service invocation")
	}
}

func startHostTestListener(t *testing.T, s *Service, host string) (*http.Server, map[string][]byte) {
	t.Helper()
	crt, key := testCaddyTLSKeyPair(t, host)
	certs := map[string][]byte{host: []byte(crt + "\n" + key)}
	pair := testkit.Must(validHostPair(certs[host], host, time.Now()))(t)
	fixturePublicProbe(t, s, host, certs)
	server := &http.Server{TLSConfig: &tls.Config{Certificates: []tls.Certificate{*pair}}, Handler: http.NotFoundHandler(), ErrorLog: log.New(io.Discard, "", 0)}
	l := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
	s.hostDiscovery.address = netip.MustParseAddrPort(l.Addr().String())
	go func() { _ = server.ServeTLS(l, "", "") }()
	t.Cleanup(func() { _ = server.Close() })
	return server, certs
}

func TestHostHeartbeatCountsTheSameRoutedNamesAsCaddy(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	s := p.service
	s.Config.APIURL = "https://control.example.test"
	bundle, _ := s.Bundle()
	host := bundle.Routes[0].Hostname
	subpath := bundle.Routes[0]
	subpath.PathPrefix = "/nested"
	dnsOnly := bundle.Routes[0]
	dnsOnly.Hostname = "dns-only.example.test"
	dnsOnly.RoutePolicy = model.EdgeRoutePolicyRouteAOnly
	bundle.Routes = append(bundle.Routes, subpath, dnsOnly)
	s.recordSyncSuccess(bundle, "", time.Now(), false)
	want := len(s.uniqueBundleHosts(bundle))
	if want != 1 || len(s.currentRouteIndex().byHost[host]) != 2 {
		t.Fatal("test requires two eligible paths on one host and one DNS-only name")
	}

	startHostTestListener(t, s, host)

	req, metrics, err := s.newHeartbeatRequest(t.Context())
	testkit.NoErr(t, err)
	defer req.Body.Close()
	var body struct {
		TLS     string `json:"tls_status"`
		Applied string `json:"caddy_applied_version"`
		Count   int    `json:"caddy_route_count"`
	}
	testkit.NoErr(t, json.NewDecoder(req.Body).Decode(&body))
	if body.TLS != "ready" || body.Applied != bundle.Version || body.Count != want || metrics.CaddyRouteCount != want {
		t.Fatalf("heartbeat = %+v, telemetry count = %d, want verified %q with %d distinct name", body, metrics.CaddyRouteCount, bundle.Version, want)
	}
}

func TestHostReadinessChecksListenerAndAuthorizedLeaf(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	s := p.service
	host := "app.example.test"
	server, certs := startHostTestListener(t, s, host)
	check := func(want string) {
		t.Helper()
		state, why, at := s.heartbeatTLS(t.Context(), Status{})
		if state != want || (at != nil) != (state == "ready") {
			t.Fatalf("TLS heartbeat %q %q at %v, want %q", state, why, at, want)
		}
	}
	check("ready")
	idx := s.currentRouteIndex()
	if s.appliedHostIndex(idx.bundleVersion) != idx {
		t.Fatal("complete listener could not prove the current publication")
	}
	testkit.NoErr(t, s.hostDiscovery.setLeaves(map[string][]byte{}))
	check("pending")
	if s.appliedHostIndex(idx.bundleVersion) != nil {
		t.Fatal("withdrawn listener still offered serving proof")
	}
	s.hostDiscovery.leaves.Store(nil)
	check("pending")
	renewed, newKey := testCaddyTLSKeyPair(t, host)
	testkit.NoErr(t, s.hostDiscovery.setLeaves(map[string][]byte{host: []byte(renewed + "\n" + newKey)}))
	check("error")
	testkit.NoErr(t, s.hostDiscovery.setLeaves(certs))
	check("ready")
	testkit.NoErr(t, server.Close())
	check("error")
}

// Exercise the same sockets across withdraw and resume. Leave the origin
// bodies open while sending non-replayable uploads and require one dispatch
// per unique path, including the uploads racing with the notification.
func TestEventRetireHostConnections(t *testing.T) {
	dir := hostProxyDirectory(t)
	release := make(chan struct{})
	payload := bytes.Repeat([]byte("x"), 1456108)
	var dispatched sync.Map
	origin := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if _, duplicate := dispatched.LoadOrStore(req.URL.Path, true); duplicate {
			t.Errorf("duplicate origin request %s", req.URL.Path)
		}
		if req.Method == http.MethodPost {
			got, err := io.ReadAll(req.Body)
			if err != nil || !bytes.Equal(got, payload) {
				t.Errorf("incomplete upload %s (%d bytes): %v", req.URL.Path, len(got), err)
			}
			return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/plain"}}, Body: io.NopCloser(strings.NewReader("uploaded"))}, nil
		}
		reader, writer := io.Pipe()
		go func() {
			defer writer.Close()
			_, _ = io.WriteString(writer, "data: held\n\n")
			select {
			case <-req.Context().Done():
			case <-release:
				_, _ = io.WriteString(writer, "data: delivered\n\n")
			}
		}()
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: reader, ContentLength: -1}, nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Second)
	defer cancel()
	site := startWorkerHost(t, ctx, dir, origin)
	host, addr := site.host, site.addr
	cfg := &tls.Config{RootCAs: site.roots, ServerName: host}
	h1 := &http.Transport{TLSClientConfig: cfg.Clone()}
	defer h1.CloseIdleConnections()
	h2 := &http.Transport{TLSClientConfig: cfg.Clone(), ForceAttemptHTTP2: true}
	defer h2.CloseIdleConnections()
	h3 := &http3.Transport{TLSClientConfig: cfg.Clone()}
	defer h3.Close()
	clients := map[int]http.RoundTripper{1: h1, 2: h2, 3: h3}
	call := func(major int, phase string, body io.Reader, wantReuse bool) *http.Response {
		t.Helper()
		method := http.MethodGet
		if body != nil {
			method = http.MethodPost
		}
		var reused atomic.Bool
		var connected atomic.Bool
		trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
			reused.Store(info.Reused)
			connected.Store(true)
		}}
		path := fmt.Sprintf("/%s/%d", phase, major)
		r := testkit.Must(http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), method, "https://"+addr.String()+path, body))(t)
		r.Host, r.GetBody = host, nil
		if method == http.MethodGet {
			r.Header.Set("Accept", "text/event-stream")
		}
		resp, err := clients[major].RoundTrip(r)
		if err != nil {
			t.Fatalf("%s %s: %v", method, path, err)
		}
		if !connected.Load() {
			t.Fatalf("missing connection trace for %s", path)
		}
		if resp.ProtoMajor != major || resp.StatusCode != 200 || reused.Load() != wantReuse {
			t.Fatalf("%s %s: %s %d, reused=%t, want reuse=%t", method, path, resp.Proto, resp.StatusCode, reused.Load(), wantReuse)
		}
		if _, ok := dispatched.Load(path); !ok {
			t.Fatalf("missing origin request %s", path)
		}
		return resp
	}
	upload := func(major int, phase string, wantReuse, draining bool) {
		t.Helper()
		resp := call(major, phase, bytes.NewReader(payload), wantReuse)
		defer resp.Body.Close()
		got, err := io.ReadAll(resp.Body)
		if err != nil || string(got) != "uploaded" {
			t.Fatalf("%s H%d upload: %q %v", phase, major, got, err)
		}
		if major == 1 && resp.Close != draining {
			t.Errorf("%s H1 close=%t, want %t", phase, resp.Close, draining)
		}
	}
	upload(1, "warm", false, false)
	streams := map[int]io.ReadCloser{}
	for _, major := range []int{2, 3} {
		resp := call(major, "reading", nil, false)
		streams[major] = resp.Body
		got := make([]byte, len("data: held\n\n"))
		if _, err := io.ReadFull(resp.Body, got); err != nil || string(got) != "data: held\n\n" {
			t.Fatalf("H%d initial body: %q %v", major, got, err)
		}
	}
	for major := 1; major <= 3; major++ {
		upload(major, "serving", true, false)
	}
	testkit.NoErr(t, setHostRetirement(ctx, dir, true))
	for major := 1; major <= 3; major++ {
		upload(major, "withdraw", true, true)
	}
	close(release)
	for major, body := range streams {
		got, err := io.ReadAll(body)
		body.Close()
		if err != nil || string(got) != "data: delivered\n\n" {
			t.Fatalf("H%d interrupted: %q %v", major, got, err)
		}
	}
	// The listener must still accept direct clients and independent probes.
	for major := 1; major <= 3; major++ {
		upload(major, "withdrawn", false, true)
	}
	testkit.NoErr(t, setHostRetirement(ctx, dir, false))
	for major := 1; major <= 3; major++ {
		upload(major, "resume", false, false)
		upload(major, "serving-again", true, false)
	}
	h1.CloseIdleConnections()
	h2.CloseIdleConnections()
	_ = h3.Close()
	cancel()
	if err := <-site.ended; !errors.Is(err, context.Canceled) {
		t.Fatalf("exit: %v", err)
	}
}
