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
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/quic-go/quic-go/http3"
)

// Exercise the host's actual listener pair, per-SNI certificate list, and
// the Unix-socket Worker. No address or credentials from a cluster are used.
func TestEventHostWorker(t *testing.T) {
	bin := os.Getenv("FUGUE_TEST_HAPROXY_BINARY")
	if bin == "" {
		t.Skip("set FUGUE_TEST_HAPROXY_BINARY for Linux host integration")
	}
	dir := testkit.Must(os.MkdirTemp("", "host-"))(t)
	defer os.RemoveAll(dir)
	if err := os.Symlink(bin, filepath.Join(dir, "haproxy")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	p, _, _ := fixtureEventPlane(t)
	p.host, p.quic = true, true
	p.service.hostDrain = new(atomic.Bool)
	clear(p.pools)
	p.service.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	payload := bytes.Repeat([]byte("x"), 1456108)
	var calls atomic.Int32
	p.service.proxyBase = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		calls.Add(1)
		got, err := io.ReadAll(req.Body)
		if err != nil || !bytes.Equal(got, payload) || req.Host != "origin.example.test" || req.Header.Get("X-Fugue-Release-ID") != "release-a" ||
			req.Header.Get("X-Forwarded-For") != "127.0.0.1" {
			t.Errorf("body, host or client address changed: %v, %d, %s, %s", err, len(got), req.Host, req.Header.Get("X-Forwarded-For"))
		}
		return &http.Response{StatusCode: 200, Header: http.Header{"Alt-Svc": {`h3=":8443"`}, "Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: hello\n\n"))}, nil
	})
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
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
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
	if status, message, at := p.service.heartbeatTLS(ctx, Status{}); status != "ready" || at == nil {
		t.Fatalf("TCP listener without a QUIC grant should be ready: %s %s", status, message)
	}
	cfg := &tls.Config{RootCAs: roots, ServerName: host}
	h2 := &http.Transport{TLSClientConfig: cfg.Clone(), ForceAttemptHTTP2: true}
	defer h2.CloseIdleConnections()
	h3 := &http3.Transport{TLSClientConfig: cfg.Clone()}
	defer h3.Close()
	for i, check := range []struct {
		tr     http.RoundTripper
		major  int
		name   string
		accept string
		want   int
	}{
		{h2, 2, host, "application/json", 200}, {h3, 3, host, "text/event-stream", 200},
		{h2, 2, host, "text/event-stream", 200}, {h3, 3, "other.example.test", "application/json", 503},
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
	p.service.hostDrain.Store(true)
	state, err := p.activity(ctx, dir)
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
	h2.CloseIdleConnections()
	_ = h3.Close()
	cancel()
	if err := <-ended; !errors.Is(err, context.Canceled) {
		t.Fatalf("drain: %v", err)
	}
	if calls.Load() != 4 {
		t.Fatalf("unexpected dispatches %d", calls.Load())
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

func TestEventPublicProbeBindsHostInvocationAndLeaf(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	p.host = true
	s := p.service
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	testkit.NoErr(t, p.setReceipts(filepath.Join(t.TempDir(), "outbox")))
	host := "app.example.test"
	cert, key := testCaddyTLSKeyPair(t, host)
	proof := fixturePublicProbe(t, s, host, map[string][]byte{host: []byte(cert + "\n" + key)})
	grant, code := p.admit(t.Context(), streamRequest)
	if code != 200 {
		t.Fatal(code)
	}
	token := strings.Fields(grant)[0]
	defer p.receipt(token + " abort 0 0")
	now := time.Now()
	if p.announcements(now) != "" {
		t.Fatal("unverified listener advertised")
	}
	s.observeHostProbe(proof, now)
	if p.announcements(now) == "" || p.announcements(now.Add(91*time.Second)) != "" || s.hostListenerDecision("another.example.test", now).reason == discoveryAllowed {
		t.Fatal("unexpected domain or evidence lifetime")
	}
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

func TestHostReadinessChecksListenerAndAuthorizedLeaf(t *testing.T) {
	p, _, _ := fixtureEventPlane(t)
	s := p.service
	host := "app.example.test"
	crt, key := testCaddyTLSKeyPair(t, host)
	certs := map[string][]byte{host: []byte(crt + "\n" + key)}
	pair := testkit.Must(validHostPair(certs[host], host, time.Now()))(t)
	fixturePublicProbe(t, s, host, certs)
	server := &http.Server{TLSConfig: &tls.Config{Certificates: []tls.Certificate{*pair}}, Handler: http.NotFoundHandler(), ErrorLog: log.New(io.Discard, "", 0)}
	l := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
	s.hostDiscovery.address = netip.MustParseAddrPort(l.Addr().String())
	go func() { _ = server.ServeTLS(l, "", "") }()
	t.Cleanup(func() { _ = server.Close() })
	check := func(want string) {
		t.Helper()
		state, why, at := s.heartbeatTLS(t.Context(), Status{})
		if state != want || (at != nil) != (state == "ready") {
			t.Fatalf("TLS heartbeat %q %q at %v, want %q", state, why, at, want)
		}
	}
	check("ready")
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
