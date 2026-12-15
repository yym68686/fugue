package edge

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/routeproof"

	"github.com/quic-go/quic-go/http3"
)

func ingressFixture(t *testing.T, host, cert, key string) *http3Ingress {
	t.Helper()
	dir := t.TempDir()
	slot := filepath.Join(dir, strings.Repeat("a", 64))
	mustNoErr(t, os.Mkdir(slot, 0700))
	mustNoErr(t, os.WriteFile(filepath.Join(slot, "certificate.pem"), []byte(cert), 0600))
	mustNoErr(t, os.WriteFile(filepath.Join(slot, "private.pem"), []byte(key), 0600))
	file := filepath.Join(t.TempDir(), "activation.json")
	state, err := edgegroupfront.ApplyActivationCAS(file, edgegroupfront.ActivationCASRequest{
		GroupID: "edge-group-default", ExpectedSlot: "a", TargetSlot: "a", Operation: edgegroupfront.ActivationOperationInit, BundleGeneration: "bundle-1", WorkerSourceCommit: strings.Repeat("a", 40), WorkerImageDigest: "sha256:" + strings.Repeat("b", 64), Reason: "initialize ingress fixture"}, time.Now().UTC())
	mustNoErr(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(cert)) {
		t.Fatal("invalid fixture certificate")
	}
	return &http3Ingress{name: host, node: "edge-one", activationFile: file, certDir: dir, nodeIP: netip.MustParseAddr("127.0.0.1"), expected: state.Current, roots: roots}
}

func TestHTTP3IngressProofRefreshSchedule(t *testing.T) {
	var delay time.Duration
	for _, seconds := range []time.Duration{1, 2, 4, 8, 15, 15} {
		delay = nextHTTP3Check(0, delay)
		if delay != seconds*time.Second {
			t.Fatalf("unavailable Worker recheck after %v, want %ds", delay, seconds)
		}
	}
	for ttl, want := range map[time.Duration]time.Duration{45: 15, 10: 5, 1: 1} {
		if got := nextHTTP3Check(ttl*time.Second, delay); got != want*time.Second {
			t.Fatalf("proof valid for %ds scheduled after %v, want %ds", ttl, got, want)
		}
	}
}

func TestHTTP3IngressFollowsMonotonicWorkerActivation(t *testing.T) {
	cert, key := testCaddyTLSKeyPair(t, "app.example.test")
	g := ingressFixture(t, "app.example.test", cert, key)
	g.workerTransport = fmt.Sprintf(`{"schema":"fugue.worker-transport-fixed/v2","group":"%s","node":"%s","retained":[{"slot":"a","source":"%s","image":"%s"},{"slot":"b","source":"%s","image":"%s"}]}`, g.expected.GroupID, g.node, g.expected.WorkerSourceCommit, g.expected.WorkerImageDigest, strings.Repeat("c", 40), "sha256:"+strings.Repeat("d", 64))
	old := g.expected
	g.store(g.name, g.expected.Generation, &http3Proof{cert: &tls.Certificate{}, until: time.Now().Add(time.Minute), generation: g.expected.Generation})
	_, err := edgegroupfront.ApplyActivationCAS(g.activationFile, edgegroupfront.ActivationCASRequest{
		GroupID: g.expected.GroupID, ExpectedGeneration: g.expected.Generation, ExpectedSlot: "a", TargetSlot: "b",
		Operation: edgegroupfront.ActivationOperationPromote, BundleGeneration: "bundle-2",
		WorkerSourceCommit: strings.Repeat("c", 40), WorkerImageDigest: "sha256:" + strings.Repeat("d", 64),
		Reason: "test activation follow"}, time.Now().UTC())
	mustNoErr(t, err)
	decl := g.workerTransport
	g.workerTransport = strings.Replace(decl, strings.Repeat("d", 64), strings.Repeat("e", 64), 1)
	if g.followSelectedActivation() == nil {
		t.Fatal("accepted an unbound Worker image")
	}
	g.workerTransport = decl
	if err := g.followSelectedActivation(); err != nil {
		t.Fatal(err)
	}
	g.store(g.name, old.Generation, &http3Proof{generation: old.Generation})
	state, target := g.activation()
	if state.ActiveSlot != "b" || state.Generation != 2 || target != "127.0.0.1:28443" || g.cached(g.name) != nil {
		t.Fatalf("activation was not followed atomically: generation=%d slot=%s target=%s", state.Generation, state.ActiveSlot, target)
	}
}

func TestHTTP3IngressAuthority(t *testing.T) {
	const host = "app.example.test"
	cert, key := testCaddyTLSKeyPair(t, host)
	g := ingressFixture(t, host, cert, key)
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	mustNoErr(t, err)
	if _, err := g.matchingPair(host, []byte("unselected"), g.expected); err == nil {
		t.Fatal("authority accepted an unrelated Worker certificate")
	}
	match, err := g.matchingPair(host, pair.Certificate[0], g.expected)
	mustNoErr(t, err)
	g.store(host, g.expected.Generation, &http3Proof{cert: match, until: time.Now().Add(time.Minute), generation: g.expected.Generation})
	if _, err := g.certificate(&tls.ClientHelloInfo{ServerName: "other.example.test"}); err == nil {
		t.Fatal("unexpected SNI selected a certificate")
	}
	if _, err := g.certificate(&tls.ClientHelloInfo{ServerName: host}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		host, method, early string
		status              int
	}{
		{"other.example.test", "GET", "", 421}, {host + ":8443", "GET", "", 421}, {host, "CONNECT", "", 405}, {host, "POST", "1", 425},
	} {
		r := httptest.NewRequest(tc.method, "https://"+host+"/", nil)
		r.ProtoMajor = 3
		r.TLS.ServerName = host
		r.Host = tc.host
		r.Header.Set("Early-Data", tc.early)
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("%s %s status=%d expected %d", tc.method, tc.host, w.Code, tc.status)
		}
	}
	g.store(host, g.expected.Generation, &http3Proof{cert: match, until: time.Now().Add(-time.Second), generation: g.expected.Generation})
	if g.current(host) != nil {
		t.Fatal("expired route still accepted")
	}
	g.store(host, g.expected.Generation, &http3Proof{cert: match, until: time.Now().Add(time.Minute), generation: g.expected.Generation})
	mustNoErr(t, os.Remove(g.activationFile))
	if g.current(host) != nil {
		t.Fatal("missing activation still accepted")
	}
}

func exerciseIngress(t *testing.T, ctx context.Context, g *http3Ingress, logs *recoveryLog, payload []byte) {
	t.Helper()
	mustNoErr(t, g.refresh(ctx))
	sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
	mustNoErr(t, err)
	defer sock.Close()
	srv := g.server()
	defer srv.Close()
	go srv.Serve(sock)
	cfg := &tls.Config{ServerName: g.name, RootCAs: g.roots}
	exerciseHTTP3PathChange(t, ctx, cfg, sock.LocalAddr().String(), logs, "HTTP/1.1")
	tr := &http3.Transport{TLSClientConfig: cfg}
	defer tr.Close()
	request := func(method, path string, body io.Reader, status int) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "https://"+sock.LocalAddr().String()+path, body)
		mustNoErr(t, err)
		req.Host = g.name
		req.Header.Set("X-Fugue-Edge-Client-Remote-Addr", "203.0.113.7:8000")
		req.Header.Set("X-Forwarded-For", "203.0.113.7")
		req.Header.Set("Content-Type", "application/json")
		resp, err := tr.RoundTrip(req)
		mustNoErr(t, err)
		if resp.StatusCode != status || resp.ProtoMajor != 3 || resp.TLS.NegotiatedProtocol != "h3" || resp.Header.Get("Alt-Svc") != "" {
			resp.Body.Close()
			t.Fatalf("%s %s: status=%d proto=%s discovery=%q", method, path, resp.StatusCode, resp.Proto, resp.Header.Get("Alt-Svc"))
		}
		return resp
	}
	slow := request("GET", "/slow", nil, 200)
	defer slow.Body.Close()
	start := time.Now()
	post := request("POST", "/v1/tasks", bytes.NewReader(payload), 200)
	data, err := io.ReadAll(post.Body)
	mustNoErr(t, err)
	mustNoErr(t, post.Body.Close())
	if string(data) != "ok" {
		t.Fatal("incorrect POST response")
	}
	t.Logf("ingress upload=%d elapsed=%s while 32MiB response unread", len(payload), time.Since(start))
	if strings.Contains(logs.String(), "client_remote_addr=203.0.113.7") {
		t.Fatal("forged address accepted")
	}
	_, err = edgegroupfront.ApplyActivationCAS(g.activationFile, edgegroupfront.ActivationCASRequest{GroupID: g.expected.GroupID, ExpectedGeneration: g.expected.Generation, ExpectedSlot: "a", TargetSlot: "b", Operation: edgegroupfront.ActivationOperationPromote, BundleGeneration: "bundle-2", WorkerSourceCommit: strings.Repeat("c", 40), WorkerImageDigest: "sha256:" + strings.Repeat("d", 64), Reason: "test ingress withdrawal"}, time.Now().UTC())
	mustNoErr(t, err)
	next := request("POST", "/after", bytes.NewReader(payload[:10]), 503)
	next.Body.Close()
	n, err := io.Copy(io.Discard, slow.Body)
	mustNoErr(t, err)
	if n != 32<<20 {
		t.Fatalf("Worker change truncated in-flight response: %d", n)
	}
	if err := g.refresh(ctx); err == nil || g.cached(g.name) != nil {
		t.Fatal("stale Worker reacquired admission")
	}
}

// Accept PROXY v1 before the TLS handshake, just like the fixed Caddy slots.
// Read exactly one line without consuming any of the client's TLS records.
type testWorkerListener struct{ net.Listener }

func (l testWorkerListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	_ = c.SetReadDeadline(time.Now().Add(3 * time.Second))
	var line [108]byte
	for i := range line {
		if _, err = io.ReadFull(c, line[i:i+1]); err != nil {
			break
		}
		if line[i] == '\n' && strings.HasPrefix(string(line[:i]), "PROXY TCP4 ") {
			_ = c.SetReadDeadline(time.Time{})
			return c, nil
		}
	}
	c.Close()
	return nil, errors.New("missing PROXY line")
}

func TestHTTP3IngressWorkerAuthorities(t *testing.T) {
	const platform = "status.example.test"
	const tenant = "customer.example.org"
	wildcard, wkey := testCaddyTLSKeyPair(t, "*.example.test")
	custom, ckey := testCaddyTLSKeyPair(t, tenant)
	g := ingressFixture(t, platform, custom, ckey)
	root := t.TempDir()
	mustNoErr(t, os.Rename(g.certDir, filepath.Join(root, tenant)))
	g.certDir = root
	g.staticDir = t.TempDir()
	g.probes = make(chan struct{}, 2)
	mustNoErr(t, os.WriteFile(filepath.Join(g.staticDir, "tls.crt"), []byte(wildcard), 0600))
	mustNoErr(t, os.WriteFile(filepath.Join(g.staticDir, "tls.key"), []byte(wkey), 0600))
	g.roots.AppendCertsFromPEM([]byte(wildcard))
	wc, err := tls.X509KeyPair([]byte(wildcard), []byte(wkey))
	mustNoErr(t, err)
	cc, err := tls.X509KeyPair([]byte(custom), []byte(ckey))
	mustNoErr(t, err)
	var checks atomic.Int64
	var deny atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Host != r.TLS.ServerName {
			t.Error("authority mismatch")
		}
		if r.Method != http.MethodHead {
			io.WriteString(w, r.Host)
			return
		}
		if r.Host == tenant {
			checks.Add(1)
		}
		if (r.Host != platform && r.Host != tenant) || (deny.Load() && r.Host == tenant) {
			w.WriteHeader(503)
			return
		}
		w.Header().Set(routeproof.NonceHeader, r.Header.Get(routeproof.NonceHeader))
		w.Header().Set(routeproof.DigestHeader, "sha256:"+strings.Repeat("a", 64))
		w.Header().Set(routeproof.EdgeHeader, g.node)
		w.Header().Set(routeproof.GroupHeader, g.expected.GroupID)
		w.Header().Set(routeproof.VersionHeader, "bundle")
		w.Header().Set(routeproof.ExpiryHeader, time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano))
		w.WriteHeader(http.StatusNoContent)
	}))
	server.Listener = testWorkerListener{server.Listener}
	server.TLS = &tls.Config{Certificates: []tls.Certificate{wc, cc}}
	server.StartTLS()
	defer server.Close()
	g.target = server.Listener.Addr().String()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	mustNoErr(t, g.refresh(ctx))
	if g.lookup(ctx, "unrouted.example.test") != nil || g.cached("unrouted.example.test") != nil {
		t.Fatal("wildcard alone authorized an unknown host")
	}
	if g.lookup(ctx, "../"+tenant) != nil {
		t.Fatal("invalid authority accepted")
	}
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			if g.lookup(ctx, tenant) == nil {
				t.Error("missing custom domain")
			}
		})
	}
	wg.Wait()
	if checks.Load() != 1 {
		t.Fatalf("concurrent checks=%d", checks.Load())
	}
	sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
	mustNoErr(t, err)
	defer sock.Close()
	srv := g.server()
	defer srv.Close()
	go srv.Serve(sock)
	for _, host := range []string{platform, tenant} {
		tr := &http3.Transport{TLSClientConfig: &tls.Config{RootCAs: g.roots, ServerName: host}}
		r, err := http.NewRequestWithContext(ctx, "GET", "https://"+sock.LocalAddr().String()+"/", nil)
		mustNoErr(t, err)
		r.Host = host
		response, err := tr.RoundTrip(r)
		mustNoErr(t, err)
		b, err := io.ReadAll(response.Body)
		response.Body.Close()
		tr.Close()
		mustNoErr(t, err)
		if string(b) != host || response.ProtoMajor != 3 {
			t.Fatalf("wrong route for %s", host)
		}
	}
	deny.Store(true)
	g.store(tenant, g.expected.Generation, &http3Proof{generation: g.expected.Generation, cert: &cc, until: time.Now().Add(-time.Second)})
	if g.lookup(ctx, tenant) != nil || g.current(platform) == nil {
		t.Fatal("route withdrawal isolation failed")
	}
	g.draining.Store(true)
	if g.lookup(ctx, platform) != nil {
		t.Fatal("draining listener admitted new work")
	}
}

func TestHTTP3DiscoveryTracksAdmissionWithoutEvictingConnections(t *testing.T) {
	const host = "app.example.test"
	cert, key := testCaddyTLSKeyPair(t, host)
	g := ingressFixture(t, host, cert, key)
	g.staticDir = t.TempDir()
	g.store(host, g.expected.Generation, &http3Proof{cert: &tls.Certificate{}, until: time.Now().Add(time.Minute), generation: g.expected.Generation})
	resources := edgeFlowResources{nodeTotal: 960 << 20, nodeAvailable: 100 << 20, memoryLimit: 44 << 20, memoryUsed: 12 << 20}
	g.flows.sample = func() edgeFlowResources { return resources }
	h := g.health()
	check := func(want bool) {
		t.Helper()
		g.flows.nextSample = time.Time{}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest("GET", "/readyz", nil))
		var state http3Readiness
		mustNoErr(t, json.Unmarshal(rec.Body.Bytes(), &state))
		if rec.Code != 200 || state.Status != "ready" || state.Authorities != want {
			t.Fatalf("expected transport ready and worker authority discovery=%t, got %d %s", want, rec.Code, rec.Body)
		}
	}
	check(true)
	held := requireEdgeFlow(t, &g.flows, "retained")
	held.headers()
	resources.nodeAvailable = 58 << 20
	check(false)
	if _, err := g.flows.acquire(t.Context(), "next"); !errors.Is(err, errEdgeBusy) {
		t.Fatalf("no budget, got %v", err)
	}
	if g.flows.active != 1 || g.flows.admitted != 1 || g.flows.rejected != 1 {
		t.Fatal("readiness changed request accounting or evicted a response")
	}
	resources.nodeAvailable = 100 << 20
	check(true)
	resources.descriptorLimit, resources.descriptorUsed = 100, 75
	check(false)
	resources.descriptorUsed = 10
	check(true)
	g.staticDir = ""
	check(false)
	held.finish()
	checkFlowDrained(t, &g.flows)
}

func TestHTTP3IngressUsesOnlyProbedSlotCertificate(t *testing.T) {
	const host = "service.example.test"
	root := t.TempDir()
	g := &http3Ingress{certDir: root, staticDir: t.TempDir(), perSlotCertificates: true}
	leaves := make(map[string][]byte)
	for _, slot := range []string{"a", "b"} {
		cert, key := testCaddyTLSKeyPair(t, host)
		fixture := ingressFixture(t, host, cert, key)
		mustNoErr(t, os.Mkdir(filepath.Join(root, slot), 0700))
		mustNoErr(t, os.Rename(fixture.certDir, filepath.Join(root, slot, host)))
		pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
		mustNoErr(t, err)
		leaves[slot] = pair.Certificate[0]
	}
	for _, slot := range []string{"a", "b"} {
		active := edgegroupfront.ActivationState{ActiveSlot: slot, Generation: 42}
		for other, leaf := range leaves {
			_, err := g.matchingPair(host, leaf, active)
			if (err == nil) != (slot == other) {
				t.Fatalf("selected slot %s with leaf from %s: %v", slot, other, err)
			}
		}
	}
	if _, err := g.matchingPair(host, leaves["a"], edgegroupfront.ActivationState{ActiveSlot: "../a"}); err == nil {
		t.Fatal("accepted an invalid slot")
	}
}
