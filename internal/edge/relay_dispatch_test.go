package edge

import (
	"bufio"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"errors"
	"fmt"
	"fugue/internal/config"
	"fugue/internal/edge/relayroute"
	"fugue/internal/model"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func relayFixtureCertificates(t *testing.T, now time.Time) (*x509.Certificate, *x509.CertPool, func(string, int64) tls.Certificate) {
	t.Helper()
	return relayFixtureCertificatesUntil(t, now, now.Add(time.Hour))
}

func relayFixtureCertificatesUntil(t *testing.T, now, until time.Time) (*x509.Certificate, *x509.CertPool, func(string, int64) tls.Certificate) {
	t.Helper()
	pub, priv := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	ca := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test relay CA"}, NotBefore: now.Add(-time.Hour), NotAfter: until, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der := testkit.Must(x509.CreateCertificate(rand.Reader, ca, ca, pub, priv))(t)
	root := testkit.Must(x509.ParseCertificate(der))(t)
	pool := x509.NewCertPool()
	pool.AddCert(root)
	return root, pool, func(name string, serial int64) tls.Certificate {
		t.Helper()
		pub, key := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
		tmpl := &x509.Certificate{SerialNumber: big.NewInt(serial), DNSNames: []string{name}, NotBefore: now.Add(-time.Hour), NotAfter: until, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth}}
		leafDER := testkit.Must(x509.CreateCertificate(rand.Reader, tmpl, root, pub, priv))(t)
		leaf := testkit.Must(x509.ParseCertificate(leafDER))(t)
		return tls.Certificate{Certificate: [][]byte{leafDER}, PrivateKey: key, Leaf: leaf}
	}
}

func TestOriginRelayFirstDispatch(t *testing.T) {
	for _, direct := range []bool{false, true} {
		name := "dns"
		if direct {
			name = "vip"
		}
		t.Run(name, func(t *testing.T) { testOriginRelayFirstDispatch(t, direct, false) })
	}
	t.Run("healthy local path under pressure", func(t *testing.T) { testOriginRelayFirstDispatch(t, true, true) })
}

func testOriginRelayFirstDispatch(t *testing.T, direct, pressure bool) {
	now := time.Now()
	_, roots, cert := relayFixtureCertificates(t, now)
	aID, bID := "edge-a", "edge-b"
	host, path := "tenant.example.test", "/v1/stream"
	port := 8000
	var originIP net.IP
	var originListener net.Listener
	if direct {
		originIP = originDispatchTestIPv4(t)
		originListener = testkit.Must(net.Listen("tcp", "0.0.0.0:0"))(t)
		defer originListener.Close()
		port = originListener.Addr().(*net.TCPAddr).Port
	}
	originURL := fmt.Sprintf("http://service.ns.svc.cluster.local:%d", port)
	group := "west"
	route := model.EdgeRouteBinding{
		Hostname: host, PathPrefix: "/v1", RouteKind: model.EdgeRouteKindCustomDomain, AppID: "app-test", TenantID: "tenant-test", EdgeGroupID: group,
		RoutePolicy: model.EdgeRoutePolicyEnabled, Status: model.EdgeRouteStatusActive, UpstreamURL: originURL,
		UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService,
		Upstreams: []model.EdgeRouteUpstream{{ReleaseID: "release-test", Role: "stable", Weight: 100, UpstreamURL: originURL, UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService}},
	}
	if direct {
		route.RuntimeID = "fixture-runtime"
		route.Upstreams[0].RuntimeID = route.RuntimeID
		route.Upstreams[0].ServicePort = port
		route.Upstreams[0].OriginBinding = &model.EdgeOriginServiceBinding{ClusterID: "fixture-cluster", TenantID: route.TenantID, AppID: route.AppID, ReleaseID: route.Upstreams[0].ReleaseID, RuntimeID: route.RuntimeID, ServiceUID: "fixture-service", ClusterIP: originIP.String(), Port: port, IssuedAt: now.Add(-time.Minute), ValidUntil: now.Add(5 * time.Minute)}
	}
	bundle := model.EdgeRouteBundle{Version: "live", ValidUntil: now.Add(time.Hour), Routes: []model.EdgeRouteBinding{route}}
	makeEdge := func(id, tlsName string, serial int64) *edgeOriginRelay {
		s := NewService(config.EdgeConfig{CaddyEnabled: true, EdgeID: id, EdgeSlot: "slot-a", EdgeGroupID: group, RequestBodyBufferPath: t.TempDir(), RequestBodyBufferMaxBytes: 2048, RequestBodyBufferTotalMaxBytes: 4096}, log.New(io.Discard, "", 0))
		if direct {
			s.RouteBundleSource = vipTestConfig()
			s.RouteBundleSource.OriginDirectTargets = route.TenantID + "/" + route.AppID
		}
		s.bundle, s.snapshot = &bundle, Status{Healthy: true, CaddyAppliedVersion: "live"}
		s.routeIndex.Store(buildEdgeRouteIndex(bundle, group, routePublicationMetadata{}))
		return &edgeOriginRelay{s: s, certificate: cert(tlsName, serial), roots: roots, process: relayRandomID(), probes: map[relayProbeKey]relayroute.Window{}, remote: map[string]relayRemote{}, clients: map[relayroute.Endpoint]*http.Client{}, permits: map[string]relayPermit{}, dispatches: map[relayDispatchKey]time.Time{}}
	}
	aTLS, bTLS := "worker-a.example.test", "worker-b.example.test"
	a, b := makeEdge(aID, aTLS, 2), makeEdge(bID, bTLS, 3)
	var count atomic.Int64
	var drop atomic.Bool
	var hold atomic.Bool
	canceled := make(chan struct{}, 1)
	source := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := count.Add(1)
		raw, err := io.ReadAll(r.Body)
		testkit.Checkf(t, !(err != nil || string(raw) != "payload" || r.URL.Path != path || r.URL.RawQuery != "z=1&a=x%20y" || r.Header.Get("Authorization") != "Bearer test" || r.Header.Get("X-Forwarded-For") != "203.0.113.11" || r.Header.Get(relayPermitHeader) != "" || r.Header.Get("X-Fugue-Release-Id") != "release-test"), "dispatch %d changed request: %v path=%q query=%q", n, err, r.URL.Path, r.URL.RawQuery)
		if drop.Load() {
			panic(http.ErrAbortHandler)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: observed\n\n")
		w.(http.Flusher).Flush()
		if hold.Load() {
			select {
			case <-r.Context().Done():
				canceled <- struct{}{}
			case <-time.After(5 * time.Second):
				t.Error("origin never received cancellation")
			}
			return
		}
		io.WriteString(w, "data: done\n\n")
	}))
	if direct {
		mustNoErr(t, source.Listener.Close())
		source.Listener = originListener
	}
	source.Start()
	defer source.Close()
	transport := newDefaultEdgeProxyTransport().(*http.Transport)
	var vipCalls, dnsCalls atomic.Int64
	transport.DialContext = func(ctx context.Context, _, address string) (net.Conn, error) {
		if direct {
			dnsCalls.Add(1)
			return nil, errors.New("DNS unavailable")
		}
		testkit.Checkf(t, address == "service.ns.svc.cluster.local:8000", "unexpected origin address %s", address)
		return (&net.Dialer{}).DialContext(ctx, "tcp", source.Listener.Addr().String())
	}
	b.s.proxyBase = transport
	if direct {
		b.s.originServiceLiteralDial = func(ctx context.Context, network, address string) (net.Conn, error) {
			if address != net.JoinHostPort(originIP.String(), fmt.Sprint(port)) {
				return nil, errors.New("unexpected origin binding")
			}
			vipCalls.Add(1)
			return (&net.Dialer{}).DialContext(ctx, network, address)
		}
	}
	defer b.s.closeEdgeProxyTransports()
	receiptDispatch := relayRandomID()
	receiptHandlerDone := make(chan struct{})
	markReceiptHandlerDone := sync.OnceFunc(func() { close(receiptHandlerDone) })
	peer := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == relayPrefix+"forward" && r.Header.Get(relayDispatchHeader) == receiptDispatch {
			defer markReceiptHandlerDone()
		}
		b.ServeHTTP(w, r)
	}))
	peer.TLS = &tls.Config{MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{b.certificate}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	peer.StartTLS()
	defer peer.Close()
	digest := relayRouteDigest(route)
	ap := relayroute.Endpoint{Edge: aID, TLSName: aTLS, Slot: "slot-a", Address: "10.0.0.1:8001"}
	bp := relayroute.Endpoint{Edge: bID, TLSName: bTLS, Slot: "slot-a", Address: peer.Listener.Addr().String()}
	binding := relayroute.Binding{ID: "test-binding", Source: aID, Peer: bID, Host: host, Path: path, Tenant: route.TenantID, App: route.AppID, Release: "release-test", Origin: originURL, SourceDigest: digest, PeerDigest: digest, MaxBodyBytes: 2048}
	p := &relayroute.Policy{Mode: "active", RelayPercent: 100, MaxConcurrent: 2, NotBefore: now.Add(-time.Minute), Expires: now.Add(time.Minute), Endpoints: []relayroute.Endpoint{ap, bp}, Bindings: []relayroute.Binding{binding}, Hash: [32]byte{1}}
	a.policy.Store(p)
	b.policy.Store(p)
	for _, r := range []*edgeOriginRelay{a, b} {
		failed := r == a && !pressure
		for i := 1; i <= 2; i++ {
			rtt := 50.0
			sample := model.EdgeNetworkSample{BundleVersion: "live", RouteDigest: digest, ObservedAt: now.Add(-time.Second), ServiceConnectFailed: &failed}
			if !failed {
				sample.ServiceRTTMS = &rtt
			}
			r.noteProbe(sample, uint64(i), now)
		}
	}
	a.pollPeer(t.Context(), p, binding, bp)
	a.pollPeer(t.Context(), p, binding, bp)
	defer a.client(bp).CloseIdleConnections()
	call := func() (bool, *httptest.ResponseRecorder, edgeProxyObservation) {
		r := httptest.NewRequest("POST", "https://"+host+path+"?z=1&a=x%20y", strings.NewReader("payload"))
		r.RemoteAddr = "203.0.113.11:3000"
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set("Idempotency-Key", "kept-but-not-replayed")
		r.Header.Set(relayPermitHeader, "untrusted")
		o := edgeProxyObservation{Host: host, Route: route, NetworkRoute: &route, ReleaseID: "release-test", BundleVersion: "live", RequestBodyBuffered: true, RequestBodyEOF: true, EdgeRequestID: relayRandomID(), TraceID: relayRandomID()}
		w := httptest.NewRecorder()
		writer := newEdgeProxyObservationResponseWriter(w, time.Now(), &o)
		if pressure {
			writer.flow = requireEdgeFlow(t, fixedFlowControl(1, 2), route.TenantID)
			defer writer.flow.finish()
		}
		chosen := a.tryForward(writer, r, host, &o)
		return chosen, w, o
	}
	shadow := *p
	shadow.Mode = "shadow"
	a.policy.Store(&shadow)
	if chose, _, o := call(); chose || o.RelayPeer != bID || count.Load() != 0 {
		t.Fatalf("shadow changed traffic: %+v", o)
	}
	a.policy.Store(p)
	// A stale B directory with the same human binding ID must not accept a
	// preflight (including if the route currently resolves to the same app).
	stale := *p
	stale.Hash = [32]byte{2}
	b.policy.Store(&stale)
	if chose, _, o := call(); chose || count.Load() != 0 || o.RelayReason != "prepare_unavailable" {
		t.Fatalf("stale directory authorized: %+v", o)
	}
	b.policy.Store(p)
	if direct {
		configured := b.s.RouteBundleSource
		b.s.RouteBundleSource = RouteBundleSourceConfig{}
		if chose, _, o := call(); chose || count.Load() != 0 || o.RelayReason != "prepare_unavailable" {
			t.Fatalf("relay accepted a peer without matching VIP mode: %+v", o)
		}
		b.s.RouteBundleSource = configured
	}
	wrong := makeEdge("edge-wrong", "wrong.example.test", 4)
	defer wrong.client(bp).CloseIdleConnections()
	testkit.WantErr(t, testkit.Err(wrong.control(t.Context(), bp, "state", relayRequest{Binding: binding.ID, PolicyHash: hex.EncodeToString(p.Hash[:])})), "trusted CA certificate without exact authorized SAN was accepted")
	if chose, w, o := call(); !chose || !o.RelayDispatched || w.Code != http.StatusOK || count.Load() != 1 ||
		w.Body.String() != "data: observed\n\ndata: done\n\n" || !w.Flushed {
		t.Fatalf("relay failed: chosen=%v status=%d origin calls=%d reason=%s", chose, w.Code, count.Load(), o.RelayReason)
	}
	drop.Store(true)
	if chose, w, o := call(); !chose || !o.RelayDispatched || w.Code != http.StatusBadGateway || count.Load() != 2 {
		t.Fatalf("unknown result fell through: chose=%v status=%d origin calls=%d reason=%s", chose, w.Code, count.Load(), o.RelayReason)
	}
	drop.Store(false)
	cmd := relayRequest{Binding: binding.ID, PolicyHash: hex.EncodeToString(p.Hash[:]), Dispatch: receiptDispatch, QueryHash: relayQueryHash("z=1&a=x%20y"), Bytes: 7}
	bound, ok := a.bound(a.s.currentRouteIndex(), binding, true, now)
	testkit.Require(t, ok, "relay binding unavailable")
	if cmd.OriginVIP, ok = a.relayOriginIdentity(bound, now); !ok {
		t.Fatal("relay origin unavailable")
	}
	prepared, err := a.control(t.Context(), bp, "prepare", cmd)
	mustNoErr(t, err)
	testkit.WantErr(t, testkit.Err(a.control(t.Context(), bp, "prepare", cmd)), "issued a duplicate dispatch permit")
	request := func(permit string) int {
		r, _ := http.NewRequestWithContext(t.Context(), "POST", "https://"+bp.Address+relayPrefix+"forward?z=1&a=x%20y", strings.NewReader("payload"))
		r.Header.Set("Authorization", "Bearer test")
		r.Header.Set("X-Forwarded-For", "203.0.113.11")
		r.Header.Set(relayDispatchHeader, cmd.Dispatch)
		r.Header.Set(relayPermitHeader, permit)
		r.GetBody = nil
		resp := testkit.Must(a.client(bp).Do(r))(t)
		defer resp.Body.Close()
		_, _ = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode
	}
	if code := request(prepared.Permit); code != http.StatusOK || count.Load() != 3 {
		t.Fatalf("valid permit: %d, count %d", code, count.Load())
	}
	if direct {
		// The client can finish reading the flushed response before the
		// relay handler records its attestation in deferred cleanup.
		select {
		case <-receiptHandlerDone:
		case <-time.After(2 * time.Second):
			t.Fatal("relay handler did not finish recording the dispatch")
		}
		key := originDispatchCacheKey("live", routeproof.OriginDispatchIdentity(route, route.Upstreams[0]))
		b.s.originDispatchMu.Lock()
		got := b.s.originDispatches[key]
		b.s.originDispatchMu.Unlock()
		a.s.originDispatchMu.Lock()
		sourceReceipts := len(a.s.originDispatches)
		a.s.originDispatchMu.Unlock()
		testkit.Require(t, got.confirmed, "the final Worker did not attest its successful literal-VIP dispatch")
		testkit.Requiref(t, sourceReceipts == 0, "source Worker recorded %d dispatch receipts", sourceReceipts)
	}
	if code := request(prepared.Permit); code != http.StatusForbidden || count.Load() != 3 {
		t.Fatalf("replayed permit: %d, count %d", code, count.Load())
	}
	cmd.Dispatch = relayRandomID()
	prepared, err = a.control(t.Context(), bp, "prepare", cmd)
	mustNoErr(t, err)
	off := *p
	off.Mode = "off"
	b.policy.Store(&off)
	if code := request(prepared.Permit); code != http.StatusForbidden || count.Load() != 3 {
		t.Fatalf("revoked permit started origin: %d, count %d", code, count.Load())
	}
	b.policy.Store(p)
	if direct {
		cmd.Dispatch = relayRandomID()
		prepared = testkit.Must(a.control(t.Context(), bp, "prepare", cmd))(t)
		rebound := route
		rebound.Upstreams = append([]model.EdgeRouteUpstream(nil), route.Upstreams...)
		replacement := *route.Upstreams[0].OriginBinding
		replacement.ServiceUID = "replacement-service"
		rebound.Upstreams[0].OriginBinding = &replacement
		index := b.s.currentRouteIndex()
		changed := bundle
		changed.Routes = []model.EdgeRouteBinding{rebound}
		b.s.routeIndex.Store(buildEdgeRouteIndex(changed, group, routePublicationMetadata{}))
		if code := request(prepared.Permit); code != http.StatusServiceUnavailable || count.Load() != 3 {
			t.Fatalf("rebound VIP accepted an old permit: %d, count %d", code, count.Load())
		}
		b.s.routeIndex.Store(index)
	}
	// A genuine public request must reach the relay only after the existing
	// upload buffer reaches EOF; verify flush and cancellation on real sockets.
	a.s.originRelay = a
	if pressure {
		a.s.flows.window, a.s.flows.capacity, a.s.flows.budgetBytes = 1, 2, 2*edgeStreamBytes
		a.s.flows.nextSample = time.Now().Add(time.Hour)
	}
	hold.Store(true)
	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.RemoteAddr = "203.0.113.11:3000"
		a.s.handleProxy(w, r)
	}))
	defer public.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
	defer cancel()
	r, _ := http.NewRequestWithContext(ctx, http.MethodPost, public.URL+path+"?z=1&a=x%20y", strings.NewReader("payload"))
	r.ContentLength = -1
	r.TransferEncoding = []string{"chunked"}
	r.Host = host
	r.Header.Set("Accept", "text/event-stream")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Authorization", "Bearer test")
	r.Header.Set(relayPermitHeader, "attacker-controlled")
	resp, err := public.Client().Do(r)
	mustNoErr(t, err)
	defer resp.Body.Close()
	line, err := bufio.NewReader(resp.Body).ReadString('\n')
	testkit.Requiref(t, !(err != nil || resp.StatusCode != http.StatusOK || line != "data: observed\n" || count.Load() != 4), "public streaming failed: status %d, line %q, executions %d, error %v", resp.StatusCode, line, count.Load(), err)
	cancel()
	select {
	case <-canceled:
	case <-time.After(2 * time.Second):
		t.Fatal("client cancellation did not reach origin")
	}
	public.Close()
	testkit.Equal(t, a.s.edgeRequestBodyBufferManager().usedBytes(), 0, "source failed to release its request buffer")
	testkit.Requiref(t, !(direct && (vipCalls.Load() != count.Load() || dnsCalls.Load() != 0)), "VIP relay calls=%d, origin executions=%d, DNS calls=%d", vipCalls.Load(), count.Load(), dnsCalls.Load())
}
