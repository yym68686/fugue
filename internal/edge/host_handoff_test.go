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
	"net/netip"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
	"github.com/quic-go/quic-go/http3"
)

// No Kubernetes API, resolvable control hostname or local Service route.
// Only the receiver has an origin dialer. Every run starts a new service.
func TestEventHostHandoff(t *testing.T) {
	bin := os.Getenv("FUGUE_TEST_HAPROXY_BINARY")
	if bin == "" {
		t.Skip("Linux standalone handoff with the pinned native binary")
	}
	root := t.TempDir()
	mustNoErr(t, os.Symlink(bin, filepath.Join(root, "haproxy")))
	t.Setenv("PATH", root)
	const host = "tenant.example.test"
	const group = "group-a"
	const node = "sender-a"
	const serviceURL = "http://app.ns.svc.cluster.local:8080"
	const keyID = "bundle-a"
	const signing = "123456789abcdef0123456789abcdef0"
	readerFile, readerKey := writeInventoryProducerKeyringFixture(t, group)
	const token = "heartbeat-fixture"
	route := model.EdgeRouteBinding{Hostname: host, PathPrefix: "/", RouteKind: model.EdgeRouteKindCustomDomain,
		TenantID: "tenant", AppID: "app", EdgeGroupID: group, RuntimeEdgeGroupID: group, Status: model.EdgeRouteStatusActive,
		RoutePolicy: model.EdgeRoutePolicyEnabled, RouteGeneration: "version-a", DecisionID: "decision-a", RuntimeID: "runtime-a",
		UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService,
		UpstreamURL: serviceURL, ServicePort: 8080, Streaming: true, Upstreams: []model.EdgeRouteUpstream{{UpstreamURL: serviceURL, ReleaseID: "release-a", Role: "stable", Weight: 100}}}
	routesToServe := []model.EdgeRouteBinding{route}
	for _, state := range []string{model.EdgeRouteStatusDisabled, model.EdgeRouteStatusUnavailable} {
		inactive := route
		inactive.Status = state
		inactive.PathPrefix = "/" + state
		inactive.UpstreamURL, inactive.Upstreams = "", nil
		inactive.UpstreamKind, inactive.UpstreamScope, inactive.ServicePort = "", "", 0
		routesToServe = append(routesToServe, inactive)
	}
	now := time.Now().UTC()
	sign := func(seq uint64) model.EdgeRouteBundle {
		gen := fmt.Sprintf("generation-%d", seq)
		return bundleauth.SignEdgeRouteBundleWithKeyring(model.EdgeRouteBundle{Version: groupPublicationVersion(gen, seq, 0),
			Issuer: "fugue-edge-control", GeneratedAt: now, Generation: gen, EdgeGroupID: group, Routes: routesToServe},
			bundleauth.NewKeyring(signing, keyID, "", "", nil), 30*time.Minute)
	}
	var generation atomic.Uint64
	generation.Store(1)
	var unavailable, withdraw atomic.Bool
	var issued, requests, originCalls atomic.Int32
	heartbeat := make(chan struct{}, 8)
	public, priv := testCaddyTLSKeyPair(t, host)
	proofRoots := x509.NewCertPool()
	proofRoots.AppendCertsFromPEM([]byte(public))
	makeTLS := func(name string, handler http.HandlerFunc) (string, string) {
		t.Helper()
		srv := httptest.NewUnstartedServer(handler)
		ca, key := testCaddyTLSKeyPair(t, name)
		srv.TLS = &tls.Config{Certificates: []tls.Certificate{testkit.Must(tls.X509KeyPair([]byte(ca), []byte(key)))(t)}}
		srv.StartTLS()
		t.Cleanup(srv.Close)
		file := filepath.Join(root, name+".pem")
		mustNoErr(t, os.WriteFile(file, []byte(ca), 0600))
		return "https://" + net.JoinHostPort(name, strconv.Itoa(srv.Listener.Addr().(*net.TCPAddr).Port)), file
	}
	api, apiRoot := makeTLS("core.example.test", func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/v1/acme/http-01/"+host+"/") {
			if r.URL.RawQuery != "" || r.Header.Get("Authorization") != "" {
				t.Error("credential in public challenge")
			}
			_, _ = io.WriteString(w, strings.Repeat("a", 43)+".proof")
			return
		}
		if r.URL.Query().Get("token") != token {
			t.Error("Core credential not scoped correctly")
			w.WriteHeader(403)
			return
		}
		switch r.URL.Path {
		case "/v1/edge/nodes/" + node + "/desired-state":
			if r.Method != http.MethodGet {
				t.Errorf("unexpected desired state method %s", r.Method)
				w.WriteHeader(http.StatusMethodNotAllowed)
				return
			}
			_ = json.NewEncoder(w).Encode(edgeDesiredStateEnvelope{DesiredState: edgeDesiredState{
				EdgeID: node, EdgeGroupID: group, WorkloadMode: "dynamic", Draining: withdraw.Load(),
			}})
		case "/v1/edge/heartbeat":
			w.WriteHeader(http.StatusNoContent)
			heartbeat <- struct{}{}
		case "/v1/edge/domains/" + host + "/tls-bundle":
			issued.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{"certificate": caddyTLSCertificateBundle{CertificatePEM: public, PrivateKeyPEM: priv}})
		default:
			t.Errorf("unexpected Core request %s", r.URL.Path)
			w.WriteHeader(403)
		}
	})
	routes, routeRoot := makeTLS("routes.example.test", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != edgeControlBundlePath || !isProjectedReader(readerKey, node, group, r) || r.URL.Query().Get("edge_id") != node || r.URL.Query().Get("edge_group_id") != group {
			t.Error("unexpected route source identity")
			w.WriteHeader(403)
			return
		}
		requests.Add(1)
		if unavailable.Load() {
			w.WriteHeader(503)
			return
		}
		seq := generation.Load()
		bundle := sign(seq)
		w.Header().Set("ETag", strconv.Quote(bundle.Version))
		w.Header().Set(edgeControlGroupHeader, group)
		w.Header().Set(edgeControlGenerationHeader, bundle.Generation)
		w.Header().Set(edgeControlPublicationHeader, strconv.FormatUint(seq, 10))
		w.Header().Set(edgeControlRecoveryEpochHeader, "0")
		if r.Header.Get("If-None-Match") == strconv.Quote(bundle.Version) {
			w.WriteHeader(304)
			return
		}
		_ = json.NewEncoder(w).Encode(bundle)
	})
	t.Setenv("FUGUE_EDGE_CORE_BOOTSTRAP_IP", "127.0.0.1")
	t.Setenv("FUGUE_EDGE_CORE_BOOTSTRAP_CA_FILE", apiRoot)
	cfg := config.EdgeConfig{EdgeID: node, EdgeGroupID: group, WorkloadMode: "dynamic", APIURL: api, EdgeToken: token, EdgeSlot: "a", EdgeInstanceUID: "instance-a",
		EdgeReleaseEpoch: strings.Repeat("a", 40), HTTPTimeout: time.Second, CachePath: filepath.Join(root, "routes.json"),
		SyncInterval: time.Minute, HeartbeatInterval: time.Minute, MaxStale: time.Hour, RequestBodyBufferPath: filepath.Join(root, "uploads")}
	// EdgeFromEnv keeps the cluster Caddy default enabled. Both standalone
	// engines must normalize it before probing their direct TLS listener.
	cfg.CaddyProxyProtocolEnabled = true
	cfg.CaddyProxyProtocolTrustedCIDRs = []string{"127.0.0.1/32"}
	src := RouteBundleSourceConfig{URL: routes + edgeControlBundlePath, BootstrapIP: "127.0.0.1", BootstrapCAFile: routeRoot,
		VerifierKeyringFile: filepath.Join(root, "verifier")}
	writeEdgeVerifierKeyring(t, src.VerifierKeyringFile, group, keyID, []byte(signing))
	payload := bytes.Repeat([]byte("x"), 1456108)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originCalls.Add(1)
		got, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(got, payload) || r.Host != "app.ns.svc.cluster.local:8080" || r.Header.Get("X-Fugue-Release-ID") != "release-a" ||
			r.Header.Get("X-Forwarded-For") != "127.0.0.1" || r.Header.Get("X-Forwarded-Proto") != "https" || r.Header.Get(gatewayProof) != "" {
			t.Errorf("dispatch changed, bytes=%d client=%q scheme=%q release=%q", len(got), r.Header.Get("X-Forwarded-For"), r.Header.Get("X-Forwarded-Proto"), r.Header.Get("X-Fugue-Release-ID"))
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Alt-Svc", `h3=":8443"`)
		_, _ = io.WriteString(w, "data: ok\n\n")
	}))
	defer origin.Close()
	available := func() netip.AddrPort {
		probe := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
		defer probe.Close()
		return netip.MustParseAddrPort(probe.Addr().String())
	}
	gateway := available()
	ca, _, cert := relayFixtureCertificates(t, now)
	srv := gatewayConfig{Node: "receiver-a", Peer: node, Group: group, Address: gateway, PeerSAN: "sender.example.test", Role: "receiver"}
	cli := gatewayConfig{Node: node, Peer: srv.Node, Group: group, Address: gateway, PeerSAN: "receiver.example.test", Role: "sender"}
	sink := NewService(config.EdgeConfig{EdgeID: srv.Node, EdgeGroupID: group}, log.New(io.Discard, "", 0))
	sink.RouteBundleSource = src
	sink.InventoryProducer.IdentityKeyringFile = readerFile
	sink.recordSyncSuccess(sign(1), "", now, false)
	sink.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	tr := newDefaultEdgeProxyTransport().(*http.Transport)
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		if addr != "app.ns.svc.cluster.local:8080" {
			return nil, errors.New("wrong Service destination")
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", origin.Listener.Addr().String())
	}
	sink.proxyBase = tr
	// Only the selected cluster receiver can read the original verifier.
	// There is no route to the original authority in the host environment.
	srv.RouteHost, cli.RouteHost = cli.PeerSAN, cli.PeerSAN
	sinkDir := writeGatewayFixture(t, ca, srv, cert(cli.PeerSAN, 2))
	hostDir := writeGatewayFixture(t, ca, cli, cert(srv.PeerSAN, 3))
	pub, key := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	mustNoErr(t, os.WriteFile(filepath.Join(sinkDir, "route-signing.seed"), key.Seed(), 0600))
	mustNoErr(t, sink.installRouteBundleBootstrap())
	server, listener, err := sink.configureGateway(sinkDir)
	mustNoErr(t, err)
	prober := server.Handler.(*serviceGateway)
	endpoint := available()
	prober.observer = &hostObserver{address: endpoint, roots: proofRoots}
	go func() { _ = server.ServeTLS(listener, "", "") }()
	defer server.Close()
	t.Setenv("FUGUE_EDGE_SERVICE_GATEWAY_DIR", hostDir)
	src.URL = "https://" + net.JoinHostPort(cli.RouteHost, strconv.Itoa(int(gateway.Port()))) + edgeControlBundlePath
	src.BootstrapCAFile = filepath.Join(hostDir, "ca.pem")
	src.VerifierKeyringFile = filepath.Join(hostDir, "route.pub")
	mustNoErr(t, os.WriteFile(src.VerifierKeyringFile, pub, 0600))
	cfg.CaddyHTTPListenAddr = available().String()
	clearClient := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	t.Setenv("INVOCATION_ID", "isolated-host-process")
	runtime := testkit.Must(os.MkdirTemp("", "traffic-"))(t)
	defer os.RemoveAll(runtime)
	t.Setenv("RUNTIME_DIRECTORY", runtime)
	check, err := CheckHost(t.Context(), cfg, src, log.Default(), "serve-worker", root, endpoint.String())
	if err != nil || check.Active != 1 || check.Hosts != 1 || check.Certificates != 1 || check.ServiceTargets != 1 || check.ControlTargets != 0 {
		t.Fatalf("cold Service evidence = %+v, err = %v", check, err)
	}
	if issued.Load() != 1 || requests.Load() != 1 || originCalls.Load() != 0 || len(heartbeat) != 0 {
		t.Fatal("cold check dispatched a request, contacted a public listener or reported serving")
	}
	if _, err := os.Stat(cfg.CachePath); !os.IsNotExist(err) {
		t.Fatalf("cold check touched serving state: %v", err)
	}
	for i, engine := range []string{"serve-worker", "serve-haproxy", "serve-worker", "serve-haproxy"} {
		unavailable.Store(i == 2)
		if i == 3 {
			generation.Store(2)
			sink.recordSyncSuccess(sign(2), "", now, false)
		}
		started := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), 19*time.Second)
		done := make(chan error, 1)
		go func() { done <- RunHost(ctx, cfg, src, log.Default(), engine, root, endpoint.String()) }()
		select {
		case err := <-done:
			cancel()
			t.Fatalf("step %d startup: %v", i, err)
		case <-heartbeat:
		case <-ctx.Done():
			cancel()
			t.Fatalf("step %d heartbeat unavailable", i)
		}
		for _, tc := range []struct {
			domain, path string
			code         int
		}{
			{host, "/path?q=a%20b", 308}, {"unknown.example.test", "/", 421},
			{host, "/.well-known/acme-challenge/" + strings.Repeat("a", 43), 200},
		} {
			req := testkit.Must(http.NewRequestWithContext(ctx, http.MethodGet, "http://"+cfg.CaddyHTTPListenAddr+tc.path, nil))(t)
			req.Host = tc.domain
			res, err := clearClient.Do(req)
			if err != nil {
				cancel()
				t.Fatal(err)
			}
			data, err := io.ReadAll(res.Body)
			_ = res.Body.Close()
			if err != nil || res.StatusCode != tc.code || tc.code == 308 && res.Header.Get("Location") != "https://"+host+tc.path ||
				tc.code == 200 && string(data) != strings.Repeat("a", 43)+".proof" {
				cancel()
				t.Fatalf("unexpected cleartext response: %d %q %q", res.StatusCode, res.Header.Get("Location"), data)
			}
		}
		tlsClient := &tls.Config{RootCAs: proofRoots, ServerName: host}
		identity := hostProbe{Node: node, Group: group, Instance: cfg.EdgeInstanceUID, Epoch: cfg.EdgeReleaseEpoch, Invocation: os.Getenv("INVOCATION_ID")}
		digest := testkit.Must(routeproof.Digest(route))(t)
		if _, err := publicHostLeaf(ctx, endpoint, host, digest, identity, proofRoots); err != nil {
			cancel()
			t.Fatalf("step %d: public H3 proof: %v", i, err)
		}
		// Exercise the signed, pinned mTLS round trip without waiting for
		// a periodic refresh. The observer must never touch a tenant.
		prober.observer.mu.Lock()
		prober.observer.last = time.Time{}
		prober.observer.mu.Unlock()
		checker := NewServiceWithEdgeSources(standaloneHostConfig(cfg), src, InventoryProducerConfig{}, log.Default())
		mustNoErr(t, checker.installRouteBundleBootstrap())
		stopVerifier := testkit.Must(checker.startServiceGateway(ctx, hostDir))(t)
		checker.hostDiscovery = &hostDiscovery{pub: pub, invocation: identity.Invocation, address: endpoint}
		mustNoErr(t, checker.hostDiscovery.setLeaves(map[string][]byte{host: []byte(public + "\n" + priv + "\n")}))
		if _, err := checker.probeServingTLSWithRoots(ctx, endpoint.String(), host, checker.Config.CaddyProxyProtocolEnabled, time.Second, proofRoots); err != nil {
			cancel()
			t.Fatalf("step %d direct host TLS readiness probe: %v", i, err)
		}
		for _, target := range routesToServe {
			proof, err := checker.probePlatformServingRouteWithRoots(ctx, target, time.Second, proofRoots)
			want := testkit.Must(routeproof.Digest(target))(t)
			if err != nil || proof.Digest != want || proof.State != checker.platformServingRouteProofState(target) {
				cancel()
				t.Fatalf("step %d direct host route proof for %s: state=%q digest=%q err=%v", i, target.Status, proof.State, proof.Digest, err)
			}
		}
		if _, err := checker.probeServingTLSWithRoots(ctx, endpoint.String(), host, true, time.Second, proofRoots); err == nil {
			cancel()
			t.Fatal("standalone TLS accepted a PROXY-prefixed target")
		}
		mustNoErr(t, checker.refreshHostObservation(ctx))
		record := checker.hostDiscovery.current.Load()
		if record == nil || record.Domains[host].Root != digest || record.Domains[host].Leaf == "" {
			t.Fatalf("step %d: missing per-host QUIC receipt", i)
		}
		if err := checker.refreshHostObservation(ctx); err == nil {
			t.Fatalf("step %d: second observation within budget interval accepted", i)
		}
		stopVerifier()
		identity.Invocation = "old-attempt"
		if _, err := publicHostLeaf(ctx, endpoint, host, digest, identity, proofRoots); err == nil {
			cancel()
			t.Fatalf("step %d: old process accepted public H3 proof", i)
		}
		h2 := &http.Transport{TLSClientConfig: tlsClient.Clone(), ForceAttemptHTTP2: true}
		h3 := &http3.Transport{TLSClientConfig: tlsClient.Clone()}
		uploadPair := func() {
			t.Helper()
			for j, transport := range []http.RoundTripper{h2, h3} {
				req := testkit.Must(http.NewRequestWithContext(ctx, "POST", "https://"+endpoint.String()+"/stream", bytes.NewReader(payload)))(t)
				req.Host = host
				req.Header.Set("Accept", "text/event-stream")
				req.Header.Set("Idempotency-Key", "fixture")
				req.Header.Set("X-Forwarded-For", "192.0.2.1")
				req.GetBody = nil
				res, err := transport.RoundTrip(req)
				if err != nil {
					cancel()
					t.Fatalf("step %d transport %d: %v", i, j, err)
				}
				got, err := io.ReadAll(res.Body)
				_ = res.Body.Close()
				if res.StatusCode != 200 || res.ProtoMajor != j+2 || err != nil || string(got) != "data: ok\n\n" || res.Header.Get("Alt-Svc") != "" {
					cancel()
					t.Fatalf("step %d: %s %d %q %v advertisement=%q", i, res.Proto, res.StatusCode, got, err, res.Header.Get("Alt-Svc"))
				}
			}
		}
		uploadPair()
		state := readHostActivity(t, runtime)
		if state.TCP < 1 || state.QUIC < 1 {
			cancel()
			t.Fatalf("step %d idle clients must prevent a handoff: %+v", i, state)
		}
		elapsed := time.Since(started)
		if i == 3 {
			// Keep the existing clients alive until the authenticated control
			// update has reached the same listener. The retained connections
			// must finish another POST and retire without a local close.
			withdraw.Store(true)
			for _, delay := range []time.Duration{5 * time.Second, 100 * time.Millisecond, 500 * time.Millisecond, time.Second} {
				time.Sleep(delay)
				state = readHostActivity(t, runtime)
				if state.Draining {
					break
				}
			}
			if !state.Draining {
				cancel()
				t.Fatal("listener did not observe the requested withdrawal")
			}
			plain := &http.Transport{}
			req := testkit.Must(http.NewRequestWithContext(ctx, http.MethodGet, "http://"+cfg.CaddyHTTPListenAddr+"/check", nil))(t)
			req.Host = host
			res := testkit.Must(plain.RoundTrip(req))(t)
			_ = res.Body.Close()
			plain.CloseIdleConnections()
			if res.StatusCode != 308 || !res.Close {
				cancel()
				t.Fatal("withdrawn redirect did not retire the HTTP connection")
			}
			uploadPair()
		} else {
			h2.CloseIdleConnections()
			_ = h3.Close()
		}
		for _, delay := range []time.Duration{0, 10, 50, 200, 500, 1000} {
			time.Sleep(delay * time.Millisecond)
			state = readHostActivity(t, runtime)
			if state.TCP == 0 && state.QUIC == 0 && state.Requests == 0 {
				break
			}
		}
		if state.TCP != 0 || state.QUIC != 0 || state.Requests != 0 {
			cancel()
			t.Fatalf("step %d activity remained at handoff: %+v", i, state)
		}
		if i == 3 {
			h2.CloseIdleConnections()
			_ = h3.Close()
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Fatalf("step %d drain: %v", i, err)
		}
		t.Logf("step=%d engine=%s first upload pair finished in %s, withdrawal and exit=%s routeUnavailable=%t", i, engine, elapsed, time.Since(started)-elapsed, unavailable.Load())
	}
	if issued.Load() != 2 || requests.Load() != 6 || originCalls.Load() != 10 {
		t.Fatalf("certificates=%d publications=%d upstreams=%d", issued.Load(), requests.Load(), originCalls.Load())
	}
	var cache cacheFile
	mustNoErr(t, json.Unmarshal(testkit.Must(os.ReadFile(cfg.CachePath))(t), &cache))
	if cache.Bundle.Version != sign(2).Version {
		t.Errorf("did not converge after outage, got %s", cache.Bundle.Version)
	}
}

func TestStandaloneHostConfigRemovesClusterCaddyProxyProtocol(t *testing.T) {
	t.Setenv("FUGUE_EDGE_CADDY_PROXY_PROTOCOL_ENABLED", "")
	t.Setenv("FUGUE_EDGE_CADDY_PROXY_PROTOCOL_TRUSTED_CIDRS", "192.0.2.0/24")
	cluster := config.EdgeFromEnv()
	if !cluster.CaddyProxyProtocolEnabled || len(cluster.CaddyProxyProtocolTrustedCIDRs) != 1 {
		t.Fatalf("fixture did not capture the inherited cluster default: enabled=%t trusted=%v", cluster.CaddyProxyProtocolEnabled, cluster.CaddyProxyProtocolTrustedCIDRs)
	}
	host := standaloneHostConfig(cluster)
	if host.CaddyEnabled || host.CaddyProxyProtocolEnabled || len(host.CaddyProxyProtocolTrustedCIDRs) != 0 {
		t.Fatalf("standalone host retained Caddy listener policy: enabled=%t trusted=%v", host.CaddyProxyProtocolEnabled, host.CaddyProxyProtocolTrustedCIDRs)
	}
	if !cluster.CaddyProxyProtocolEnabled || len(cluster.CaddyProxyProtocolTrustedCIDRs) != 1 {
		t.Fatal("standalone normalization mutated the cluster configuration")
	}
}

func TestEventHostCgroupAccounting(t *testing.T) {
	dir := t.TempDir()
	for k, v := range map[string]string{"memory.max": "134217728", "memory.current": "10485760", "memory.stat": "inactive_file 2097152\n"} {
		mustNoErr(t, os.WriteFile(filepath.Join(dir, k), []byte(v), 0600))
	}
	got := sampleFlowResourcesAt(dir, false)
	if got.containerLimit != 128<<20 || got.containerUsed != 8<<20 || got.memoryUsed != got.containerUsed {
		t.Fatal("failed to account for shared service memory")
	}
	mustNoErr(t, os.WriteFile(filepath.Join(dir, "memory.max"), []byte("max"), 0600))
	if got := sampleFlowResourcesAt(dir, false); got.containerLimit > 0 || got.memoryLimit > 0 {
		t.Fatal("unlimited service fell back to worker heap")
	}
}

func readHostActivity(t *testing.T, runtime string) hostActivity {
	t.Helper()
	conn := testkit.Must(net.DialTimeout("unix", filepath.Join(runtime, "traffic.sock"), 2*time.Second))(t)
	defer conn.Close()
	mustNoErr(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
	var state hostActivity
	mustNoErr(t, json.NewDecoder(conn).Decode(&state))
	if state.Invocation != os.Getenv("INVOCATION_ID") {
		t.Fatalf("activity belongs to another invocation: %+v", state)
	}
	return state
}

func TestHostActivityRequiresBothHAProxyListeners(t *testing.T) {
	const header = "# pxname,svname,qcur,qmax,scur,status\n"
	const tcp = "event,edge-tcp,,,12,OPEN\n"
	const quic = "event,edge-quic,,,4,OPEN\n"
	a, b, err := proxySessions(strings.NewReader(header + tcp + quic))
	if err != nil || a != 12 || b != 4 {
		t.Fatalf("bad listener counters: %d, %d, %v", a, b, err)
	}
	for name, rows := range map[string]string{
		"missing": tcp, "duplicate": tcp + tcp + quic, "truncated": tcp + quic[:len(quic)-2],
		"short row": tcp + "event,edge-quic,,,0\n",
		"negative":  tcp + strings.Replace(quic, "4", "-1", 1),
		"extra":     tcp + quic + "event,new,,,0,OPEN\n",
		"excess":    tcp + quic + strings.Repeat("\n", 1<<16),
	} {
		if _, _, err := proxySessions(strings.NewReader(header + rows)); err == nil {
			t.Errorf("%s activity report accepted", name)
		}
	}
}
