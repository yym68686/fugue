package edge

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"encoding/json"
	"io"
	"log"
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
	"fugue/internal/testkit"
	"fugue/internal/trafficbinding"
)

const (
	dispatchGroup   = "edge-group-test"
	dispatchHost    = "tenant.example.test"
	directHost      = "direct.example.test"
	dispatchService = "http://service.ns.svc.cluster.local:8080"
)

func dispatchBundle(t *testing.T, seq uint64, gray bool, release, service string) model.EdgeRouteBundle {
	t.Helper()
	name := "version-" + strconv.FormatUint(seq, 10)
	d := "sha256:" + strings.Repeat("a", 64)
	meta := &model.TrafficReleaseBinding{Schema: trafficbinding.Schema, ReleaseSetID: name, ReleaseSetDigest: d, ReleaseSetGeneration: name,
		RouteArtifactID: name, RouteArtifactDigest: d, RouteArtifactGeneration: name, RouteArtifactSequence: int64(seq), ReleaseID: name,
		ReleaseChannel: model.PlatformArtifactReleaseChannelFull, FencingToken: int64(seq), ScopeKey: "global", IntentDigest: d, PolicyDigest: d,
		InputSnapshotDigest: d, CompilerVersion: "test", ProjectionDigest: d}
	if gray {
		meta.ReleaseChannel = model.PlatformArtifactReleaseChannelGray
		meta.EdgeGroupIDs = []string{dispatchGroup}
		meta.CanaryRuleRef = "cohort=test"
	}
	route := model.EdgeRouteBinding{Hostname: dispatchHost, PathPrefix: "/", RouteKind: model.EdgeRouteKindCustomDomain, TenantID: "tenant", AppID: "app",
		EdgeGroupID: dispatchGroup, Status: model.EdgeRouteStatusActive, RoutePolicy: model.EdgeRoutePolicyEnabled,
		RouteGeneration: release, UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService,
		UpstreamScope: model.EdgeRouteUpstreamScopeLocalService, UpstreamURL: dispatchService, ServicePort: 8080,
		Upstreams: []model.EdgeRouteUpstream{{UpstreamURL: service, ReleaseID: release, DeploymentGeneration: release, Role: model.AppReleaseRoleStable, Weight: 100, Status: model.EdgeRouteStatusActive, RuntimeID: "runtime",
			UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService, ServicePort: 8080}}}
	binding := compileGatewayBinding(t, route, name)
	// A single group publication can carry a weighted release replacement
	// and a new deployment behind an unchanged, unweighted Service.
	direct := route
	direct.Hostname, direct.RouteKind = directHost, model.EdgeRouteKindPlatformDomain
	direct.Upstreams = nil
	direct.DeploymentGeneration, direct.CacheNamespace = release, "cache-"+release
	b := model.EdgeRouteBundle{TrafficRelease: meta, Issuer: "fugue-edge-control", EdgeGroupID: dispatchGroup, GeneratedAt: time.Now().UTC().Truncate(time.Second),
		Generation: name, Version: groupPublicationVersion(name, seq, 1), Routes: []model.EdgeRouteBinding{binding, compileGatewayBinding(t, direct, name)}}
	if seq > 1 {
		b.PreviousGeneration = "version-" + strconv.FormatUint(seq-1, 10)
	}
	return bundleauth.SignEdgeRouteBundle(b, testCacheKey, testCacheKeyID, time.Minute)
}

func dispatchMetadata(b model.EdgeRouteBundle) routePublicationMetadata {
	return routePublicationMetadata{Source: edgeControlRouteSourceV1, GroupID: b.EdgeGroupID, Generation: b.Generation, PublicationSequence: uint64(b.TrafficRelease.RouteArtifactSequence), RecoveryEpoch: 1}
}

// Exercise the real mTLS pair, group signature, host projection, sender proxy
// and receiver. Stop at the last Service dial to count actual dispatches.
func TestGatewayProjectedDispatch(t *testing.T) {
	const authority = "receiver.example.test"
	const nextService = "http://next.ns.svc.cluster.local:8080"
	now := time.Now().UTC()
	previous := dispatchBundle(t, 1, false, "prior", dispatchService)
	next := dispatchBundle(t, 2, true, "updated", nextService)
	readerFile, readerKey := writeInventoryProducerKeyringFixture(t, dispatchGroup)
	var response atomic.Pointer[model.EdgeRouteBundle]
	control := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isProjectedReader(readerKey, "worker-b", dispatchGroup, r) {
			t.Error("unexpected route reader")
			w.WriteHeader(403)
			return
		}
		b := response.Load()
		if b == nil {
			w.WriteHeader(403)
			return
		}
		w.Header().Set(edgeControlGroupHeader, dispatchGroup)
		w.Header().Set(edgeControlGenerationHeader, b.Generation)
		w.Header().Set(edgeControlPublicationHeader, strconv.FormatUint(dispatchMetadata(*b).PublicationSequence, 10))
		w.Header().Set(edgeControlRecoveryEpochHeader, "1")
		w.Header().Set("ETag", strconv.Quote(b.Version))
		if r.Header.Get("If-None-Match") == strconv.Quote(b.Version) {
			w.WriteHeader(304)
			return
		}
		_ = json.NewEncoder(w).Encode(b)
	}))
	defer control.Close()
	edge := func(id string) *Service {
		s := NewService(config.EdgeConfig{EdgeID: id, EdgeGroupID: dispatchGroup, CaddyEnabled: true, RequestBodyBufferPath: t.TempDir(), RequestBodyBufferMaxBytes: 1 << 20, RequestBodyBufferTotalMaxBytes: 2 << 20}, log.New(io.Discard, "", 0))
		s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
		return s
	}
	receiver, sender := edge("worker-a"), edge("worker-b")
	verifier := filepath.Join(t.TempDir(), "keyring")
	writeEdgeVerifierKeyring(t, verifier, dispatchGroup, testCacheKeyID, []byte(testCacheKey))
	receiver.InventoryProducer.IdentityKeyringFile = readerFile
	receiver.RouteBundleHTTPClient = control.Client()
	receiver.RouteBundleSource = RouteBundleSourceConfig{URL: control.URL + edgeControlBundlePath, VerifierKeyringFile: verifier}
	mustNoErr(t, receiver.verifyBundle(previous, time.Now()))
	receiver.recordSyncSuccessWithPublication(previous, "", time.Now(), false, dispatchMetadata(previous))
	var calls atomic.Int32
	receiver.proxyBase = roundTripFunc(func(r *http.Request) (*http.Response, error) {
		calls.Add(1)
		var data []byte
		var err error
		if r.Body != nil {
			data, err = io.ReadAll(r.Body)
			r.Body.Close()
		}
		if err != nil || r.Header.Get(gatewayProof) != "" || r.Header.Get(gatewayOutcome) != "" || r.Header.Get("X-Fugue-Edge-App-Id") != "app" {
			t.Error("invalid private dispatch")
		}
		switch r.URL.Path {
		case "/nonstandard":
			return &http.Response{StatusCode: 712, Header: http.Header{"X-Fugue-Service-Outcome": {"service"}}, Body: http.NoBody}, nil
		case "/tenant-error":
			return &http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{"X-Fugue-Service-Outcome": {"transport"}}, Body: http.NoBody}, nil
		case "/cannot-connect":
			return nil, io.ErrUnexpectedEOF
		}
		if r.Header.Get("X-Fugue-Edge-Route") == directHost {
			if r.Header.Get("X-Fugue-Release-ID") != "" || r.Header.Get("X-Fugue-Release-Role") != "" || r.URL.Host != "service.ns.svc.cluster.local:8080" {
				t.Error("direct Service acquired a release or changed address")
			}
			if r.URL.Path == "/restricted" {
				return &http.Response{StatusCode: 403, Header: make(http.Header), Body: io.NopCloser(strings.NewReader("app denied"))}, nil
			}
		}
		payload := strings.Join([]string{r.Header.Get("X-Fugue-Release-ID"), r.URL.Host, string(data)}, "|")
		return &http.Response{StatusCode: 200, Header: make(http.Header), Body: io.NopCloser(strings.NewReader(payload))}, nil
	})
	root, roots, cert := relayFixtureCertificates(t, now)
	public, private := testkit.Must2(ed25519.GenerateKey(rand.Reader))(t)
	lines := make(receivedFactLines, 32)
	receiver.Logger = log.New(lines, "", 0)
	gateway := &serviceGateway{service: receiver, peer: "worker-b", projection: &routeProjection{signer: private}, factsIn: newFactReceiver()}
	server := httptest.NewUnstartedServer(gateway)
	addr := netip.MustParseAddrPort(server.Listener.Addr().String())
	gateway.projection.authority = authority + ":" + strconv.Itoa(int(addr.Port()))
	server.TLS = &tls.Config{Certificates: []tls.Certificate{cert(authority, 2)}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: roots}
	server.EnableHTTP2 = true
	server.StartTLS()
	defer server.Close()
	client := gatewayConfig{Role: "sender", RouteHost: authority, PeerSAN: authority, Peer: "worker-a", Node: "worker-b", Group: dispatchGroup, Address: addr}
	dir := writeGatewayFixture(t, root, client, cert("sender.example.test", 3))
	key := filepath.Join(dir, "route.pub")
	mustNoErr(t, os.WriteFile(key, public, 0600))
	sender.RouteBundleSource = RouteBundleSourceConfig{URL: "https://" + gateway.projection.authority + edgeControlBundlePath, BootstrapIP: addr.Addr().String(), BootstrapCAFile: filepath.Join(dir, "ca.pem"), VerifierKeyringFile: key}
	mustNoErr(t, sender.installRouteBundleBootstrap())
	closeClient := testkit.Must(sender.startServiceGateway(t.Context(), dir))(t)
	defer closeClient()

	project := func(b *model.EdgeRouteBundle, etag string, want int) {
		t.Helper()
		response.Store(b)
		req := testkit.Must(http.NewRequestWithContext(t.Context(), http.MethodGet, sender.RouteBundleSource.URL+"?edge_group_id="+dispatchGroup+"&edge_id=worker-b", nil))(t)
		if etag != "" {
			req.Header.Set("If-None-Match", etag)
		}
		res := testkit.Must(sender.RouteBundleHTTPClient.Do(req))(t)
		defer res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("project: got %d, want %d", res.StatusCode, want)
		}
		if want == 200 || want == 304 {
			sender.acceptFactSession(res.Header)
		}
		if want == 200 {
			published, p, err := sender.readVerifiedPublication(res, routeSourceSelection{}, time.Now())
			mustNoErr(t, err)
			if published.Version != b.Version {
				t.Fatal("wrong projection")
			}
			sender.recordSyncSuccessWithPublication(published, res.Header.Get("ETag"), time.Now(), false, p)
		}
	}
	checkDispatch := func(req *http.Request, status int, body string, count int32) {
		t.Helper()
		start := calls.Load()
		w := httptest.NewRecorder()
		sender.ProxyHandler().ServeHTTP(w, req)
		if len(w.Header().Values(gatewayOutcome)) != 0 {
			t.Fatal("private outcome leaked to the public response")
		}
		if w.Code != status || w.Body.String() != body || calls.Load()-start != count {
			t.Fatalf("%s %s: got %d %q (%d origin calls), want %d %q (%d calls)", req.Method, req.URL, w.Code, w.Body.String(), calls.Load()-start, status, body, count)
		}
	}
	call := func(code int, body string) {
		t.Helper()
		req := httptest.NewRequest("POST", "https://"+dispatchHost+"/upload", strings.NewReader("exactly-once"))
		req.RemoteAddr = "127.0.0.1:5000"
		req.Header.Set(edgeClientProtocolHeader, "HTTP/2.0")
		req.Header.Set("Idempotency-Key", "single")
		var count int32
		if code == 200 {
			count = 1
		}
		checkDispatch(req, code, body, count)
	}
	const priorOK = "prior|service.ns.svc.cluster.local:8080|exactly-once"
	const nextOK = "updated|next.ns.svc.cluster.local:8080|exactly-once"
	page := func() *http.Request { return httptest.NewRequest("GET", "https://"+directHost+"/", nil) }
	const directOK = "|service.ns.svc.cluster.local:8080|"
	project(&previous, "", 200)
	call(200, priorOK)
	checkDispatch(page(), 200, directOK, 1)
	lines.check(t, dispatchHost, "prior", "POST")
	lines.check(t, directHost, "", "GET")
	if calls.Load() != 2 {
		t.Fatal("a fact batch caused an additional origin request")
	}
	for _, tc := range []struct {
		path    string
		status  int
		outcome string
		class   string
	}{
		{"/tenant-error", 502, "service", model.PlatformErrorClassOriginConnectedApp5xx},
		{"/cannot-connect", 502, "transport", model.PlatformErrorClassOriginUnavailable},
		{"/nonstandard", 712, "", model.PlatformErrorClassEvidenceUnknown},
	} {
		req := httptest.NewRequest("POST", "https://"+dispatchHost+tc.path, strings.NewReader("exactly-once"))
		req.Header.Set("Idempotency-Key", "single")
		req.Header.Set(gatewayOutcome, "service")
		checkDispatch(req, tc.status, "", 1)
		select {
		case b := <-lines:
			var item map[string]any
			mustNoErr(t, json.Unmarshal(b, &item))
			var summary map[string]any
			mustNoErr(t, json.Unmarshal([]byte(item["summary_json"].(string)), &summary))
			outcome, _ := summary["service_outcome"].(string)
			if item["status_code"] != float64(tc.status) || item["platform_error_class"] != tc.class || outcome != tc.outcome {
				t.Errorf("attribution for %s: got %v %v, want %s %v", tc.path, item["platform_error_class"], summary["service_outcome"], tc.class, tc.outcome)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing failure measurement")
		}
	}
	held := receiver.currentRouteIndex()
	// Switch while the client is still writing to the local spool. No
	// origin request (or receipt) exists before the upload completes.
	start := calls.Load()
	beforeEOF := func() {
		if _, _, active := sender.bodyBuffer.stats(); active != 1 {
			t.Fatal("upload was not being buffered")
		}
		if calls.Load() != start {
			t.Error("origin contacted before the end of the upload")
		}
		project(&next, strconv.Quote(previous.Version), 200)
	}
	req := httptest.NewRequest("POST", "https://"+dispatchHost+"/upload", io.MultiReader(strings.NewReader("exactly-"), &switchReader{beforeEOF, strings.NewReader("once")}))
	req.ContentLength = int64(len("exactly-once"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Idempotency-Key", "single")
	w := httptest.NewRecorder()
	sender.ProxyHandler().ServeHTTP(w, req)
	if w.Code != 200 || w.Body.String() != nextOK || calls.Load() != start+1 {
		t.Errorf("first POST across rollover: %d %q, %d origin calls", w.Code, w.Body, calls.Load()-start)
	}
	call(200, nextOK)
	checkDispatch(page(), 200, directOK, 1)
	checkDispatch(httptest.NewRequest("GET", "https://"+directHost+"/restricted", nil), 403, "app denied", 1)
	checkDispatch(httptest.NewRequest("POST", "https://"+directHost+"/upload", strings.NewReader("payload")), 200, directOK+"payload", 1)
	if receiver.currentRouteIndex() != held {
		t.Fatal("a private read advanced the public listener")
	}
	project(&next, strconv.Quote(next.Version), 304)
	call(200, nextOK)
	if _, err := gateway.target(dispatchHost, "/upload", "prior", time.Now()); err == nil {
		t.Error("stale peer decision remained usable")
	}
	if _, err := gateway.target(dispatchHost, "/upload", "updated", next.ValidUntil); err == nil {
		t.Error("expired projection served")
	}
	project(nil, "", 403)
	call(403, "")
	checkDispatch(page(), 403, "", 0)
	project(&next, strconv.Quote(next.Version), 304)
	call(200, nextOK)
	project(&next, "", 200)
	call(200, nextOK)
	// Simulate an independent receiver restart with the public listener
	// still held. A matching 304 for the host must not result in a 403 loop.
	gateway.published.Store(nil)
	project(&next, strconv.Quote(next.Version), 304)
	call(200, nextOK)
	checkDispatch(page(), 200, directOK, 1)
	saved := gateway.published.Load()
	late := *saved
	late.activation++
	gateway.published.Store(&late)
	call(403, "")
	project(&next, strconv.Quote(next.Version), 304)
	call(200, nextOK)
	// Force the private hop to queue behind a running request. Withdraw
	// the reader before it receives a grant, without touching public state.
	c := &receiver.flows
	c.mu.Lock()
	c.window = 1
	c.nextSample = time.Now().Add(time.Hour)
	c.mu.Unlock()
	block := requireEdgeFlow(t, c, "other")
	start = calls.Load()
	complete := make(chan int, 1)
	go func() {
		w := httptest.NewRecorder()
		sender.ProxyHandler().ServeHTTP(w, httptest.NewRequest("POST", "https://"+dispatchHost+"/upload", strings.NewReader("queued")))
		complete <- w.Code
	}()
	waitForFlowQueue(t, c, 1)
	authorized := gateway.published.Load()
	project(nil, "", 403)
	block.finish()
	select {
	case code := <-complete:
		if code != 503 || start != calls.Load() {
			t.Fatalf("revoked queued POST reached origin: HTTP %d calls %d", code, calls.Load()-start)
		}
	case <-time.After(4 * time.Second):
		t.Fatal("queued POST hung")
	}
	checkFlowDrained(t, c)
	confirmed, authorizedBundle := sender.currentRoutePublicationAndBundle()
	if authorizedBundle == nil || authorizedBundle.Signature != authorized.seal {
		t.Fatal("wrong predecessor for concurrent read")
	}
	if gateway.publishPeer(authorized, 0, authorized.etag, *authorizedBundle, confirmed) {
		t.Fatal("late successful read erased a revocation")
	}
	call(403, "")
	project(&next, strconv.Quote(next.Version), 304)
	call(200, nextOK)
	receiver.recordSyncSuccessWithPublication(next, "", time.Now(), false, dispatchMetadata(next))
	call(200, nextOK)
	checkDispatch(page(), 200, directOK, 1)
	rollback := dispatchBundle(t, 3, false, "prior", dispatchService)
	receiver.recordSyncSuccessWithPublication(rollback, "", time.Now(), false, dispatchMetadata(rollback))
	call(403, "")
	project(&rollback, "", 200)
	call(200, priorOK)
	project(&next, "", 503)
	call(200, priorOK)
	for _, tc := range []struct {
		seq                    uint64
		release, service, want string
	}{
		{4, "prior", nextService, "prior|next.ns.svc.cluster.local:8080|exactly-once"},
		{6, "replacement", dispatchService, "replacement|service.ns.svc.cluster.local:8080|exactly-once"},
	} {
		gray := dispatchBundle(t, tc.seq, true, tc.release, tc.service)
		project(&gray, "", 200)
		call(200, tc.want)
		full := dispatchBundle(t, tc.seq+1, false, "prior", dispatchService)
		receiver.recordSyncSuccessWithPublication(full, "", time.Now(), false, dispatchMetadata(full))
		project(&full, "", 200)
	}
	// Finish buffering a direct POST after the sender advances but while
	// the receiver's public listener still holds the previous publication.
	gray := dispatchBundle(t, 8, true, "newest", nextService)
	upload := httptest.NewRequest("POST", "https://"+directHost+"/upload", &switchReader{func() {
		if _, _, active := sender.bodyBuffer.stats(); active != 1 {
			t.Error("direct upload was not buffered")
			return
		}
		project(&gray, "", 200)
	}, strings.NewReader("once")})
	upload.ContentLength = 4
	upload.Header.Set("Content-Type", "application/json")
	upload.Header.Set("Accept", "text/event-stream")
	checkDispatch(upload, 200, directOK+"once", 1)
}

type switchReader struct {
	trigger func()
	io.Reader
}

func (r *switchReader) Read(p []byte) (int, error) {
	if r.trigger != nil {
		r.trigger()
		r.trigger = nil
	}
	return r.Reader.Read(p)
}

func TestGatewayDirectServiceChange(t *testing.T) {
	prior := dispatchBundle(t, 1, false, "previous", dispatchService)
	next := dispatchBundle(t, 2, true, "updated", dispatchService)
	old, updated := prior.Routes[1], next.Routes[1]
	if selection, ok := stableServiceSuccessor(old, updated); !ok || selection != (model.EdgeRouteUpstream{}) {
		t.Fatalf("expected the same Service without a release selection, got %+v, ok=%v", selection, ok)
	}
	for _, tc := range []struct {
		name   string
		change func(*model.EdgeRouteBinding)
	}{
		{"service", func(r *model.EdgeRouteBinding) { r.UpstreamURL = "http://other.ns.svc.cluster.local:8080" }},
		{"port", func(r *model.EdgeRouteBinding) { r.ServicePort++ }},
		{"owner", func(r *model.EdgeRouteBinding) { r.TenantID = "other" }},
		{"policy", func(r *model.EdgeRouteBinding) { r.CachePolicyID = "restricted" }},
		{"cache only", func(r *model.EdgeRouteBinding) { r.DeploymentGeneration = old.DeploymentGeneration }},
		{"missing deployment", func(r *model.EdgeRouteBinding) { r.DeploymentGeneration = "" }},
		{"weighted", func(r *model.EdgeRouteBinding) { r.Upstreams = next.Routes[0].Upstreams }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := updated
			tc.change(&r)
			if _, ok := stableServiceSuccessor(old, r); ok {
				t.Fatal("unexpected direct Service handoff")
			}
			if _, ok := stableServiceSuccessor(r, old); ok {
				t.Fatal("unexpected reverse handoff")
			}
		})
	}
}

// Check each source of authority independently of the HTTP scenario.
func TestGatewayOverlapScope(t *testing.T) {
	prior := dispatchBundle(t, 1, false, "release", dispatchService)
	next := dispatchBundle(t, 2, true, "release", "http://next.ns.svc.cluster.local:8080")
	a, b := dispatchMetadata(prior), dispatchMetadata(next)
	old, updated := prior.Routes[0], next.Routes[0]
	if selected, ok := stableServiceSuccessor(old, updated); !ok || selected != updated.Upstreams[0] || gatewayPredecessor(a, &prior, b, next) != prior.Version {
		t.Fatal("fixture is not an eligible Service replacement")
	}
	for _, tc := range []struct {
		name   string
		change func(*model.EdgeRouteBinding)
	}{
		{"tenant", func(r *model.EdgeRouteBinding) { r.TenantID = "another" }},
		{"runtime", func(r *model.EdgeRouteBinding) { r.Upstreams[0].RuntimeID = "foreign" }},
		{"app", func(r *model.EdgeRouteBinding) { r.AppID = "other" }},
		{"path", func(r *model.EdgeRouteBinding) { r.PathPrefix = "/protected" }},
		{"exclusion", func(r *model.EdgeRouteBinding) { r.ExcludedEdgeIDs = []string{"worker-a"} }},
		{"disabled", func(r *model.EdgeRouteBinding) { r.Status = model.EdgeRouteStatusDisabled }},
		{"body", func(r *model.EdgeRouteBinding) { r.RequestBodyPolicies = []model.EdgeRequestBodyPolicy{{}} }},
		{"cache", func(r *model.EdgeRouteBinding) { r.CachePolicyID = "private" }},
		{"tls", func(r *model.EdgeRouteBinding) { r.TLSPolicy = "restricted" }},
		{"origin", func(r *model.EdgeRouteBinding) { r.Upstreams[0].OriginBinding = &model.EdgeOriginServiceBinding{} }},
		{"role", func(r *model.EdgeRouteBinding) { r.Upstreams[0].Role = "candidate" }},
		{"weight", func(r *model.EdgeRouteBinding) { r.Upstreams[0].Weight = 80 }},
		{"split", func(r *model.EdgeRouteBinding) { r.Upstreams = append(r.Upstreams, r.Upstreams[0]) }},
		{"port", func(r *model.EdgeRouteBinding) { r.ServicePort++ }},
		{"scope", func(r *model.EdgeRouteBinding) { r.Upstreams[0].UpstreamScope = model.EdgeRouteUpstreamScopeCluster }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := updated
			r.Upstreams = append([]model.EdgeRouteUpstream(nil), updated.Upstreams...)
			tc.change(&r)
			if _, ok := stableServiceSuccessor(old, r); ok {
				t.Fatal("policy change treated as deployment replacement")
			}
		})
	}
	for _, tc := range []struct {
		name   string
		change func(*routePublicationMetadata, *model.EdgeRouteBundle)
	}{
		{"gap", func(_ *routePublicationMetadata, b *model.EdgeRouteBundle) { b.PreviousGeneration = "unknown" }},
		{"recovery", func(p *routePublicationMetadata, _ *model.EdgeRouteBundle) { p.RecoveryEpoch++ }},
		{"candidate", func(p *routePublicationMetadata, _ *model.EdgeRouteBundle) { p.Candidate = true }},
		{"other group", func(_ *routePublicationMetadata, b *model.EdgeRouteBundle) {
			b.TrafficRelease.EdgeGroupIDs = []string{"other"}
		}},
		{"full", func(_ *routePublicationMetadata, b *model.EdgeRouteBundle) {
			b.TrafficRelease.ReleaseChannel = model.PlatformArtifactReleaseChannelFull
		}},
		{"policy data", func(_ *routePublicationMetadata, b *model.EdgeRouteBundle) {
			b.CachePolicies = []model.CachePolicy{{ID: "policy"}}
		}},
		{"tls data", func(_ *routePublicationMetadata, b *model.EdgeRouteBundle) {
			b.TLSAllowlist = []model.EdgeTLSAllowlistEntry{{Hostname: dispatchHost}}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, r := b, next
			r.TrafficRelease = trafficbinding.Clone(next.TrafficRelease)
			tc.change(&p, &r)
			if gatewayPredecessor(a, &prior, p, r) != "" {
				t.Fatal("unrelated publications allowed to overlap")
			}
		})
	}
}

func TestGatewayOriginTransfer(t *testing.T) {
	c := fixedFlowControl(4, 16)
	grant := func(key string) *edgeFlow {
		f, err := c.acquireRequest(t.Context(), "tenant", flowRequest{originKey: key, bytes: edgeFlowWorkingSet})
		mustNoErr(t, err)
		return f
	}
	a, b := grant("a"), grant("b")
	before := c.activeBytes
	b.recordOrigin(503, false)
	if a.moveOrigin("b") || a.originKey != "a" || a.origin.dispatching != 1 || b.origin.dispatching != 1 {
		t.Fatal("ignored new origin pressure or lost previous charge")
	}
	b.headers()
	if !a.moveOrigin("b") || a.origin != b.origin || c.activeBytes != before || c.active != 2 || c.dispatching != 1 || a.origin.active != 2 || a.origin.dispatching != 1 || len(a.owner.origins) != 1 {
		t.Fatal("first dispatch did not transfer exactly one authorized reservation")
	}
	a.finish()
	b.finish()
	checkFlowDrained(t, c)
}
