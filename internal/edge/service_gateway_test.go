package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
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
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgecontrol"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"github.com/gorilla/websocket"
)

func TestServiceGatewayPrivatePodListener(t *testing.T) {
	ep := netip.MustParseAddrPort("100.64.0.13:18499")
	t.Setenv("FUGUE_EDGE_GATEWAY_POD_IP", "10.17.2.9")
	got, err := gatewayListen(ep)
	if err != nil || got.String() != "10.17.2.9:18499" {
		t.Fatalf("wrong local endpoint %s %v", got, err)
	}
	for _, ip := range []string{"", "0.0.0.0", "127.0.0.1", "203.0.113.4", "10.17.2.9:18499", "::ffff:10.17.2.9", "fd00::20"} {
		t.Setenv("FUGUE_EDGE_GATEWAY_POD_IP", ip)
		if bound, err := gatewayListen(ep); err == nil {
			t.Errorf("bound undeclared address %s for %q", bound, ip)
		}
	}
}

func TestServiceGateway(t *testing.T) {
	const host = "tenant.example.test"
	const serviceURL = "http://app.ns.svc.cluster.local:8080"
	var calls atomic.Int64
	finishStream := make(chan struct{})
	finishPublic := make(chan struct{})
	pendingStarted := make(chan struct{})
	releasePending := make(chan struct{})
	uploadStarted := make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Host != "app.ns.svc.cluster.local:8080" || r.Header.Get("X-Fugue-Release-ID") != "release-a" || r.Header.Get(gatewayProof) != "" {
			t.Errorf("origin identity or private proof leaked: %s %s", r.Host, r.Header.Get(gatewayProof))
		}
		switch r.URL.Path {
		case "/hold", "/events":
			done := finishStream
			if r.URL.Path == "/events" {
				done = finishPublic
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "first ")
			w.(http.Flusher).Flush()
			select {
			case <-done:
				_, _ = io.WriteString(w, "last")
			case <-r.Context().Done():
			}
		case "/stream":
			first := make([]byte, 4)
			if _, err := io.ReadFull(r.Body, first); err != nil || string(first) != "part" {
				t.Error("lost upload prefix")
				return
			}
			rest, err := io.ReadAll(r.Body)
			if err != nil || string(rest) != "-two" || r.URL.RawQuery != "q=a%20b" || r.Header.Get("Authorization") != "Bearer fixture" {
				t.Error("request changed in transit")
			}
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: ready\n\n")
			w.(http.Flusher).Flush()
		case "/ws":
			conn, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
			if err != nil {
				t.Error(err)
				return
			}
			defer conn.Close()
			_ = conn.WriteMessage(websocket.TextMessage, []byte("connected"))
		case "/pending":
			close(pendingStarted)
			<-releasePending
			w.WriteHeader(http.StatusNoContent)
		case "/cancel-upload":
			var first [1]byte
			if _, err := io.ReadFull(r.Body, first[:]); err != nil {
				t.Errorf("read first byte: %v", err)
				return
			}
			close(uploadStarted)
			_, _ = io.Copy(io.Discard, r.Body)
		case "/closed":
			c, _, _ := w.(http.Hijacker).Hijack()
			_ = c.Close()
		default:
			w.WriteHeader(204)
		}
	}))
	defer origin.Close()
	now := time.Now().UTC()
	root, _, cert := relayFixtureCertificates(t, now)
	route := model.EdgeRouteBinding{Hostname: host, PathPrefix: "/", RouteKind: model.EdgeRouteKindCustomDomain,
		TenantID: "tenant", AppID: "app", EdgeGroupID: "edge-group-a", Status: model.EdgeRouteStatusActive, RoutePolicy: model.EdgeRoutePolicyEnabled,
		RouteGeneration: "g1", DecisionID: "decision-a", UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService,
		UpstreamScope: model.EdgeRouteUpstreamScopeLocalService, UpstreamURL: serviceURL, ServicePort: 8080,
		Upstreams: []model.EdgeRouteUpstream{{UpstreamURL: serviceURL, ReleaseID: "release-a", Role: "stable", Weight: 100}}}
	publish := func(s *Service, r model.EdgeRouteBinding) {
		b := bundleauth.SignEdgeRouteBundle(model.EdgeRouteBundle{Version: r.RouteGeneration, EdgeGroupID: r.EdgeGroupID, GeneratedAt: now, Routes: []model.EdgeRouteBinding{r}}, "fixture-signing", "key", time.Hour)
		if err := bundleauth.VerifyEdgeRouteBundle(b, "fixture-signing", "key", now); err != nil {
			t.Fatal("test publication is not signed")
		}
		s.recordSyncSuccess(b, "", now, false)
	}
	edge := func(id string) *Service {
		s := NewService(config.EdgeConfig{EdgeID: id, EdgeGroupID: "edge-group-a", CaddyEnabled: true}, log.New(io.Discard, "", 0))
		s.RouteBundleSource.URL = "https://controller.example.test/v1/edge/routes"
		s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
		publish(s, route)
		return s
	}
	receiver, sender := edge("worker-a"), edge("worker-b")
	tr := newDefaultEdgeProxyTransport().(*http.Transport)
	var dials atomic.Int64
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials.Add(1)
		if addr != "app.ns.svc.cluster.local:8080" {
			t.Errorf("unbound origin %s", addr)
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", origin.Listener.Addr().String())
	}
	receiver.proxyBase = tr
	probe := testkit.Must(net.Listen("tcp", "127.0.0.1:0"))(t)
	endpoint := netip.MustParseAddrPort(probe.Addr().String())
	_ = probe.Close()
	server := gatewayConfig{Node: "worker-a", Peer: "worker-b", Group: "edge-group-a", Address: endpoint, PeerSAN: "sender.example.test", Role: "receiver"}
	client := gatewayConfig{Node: "worker-b", Peer: "worker-a", Group: "edge-group-a", Address: endpoint, PeerSAN: "receiver.example.test", Role: "sender"}
	dir := writeGatewayFixture(t, root, server, cert(client.PeerSAN, 2))
	t.Setenv("FUGUE_EDGE_GATEWAY_SHA256", strings.Repeat("0", 64))
	if _, err := receiver.startServiceGateway(t.Context(), dir); err == nil {
		t.Fatal("receiver started with different peer configuration")
	}
	raw := testkit.Must(os.ReadFile(filepath.Join(dir, "gateway.json")))(t)
	t.Setenv("FUGUE_EDGE_GATEWAY_SHA256", fmt.Sprintf("%x", sha256.Sum256(raw)))
	closeServer := testkit.Must(receiver.startServiceGateway(t.Context(), dir))(t)
	t.Setenv("FUGUE_EDGE_GATEWAY_SHA256", "")
	defer closeServer()
	closeClient := testkit.Must(sender.startServiceGateway(t.Context(), writeGatewayFixture(t, root, client, cert(server.PeerSAN, 3))))(t)
	defer closeClient()
	call := func(sender *Service, path string, body io.Reader) *httptest.ResponseRecorder {
		req := httptest.NewRequest("POST", "https://"+host+path, body)
		req.Header.Set("Authorization", "Bearer fixture")
		req.Header.Set("Idempotency-Key", "fixture")
		req.Header.Set("X-Fugue-Release-ID", "forged")
		req.Header.Set(gatewayProof, "forged")
		w := httptest.NewRecorder()
		sender.ProxyHandler().ServeHTTP(w, req)
		return w
	}
	resp := call(sender, "/stream?q=a%20b", strings.NewReader("part-two"))
	if resp.Code != 200 || !bytes.Contains(resp.Body.Bytes(), []byte("data: ready")) {
		t.Fatalf("SSE status %d, %s", resp.Code, resp.Body)
	}
	if res := call(sender, "/empty", nil); res.Code != 204 || dials.Load() != 2 {
		t.Fatalf("Service must resolve per request: %d, dials %d", res.Code, dials.Load())
	}
	wsServer := httptest.NewServer(sender.ProxyHandler())
	defer wsServer.Close()
	ws, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(wsServer.URL, "http")+"/ws", http.Header{"Host": {host}})
	if err != nil {
		t.Fatal(err)
	}
	_, msg, err := ws.ReadMessage()
	_ = ws.Close()
	if err != nil || string(msg) != "connected" {
		t.Fatalf("websocket: %q %v", msg, err)
	}
	if res := call(sender, "/closed", strings.NewReader("only once")); res.Code != 502 || calls.Load() != 4 {
		t.Fatalf("unknown POST result: %d, calls %d", res.Code, calls.Load())
	}
	receiver.flows.mu.Lock()
	originFailures := receiver.flows.originReductions
	receiver.flows.mu.Unlock()
	if originFailures != 1 {
		t.Fatalf("the closed Service connection should reduce the receiver window once, got %d", originFailures)
	}
	swapped := route
	swapped.RouteGeneration = "g2"
	publish(receiver, swapped)
	if res := call(sender, "/empty", nil); res.Code != 403 || calls.Load() != 4 {
		t.Fatalf("old generation reached origin: %d %d", res.Code, calls.Load())
	}
	publish(sender, swapped)
	if res := call(sender, "/empty", nil); res.Code != 204 || calls.Load() != 5 {
		t.Fatalf("new generation unavailable: %d", res.Code)
	}
	swapped.ExcludedEdgeIDs = []string{client.Node}
	publish(receiver, swapped)
	if res := call(sender, "/empty", nil); res.Code != 403 || calls.Load() != 5 {
		t.Fatal("receiver ignored edge exclusion")
	}
	control := route
	control.AppID, control.TenantID, control.Upstreams = "", "", nil
	control.UpstreamScope, control.ServicePort = model.EdgeRouteUpstreamScopeCluster, 0
	for _, kind := range []string{model.EdgeRouteKindControlPlaneAPI, "control-plane-mesh"} {
		control.RouteKind = kind
		publish(receiver, control)
		publish(sender, control)
		got, err := sender.gateway.target(host, "/empty", "", now)
		if err != nil || got.route.ServicePort != 8080 {
			t.Fatalf("%s must use the explicit signed URL port: %v %d", kind, err, got.route.ServicePort)
		}
	}
	for _, bad := range []struct {
		scope string
		port  int
		url   string
	}{
		{model.EdgeRouteUpstreamScopeLocalService, 0, serviceURL},
		{model.EdgeRouteUpstreamScopeCluster, 8081, serviceURL},
		{model.EdgeRouteUpstreamScopeCluster, 0, "http://app.ns.svc.cluster.local"},
		{model.EdgeRouteUpstreamScopeCluster, 0, "http://unbound.example.test:8080"},
	} {
		control.UpstreamScope, control.ServicePort, control.UpstreamURL = bad.scope, bad.port, bad.url
		publish(sender, control)
		if _, err := sender.gateway.target(host, "/empty", "", now); err == nil {
			t.Fatalf("accepted inconsistent Service binding %#v", bad)
		}
	}
	publish(receiver, route)
	publish(sender, route)
	unauthorized := edge("worker-b")
	stop := testkit.Must(unauthorized.startServiceGateway(t.Context(), writeGatewayFixture(t, root, client, cert("other.example.test", 4))))(t)
	defer stop()
	if res := call(unauthorized, "/empty", nil); res.Code != 502 || calls.Load() != 5 {
		t.Fatal("certificate with the wrong SAN accepted")
	}

	t.Run("reuse only authenticated reads until the exact grant changes", func(t *testing.T) {
		gw := sender.gateway
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()

		// Observe actual TLS connections. Origin dials below count the
		// separate, non-reusable Service hop on the receiver.
		request := func(method, path string, status int) (*http.Response, httptrace.GotConnInfo) {
			t.Helper()
			var got httptrace.GotConnInfo
			trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { got = info }}
			req := testkit.Must(http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), method, serviceURL+path, nil))(t)
			req.Header.Set("X-Fugue-Edge-Route", host)
			req.Header.Set("X-Fugue-Release-Id", "release-a")
			req.Header.Set("X-Fugue-Release-Role", "stable")
			req.Header.Set("X-Fugue-Edge-App-Id", "app")
			req.Header.Set("Idempotency-Key", "fixture")
			selected, ok, _ := sender.currentRouteIndex().routeForHost(host)
			if !ok {
				t.Fatal("test sender has no published application")
			}
			transport := gatewayTransport{gateway: gw, generation: selected.RouteGeneration, decision: selected.DecisionID}
			resp := testkit.Must(transport.RoundTrip(req))(t)
			t.Cleanup(func() { _ = resp.Body.Close() })
			if resp.StatusCode != status || got.Conn == nil || resp.TLS == nil {
				t.Fatalf("%s %s status=%d, want authenticated %d", method, path, resp.StatusCode, status)
			}
			return resp, got
		}

		start := dials.Load()
		stream, read := request(http.MethodGet, "/hold", 200)
		if stream.ProtoMajor != 2 || read.Reused {
			t.Fatal("first read did not open a private HTTP/2 session")
		}
		publish(sender, route)
		_, second := request(http.MethodGet, "/empty", 204)
		if !second.Reused || read.Conn != second.Conn || dials.Load()-start != 2 {
			t.Fatal("renewal must reuse the gateway and reselect the Service")
		}
		for i := 0; i < 2; i++ {
			post, observed := request(http.MethodPost, "/empty", 204)
			if post.ProtoMajor != 1 || observed.Reused || observed.Conn == read.Conn {
				t.Fatal("empty POST with an idempotency key reused a connection")
			}
		}

		next := route
		next.DecisionID = "decision-b"
		publish(receiver, next)
		_, denied := request(http.MethodGet, "/empty", 403)
		if denied.Conn != read.Conn || dials.Load()-start != 4 {
			t.Fatal("existing connection bypassed the receiver's current authorization")
		}
		publish(sender, next)
		if len(gw.reads) != 0 {
			t.Fatal("retired proof retained a read pool")
		}
		_, current := request(http.MethodGet, "/empty", 204)
		if current.Conn == read.Conn || current.Reused {
			t.Fatal("authorization change must retire the old pool")
		}
		close(finishStream)
		body := testkit.Must(io.ReadAll(stream.Body))(t)
		if string(body) != "first last" {
			t.Fatalf("pool retirement truncated an admitted stream: %q", body)
		}

		gw.readMu.Lock()
		for _, pool := range gw.reads {
			pool.until = time.Now().Add(-time.Minute)
		}
		gw.readMu.Unlock()
		_, fresh := request(http.MethodGet, "/empty", 204)
		if fresh.Conn == current.Conn || fresh.Reused || dials.Load()-start != 6 {
			t.Fatal("expired trust continued to serve new reads")
		}
	})

	t.Run("steady charge requires a live multiplexed Service read", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
		defer cancel()
		start := dials.Load()
		// Exercise the public Worker writer and both sides of the TLS pair.
		// Only the sender behind HAProxy can use the smaller steady charge.
		sender.flows.mu.Lock()
		sender.flows.streamBytes = eventBufferBytes
		sender.flows.mu.Unlock()
		req := testkit.Must(http.NewRequestWithContext(ctx, http.MethodGet, wsServer.URL+"/events", nil))(t)
		req.Host = host
		req.Header.Set("Accept", "text/event-stream")
		public := testkit.Must(wsServer.Client().Do(req))(t)
		defer public.Body.Close()
		if public.StatusCode != http.StatusOK || public.Header.Get("Content-Type") != "text/event-stream" {
			t.Fatalf("expected a live event stream, got %d %q", public.StatusCode, public.Header.Get("Content-Type"))
		}
		sender.flows.mu.Lock()
		reserved := sender.flows.activeBytes
		sender.flows.mu.Unlock()
		if reserved != (48<<10)+eventBufferBytes {
			t.Fatalf("expected one multiplexed Worker stream, got %d bytes", reserved)
		}
		close(finishPublic)
		if body := testkit.Must(io.ReadAll(public.Body))(t); string(body) != "first last" {
			t.Fatalf("public stream interrupted: %q", body)
		}
		if n := dials.Load() - start; n != 1 {
			t.Fatalf("expected one fresh Service dial, got %d", n)
		}
	})

	t.Run("independent publication on either peer keeps an unchanged Service routable", func(t *testing.T) {
		old := compileGatewayBinding(t, route, "previous")
		next := compileGatewayBinding(t, route, "next")
		for _, step := range []struct {
			first, second model.EdgeRouteBinding
			name          string
		}{
			{old, next, "receiver first"},
			{next, old, "sender first"},
		} {
			publish(sender, step.first)
			publish(receiver, step.second)
			start := calls.Load()
			req := httptest.NewRequest(http.MethodGet, "https://"+host+"/empty", nil)
			w := httptest.NewRecorder()
			sender.ProxyHandler().ServeHTTP(w, req)
			res := call(sender, "/stream?q=a%20b", strings.NewReader("part-two"))
			if w.Code != 204 || res.Code != 200 || calls.Load()-start != 2 {
				t.Errorf("%s: GET %d POST %d origin dispatches %d", step.name, w.Code, res.Code, calls.Load()-start)
			}
		}
	})

	t.Run("canceling a paired upload does not stall public requests", func(t *testing.T) {
		publish(sender, route)
		publish(receiver, route)
		ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
		defer cancel()
		public := func(path string) int {
			req := httptest.NewRequestWithContext(ctx, "GET", "https://"+host+path, nil)
			w := httptest.NewRecorder()
			receiver.ProxyHandler().ServeHTTP(w, req)
			return w.Code
		}
		wait := func(ch <-chan struct{}) {
			t.Helper()
			select {
			case <-ch:
			case <-ctx.Done():
				t.Fatal("timed out waiting for concurrent request")
			}
		}

		// One healthy public request is waiting for headers from this Service.
		held := make(chan struct{})
		go func() {
			defer close(held)
			if status := public("/pending"); status != 204 {
				t.Errorf("pending public request: HTTP %d", status)
			}
		}()
		defer func() { close(releasePending); <-held }()
		wait(pendingStarted)
		c := &receiver.flows
		c.mu.Lock()
		before := c.originReductions
		c.mu.Unlock()

		// Drop the peer mid-body, after the Service received the first byte.
		conn := testkit.Must(net.DialTimeout("tcp", wsServer.Listener.Addr().String(), time.Second))(t)
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(3 * time.Second))
		if _, err := fmt.Fprintf(conn, "POST /cancel-upload HTTP/1.1\r\nHost: %s\r\nContent-Length: %d\r\n\r\n%s", host, 256<<10, strings.Repeat("a", 64<<10)); err != nil {
			t.Fatal(err)
		}
		wait(uploadStarted)
		conn.Close()
		// The sender may return before the receiver has seen the disconnect.
		for {
			c.mu.Lock()
			active, reductions := c.active, c.originReductions
			c.mu.Unlock()
			if active == 1 {
				if reductions != before {
					t.Errorf("peer cancellation cut origin window: %d -> %d reductions", before, reductions)
				}
				break
			}
			select {
			case <-ctx.Done():
				t.Fatal("receiver did not release canceled request")
			case <-time.After(time.Millisecond):
			}
		}
		if status := public("/empty"); status != 204 {
			t.Errorf("fast public request after paired cancellation: HTTP %d", status)
		}
	})
}

func compileGatewayBinding(t *testing.T, route model.EdgeRouteBinding, snapshot string) model.EdgeRouteBinding {
	t.Helper()
	group := route.EdgeGroupID
	now := time.Now().UTC()
	state := testkit.Must(edgecontrol.OpenPersistentGroupStore(filepath.Join(t.TempDir(), "state")))(t)
	inventory := edgecontrol.GroupInventorySnapshot{
		Schema: edgecontrol.GroupInventorySchemaV1, GroupID: group, FaultDomainID: "domain-a", EdgePoolID: "pool-a",
		Sequence: 1, Generation: "membership", ObservedAt: now,
		ActiveEpoch: edgecontrol.GroupActiveEpoch{GroupID: group, FaultDomainID: "domain-a", EdgePoolID: "pool-a", Slot: "a", ReleaseEpoch: "epoch", FenceSequence: 1, MinHealthyInstances: 1},
	}
	for _, id := range []string{"worker-a", "worker-b"} {
		inventory.Instances = append(inventory.Instances, edgecontrol.GroupInstance{EdgeID: id, GroupID: group, FaultDomainID: "domain-a", EdgePoolID: "pool-a", Slot: "a", InstanceUID: id + "-instance", ReleaseEpoch: "epoch", EffectiveHealthy: true, NodeHealthy: true, NodeStatus: model.EdgeHealthHealthy})
	}
	if err := state.StoreGroupInventoryCAS(t.Context(), group, 0, inventory); err != nil {
		t.Fatal(err)
	}
	intent := model.EdgeRouteIntent{Generation: route.RouteGeneration, Hostname: route.Hostname, PathPrefix: route.PathPrefix, RouteKind: route.RouteKind,
		TenantID: route.TenantID, AppID: route.AppID, TargetGroupMode: model.EdgeRouteIntentGroupModeAllGroups, RoutePolicy: route.RoutePolicy,
		UpstreamKind: route.UpstreamKind, UpstreamScope: route.UpstreamScope, UpstreamURL: route.UpstreamURL, ServicePort: route.ServicePort,
		Upstreams: route.Upstreams, OriginStatus: route.Status,
		DeploymentGeneration: route.DeploymentGeneration, CacheNamespace: route.CacheNamespace}
	source := model.EdgeRouteIntentSnapshot{SchemaVersion: model.EdgeRouteIntentSchemaVersionV1, Generation: snapshot, GeneratedAt: now, Routes: []model.EdgeRouteIntent{intent}}
	compiler := edgecontrol.GroupShadowCompiler{Inventory: state, Ledger: state}
	batch, err := compiler.Reconcile(t.Context(), source, []string{group})
	if err != nil || batch.Succeeded != 1 {
		t.Fatalf("compile Service publication: %+v, %v", batch, err)
	}
	head, ok, err := state.Head(t.Context(), group)
	if err != nil || !ok || head.Bundle == nil || len(head.Bundle.Routes) != 1 {
		t.Fatalf("read Service publication: %v", err)
	}
	return head.Bundle.Routes[0]
}

func writeGatewayFixture(t *testing.T, root *x509.Certificate, c gatewayConfig, pair tls.Certificate) string {
	t.Helper()
	path := t.TempDir()
	key := testkit.Must(x509.MarshalPKCS8PrivateKey(pair.PrivateKey))(t)
	identity := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: pair.Certificate[0]})
	identity = append(identity, pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: key})...)
	for k, v := range map[string][]byte{"gateway.json": testkit.Must(json.Marshal(c))(t), "identity.pem": identity, "ca.pem": pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: root.Raw})} {
		if err := os.WriteFile(filepath.Join(path, k), v, 0400); err != nil {
			t.Fatal(err)
		}
	}
	return path
}
