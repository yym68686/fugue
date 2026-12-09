package appproxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/runtime"

	"fugue/internal/testkit"
	"github.com/gorilla/websocket"
)

func TestAppProxyDoesNotPrepareReplayBodyForHighRiskRequests(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		method string
		path   string
		accept string
		body   string
	}{
		{
			name:   "post with billable side effects",
			method: http.MethodPost,
			path:   "/api/jobs",
			body:   `{"model":"demo","input":"hello"}`,
		},
		{
			name:   "patch with externally visible side effects",
			method: http.MethodPatch,
			path:   "/api/media",
			body:   `{"model":"demo","prompt":"hello"}`,
		},
		{
			name:   "sse accept",
			method: http.MethodPut,
			path:   "/api/streaming",
			accept: "text/event-stream",
			body:   `{"stream":true}`,
		},
		{
			name:   "stream path",
			method: http.MethodPut,
			path:   "/events/stream",
			body:   `{"stream":true}`,
		},
		{
			name:   "large body",
			method: http.MethodPut,
			path:   "/api/resource",
			body:   strings.Repeat("x", defaultAppProxyReplayBodyLimit+1),
		},
	}

	for _, tt := range tests {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequest(tt.method, "http://app.example"+tt.path, strings.NewReader(tt.body))
			if tt.accept != "" {
				req.Header.Set("Accept", tt.accept)
			}
			if err := prepareAppProxyRequestForRetries(req); err != nil {
				t.Fatalf("prepare request for retries: %v", err)
			}
			testkit.Require(t, req.GetBody == nil, "expected request body to remain non-replayable")
		})
	}
}

type fakeServiceResolver struct {
	ips map[string][]net.IPAddr
}

type countingServiceResolver struct {
	fakeServiceResolver
	lookupCount map[string]int
}

type synchronizedLogBuffer struct {
	mu     sync.Mutex
	buffer bytes.Buffer
}

func (b *synchronizedLogBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.Write(p)
}

func (b *synchronizedLogBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buffer.String()
}

func (f fakeServiceResolver) LookupCNAME(context.Context, string) (string, error) {
	return "", nil
}

func (f fakeServiceResolver) LookupIPAddr(_ context.Context, host string) ([]net.IPAddr, error) {
	if addrs, ok := f.ips[host]; ok {
		return addrs, nil
	}
	return nil, &net.DNSError{IsNotFound: true}
}

func (f *countingServiceResolver) LookupCNAME(context.Context, string) (string, error) {
	return "", nil
}

func (f *countingServiceResolver) LookupIPAddr(ctx context.Context, host string) ([]net.IPAddr, error) {
	if f.lookupCount == nil {
		f.lookupCount = map[string]int{}
	}
	f.lookupCount[host]++
	return f.fakeServiceResolver.LookupIPAddr(ctx, host)
}

func TestServiceURLForAppPrefersIDScopedService(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Route: &model.AppRoute{
			ServicePort: 8080,
		},
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	host := "app-demo." + namespace + ".svc.cluster.local"
	resolver := fakeServiceResolver{
		ips: map[string][]net.IPAddr{
			host: {
				{IP: net.ParseIP("10.0.0.10")},
			},
		},
	}
	proxy := New(Dependencies{LookupIPAddr: resolver.LookupIPAddr})

	got := proxy.ServiceURL(context.Background(), app)
	want := "http://" + host + ":8080"
	testkit.Requiref(t, got == want, "expected service url %q, got %q", want, got)
}

func TestServiceURLForAppFallsBackToLegacyServiceDuringMigration(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Route: &model.AppRoute{
			ServicePort: 8080,
		},
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	legacyHost := "demo." + namespace + ".svc.cluster.local"
	resolver := fakeServiceResolver{
		ips: map[string][]net.IPAddr{
			legacyHost: {
				{IP: net.ParseIP("10.0.0.20")},
			},
		},
	}
	proxy := New(Dependencies{LookupIPAddr: resolver.LookupIPAddr})

	got := proxy.ServiceURL(context.Background(), app)
	want := "http://" + legacyHost + ":8080"
	testkit.Requiref(t, got == want, "expected legacy service url %q, got %q", want, got)
}

func TestServiceURLForAppCachesResolvedServiceHost(t *testing.T) {
	t.Parallel()

	app := model.App{
		ID:       "app_demo",
		TenantID: "tenant_demo",
		Name:     "demo",
		Route: &model.AppRoute{
			ServicePort: 8080,
		},
	}
	namespace := runtime.NamespaceForTenant(app.TenantID)
	host := "app-demo." + namespace + ".svc.cluster.local"
	resolver := &countingServiceResolver{
		fakeServiceResolver: fakeServiceResolver{
			ips: map[string][]net.IPAddr{
				host: {
					{IP: net.ParseIP("10.0.0.10")},
				},
			},
		},
	}
	proxy := New(Dependencies{LookupIPAddr: resolver.LookupIPAddr})

	first := proxy.ServiceURL(context.Background(), app)
	second := proxy.ServiceURL(context.Background(), app)
	want := "http://" + host + ":8080"
	testkit.Requiref(t, !(first != want || second != want), "expected cached service url %q, got first=%q second=%q", want, first, second)
	if got := resolver.lookupCount[host]; got != 1 {
		t.Fatalf("expected one DNS lookup for %q, got %d", host, got)
	}
}

func TestDefaultAppProxyTransportKeepsConnectionsReusable(t *testing.T) {
	t.Parallel()

	remoteAddrs := make([]string, 0, 2)
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		remoteAddrs = append(remoteAddrs, r.RemoteAddr)
		_, _ = io.WriteString(w, "ok")
	}))
	defer backend.Close()

	transport := newDefaultAppProxyTransport()
	for index := 0; index < 2; index++ {
		req, err := http.NewRequest(http.MethodGet, backend.URL, nil)
		testkit.NoErrf(t, err, "build request %d: %v", index+1, err)
		resp, err := transport.RoundTrip(req)
		testkit.NoErrf(t, err, "round trip %d: %v", index+1, err)
		body, readErr := io.ReadAll(resp.Body)
		closeErr := resp.Body.Close()
		if readErr != nil || closeErr != nil || string(body) != "ok" {
			t.Fatalf("unexpected response %d body=%q read_err=%v close_err=%v", index+1, string(body), readErr, closeErr)
		}
	}

	if len(remoteAddrs) != 2 {
		t.Fatalf("expected two backend requests, got %d", len(remoteAddrs))
	}
	if remoteAddrs[0] != remoteAddrs[1] {
		t.Fatalf("expected app proxy connection reuse, got %q then %q", remoteAddrs[0], remoteAddrs[1])
	}

	retrying, ok := transport.(appProxyRetryTransport)
	testkit.Requiref(t, ok, "expected app proxy retry transport, got %T", transport)
	base, ok := retrying.base.(*http.Transport)
	if !ok {
		t.Fatalf("expected HTTP transport base, got %T", retrying.base)
	}
	testkit.Require(t, !base.DisableKeepAlives, "expected app proxy keep-alives to be enabled")
	testkit.Requiref(t, !(base.MaxIdleConns != defaultAppProxyMaxIdleConns || base.MaxIdleConnsPerHost != defaultAppProxyMaxIdlePerHost), "unexpected app proxy idle pool limits total=%d per_host=%d", base.MaxIdleConns, base.MaxIdleConnsPerHost)
}

func TestRootedAppProxyKubernetesServiceDialAddress(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"app-demo.fg-tenant-demo.svc.cluster.local:8080":  "app-demo.fg-tenant-demo.svc.cluster.local.:8080",
		"APP-DEMO.FG-TENANT-DEMO.SVC.CLUSTER.LOCAL:8080":  "APP-DEMO.FG-TENANT-DEMO.SVC.CLUSTER.LOCAL.:8080",
		"app-demo.fg-tenant-demo.svc.cluster.local.:8080": "app-demo.fg-tenant-demo.svc.cluster.local.:8080",
		"api.example.com:443":                             "api.example.com:443",
		"app.svc.cluster.local.example.com:8080":          "app.svc.cluster.local.example.com:8080",
		"10.42.5.243:8000":                                "10.42.5.243:8000",
		"[fd00::1]:8000":                                  "[fd00::1]:8000",
		"app-demo.fg-tenant-demo.svc.cluster.local":       "app-demo.fg-tenant-demo.svc.cluster.local",
	}
	for address, want := range tests {
		address, want := address, want
		t.Run(address, func(t *testing.T) {
			t.Parallel()
			if got := rootedAppProxyKubernetesServiceDialAddress(address); got != want {
				t.Fatalf("expected rooted dial address %q, got %q", want, got)
			}
		})
	}
}

func TestRootedAppProxyKubernetesServiceDialContextChangesOnlyDialAddress(t *testing.T) {
	t.Parallel()

	const originalAddress = "app-demo.fg-tenant-demo.svc.cluster.local:8080"
	const rootedAddress = "app-demo.fg-tenant-demo.svc.cluster.local.:8080"
	sentinel := errors.New("dial stopped")
	var gotNetwork string
	var gotAddress string
	dial := rootedAppProxyKubernetesServiceDialContext(func(_ context.Context, network, address string) (net.Conn, error) {
		gotNetwork = network
		gotAddress = address
		return nil, sentinel
	})

	if _, err := dial(context.Background(), "tcp", originalAddress); !errors.Is(err, sentinel) {
		t.Fatalf("expected wrapped dial error, got %v", err)
	}
	testkit.Requiref(t, !(gotNetwork != "tcp" || gotAddress != rootedAddress), "unexpected dial call network=%q address=%q", gotNetwork, gotAddress)
}

func TestAppProxyForwardsInboundTraceHeaders(t *testing.T) {
	t.Parallel()

	target, err := url.Parse("http://app-demo.tenant-demo.svc.cluster.local:8080")
	testkit.NoErrf(t, err, "parse target: %v", err)
	const traceID = "4bf92f3577b34da6a3ce929d0e0e4736"
	const traceparent = "00-" + traceID + "-00f067aa0ba902b7-01"
	const requestID = "req_123"
	const edgeRequestID = "edge_123"

	var forwarded http.Header
	proxy := New(Dependencies{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		forwarded = req.Header.Clone()
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Header:        make(http.Header),
			Body:          io.NopCloser(strings.NewReader("ok")),
			ContentLength: 2,
			Request:       req,
		}, nil
	})})
	observed := appProxyObservation{}
	reverseProxy := proxy.newAppReverseProxy("demo.example.com", target, model.App{ID: "app_demo"}, &observed)
	req := httptest.NewRequest(http.MethodGet, "http://demo.example.com/api/resource", nil)
	req.Header.Set("traceparent", traceparent)
	req.Header.Set(appProxyTraceIDHeader, traceID)
	req.Header.Set("X-Request-Id", requestID)
	req.Header.Set(appProxyEdgeRequestIDHeader, edgeRequestID)

	recorder := httptest.NewRecorder()
	reverseProxy.ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}
	if forwarded.Get("traceparent") != traceparent {
		t.Fatalf("expected traceparent to be preserved, got %q", forwarded.Get("traceparent"))
	}
	if forwarded.Get(appProxyTraceIDHeader) != traceID {
		t.Fatalf("expected trace id %q, got %q", traceID, forwarded.Get(appProxyTraceIDHeader))
	}
	if forwarded.Get("X-Request-Id") != requestID {
		t.Fatalf("expected request id %q, got %q", requestID, forwarded.Get("X-Request-Id"))
	}
	if forwarded.Get(appProxyEdgeRequestIDHeader) != edgeRequestID {
		t.Fatalf("expected edge request id %q, got %q", edgeRequestID, forwarded.Get(appProxyEdgeRequestIDHeader))
	}
	testkit.Requiref(t, !(observed.TraceID != traceID || observed.RequestID != requestID || observed.EdgeReqID != edgeRequestID), "expected observation ids to match forwarded headers, got %+v", observed)
}

func TestAppProxyGeneratesTraceHeadersWhenMissing(t *testing.T) {
	t.Parallel()

	target, err := url.Parse("http://app-demo.tenant-demo.svc.cluster.local:8080")
	testkit.NoErrf(t, err, "parse target: %v", err)
	var forwarded http.Header
	proxy := New(Dependencies{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		forwarded = req.Header.Clone()
		return &http.Response{
			StatusCode:    http.StatusOK,
			Status:        "200 OK",
			Header:        make(http.Header),
			Body:          io.NopCloser(strings.NewReader("ok")),
			ContentLength: 2,
			Request:       req,
		}, nil
	})})
	observed := appProxyObservation{}
	reverseProxy := proxy.newAppReverseProxy("demo.example.com", target, model.App{ID: "app_demo"}, &observed)

	recorder := httptest.NewRecorder()
	reverseProxy.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://demo.example.com/api/resource", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}
	traceID := forwarded.Get(appProxyTraceIDHeader)
	testkit.Requiref(t, len(traceID) == 32, "expected generated 32-character trace id, got %q", traceID)
	if !strings.Contains(forwarded.Get("traceparent"), traceID) {
		t.Fatalf("expected generated traceparent to contain trace id %q, got %q", traceID, forwarded.Get("traceparent"))
	}
	testkit.Require(t, forwarded.Get("X-Request-Id") != "", "expected generated request id")
	testkit.Requiref(t, !(observed.TraceID != traceID || observed.RequestID != forwarded.Get("X-Request-Id")), "expected observation ids to match generated headers, got observed=%+v headers=%+v", observed, forwarded)
}

func TestAppProxyProxiesWebsocketUpgrades(t *testing.T) {
	t.Parallel()

	app := proxyTestApp()
	backendErrors := make(chan error, 1)
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ws" {
			http.NotFound(w, r)
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			backendErrors <- err
			return
		}
		defer conn.Close()
		if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
			backendErrors <- err
			return
		}
		messageType, payload, err := conn.ReadMessage()
		if err != nil {
			backendErrors <- err
			return
		}
		if string(payload) != "ping" {
			backendErrors <- errors.New("unexpected websocket payload: " + string(payload))
			return
		}
		if err := conn.WriteMessage(messageType, []byte("pong")); err != nil {
			backendErrors <- err
			return
		}
		backendErrors <- nil
	}))
	defer backend.Close()

	backendURL, err := url.Parse(backend.URL)
	testkit.NoErrf(t, err, "parse backend url: %v", err)
	proxy := newTestProxy(app, &http.Transport{
		Proxy:             nil,
		ForceAttemptHTTP2: false,
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, backendURL.Host)
		},
	}, nil)

	public := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !proxy.Handle(w, r) {
			http.NotFound(w, r)
		}
	}))
	defer public.Close()

	clientURL, err := url.Parse(public.URL)
	testkit.NoErrf(t, err, "parse public url: %v", err)
	dialer := websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, clientURL.Host)
		},
	}

	conn, resp, err := dialer.Dial("ws://"+app.Route.Hostname+"/ws", nil)
	if err != nil {
		responseBody := ""
		if resp != nil && resp.Body != nil {
			bodyBytes, _ := io.ReadAll(resp.Body)
			responseBody = string(bodyBytes)
			resp.Body.Close()
		}
		t.Fatalf("dial proxied websocket: %v body=%s", err, responseBody)
	}
	defer conn.Close()

	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set client read deadline: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
		t.Fatalf("write proxied websocket message: %v", err)
	}
	_, payload, err := conn.ReadMessage()
	testkit.NoErrf(t, err, "read proxied websocket response: %v", err)
	if string(payload) != "pong" {
		t.Fatalf("expected proxied websocket payload %q, got %q", "pong", string(payload))
	}
	if err := <-backendErrors; err != nil {
		t.Fatalf("backend websocket validation failed: %v", err)
	}
}

func TestAppProxyLogsUpstreamProxyErrors(t *testing.T) {
	t.Parallel()

	app := proxyTestApp()
	var logBuffer synchronizedLogBuffer
	logger := log.New(&logBuffer, "", 0)
	proxy := newTestProxy(app, roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("dial upstream exploded")
	}), logger)

	req := httptest.NewRequest(http.MethodGet, "http://"+app.Route.Hostname+"/healthz", nil)
	req.Host = app.Route.Hostname
	recorder := httptest.NewRecorder()
	testkit.Require(t, proxy.Handle(recorder, req), "proxy did not handle known route")

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusBadGateway, recorder.Code, recorder.Body.String())
	}
	logged := logBuffer.String()
	testkit.Requiref(t, strings.Contains(logged, "app proxy failed"), "expected proxy failure log entry, got %q", logged)
	testkit.Requiref(t, strings.Contains(logged, "dial upstream exploded"), "expected proxy error to be logged, got %q", logged)
	testkit.Requiref(t, strings.Contains(logged, "route_a_app_proxy_request"), "expected Route A observation log entry, got %q", logged)
	testkit.Requiref(t, !(!strings.Contains(logged, "status=502") || !strings.Contains(logged, "upstream_error=true")), "expected observed 502 upstream error, got %q", logged)
}

func TestAppProxyRetriesTransientUpstreamErrorsWithReplayableBody(t *testing.T) {
	t.Parallel()

	app := proxyTestApp()

	const requestBody = `{"model":"demo","input":"hello"}`
	attempts := 0
	proxy := newTestProxy(app, appProxyRetryTransport{
		base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			attempts++
			body, err := io.ReadAll(req.Body)
			testkit.NoErrf(t, err, "read attempt body: %v", err)
			if got := string(body); got != requestBody {
				t.Fatalf("attempt %d body = %q, want %q", attempts, got, requestBody)
			}
			if attempts == 1 {
				return nil, errors.New("read tcp 10.42.0.1:1234->10.43.0.2:8000: read: connection reset by peer")
			}
			return &http.Response{
				StatusCode:    http.StatusOK,
				Status:        "200 OK",
				Header:        make(http.Header),
				Body:          io.NopCloser(strings.NewReader("ok")),
				ContentLength: 2,
				Request:       req,
			}, nil
		}),
		maxAttempts: 2,
	}, nil)

	req := httptest.NewRequest(http.MethodPut, "http://"+app.Route.Hostname+"/api/resource", strings.NewReader(requestBody))
	req.Host = app.Route.Hostname
	recorder := httptest.NewRecorder()
	testkit.Require(t, proxy.Handle(recorder, req), "proxy did not handle known route")

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected retry to recover with status %d, got %d body=%s", http.StatusOK, recorder.Code, recorder.Body.String())
	}
	testkit.Requiref(t, attempts == 2, "expected two upstream attempts, got %d", attempts)
	if got := recorder.Body.String(); got != "ok" {
		t.Fatalf("expected proxied response body %q, got %q", "ok", got)
	}
}

func TestAppProxyDoesNotRetryNonIdempotentRequestBody(t *testing.T) {
	t.Parallel()

	app := proxyTestApp()

	attempts := 0
	proxy := newTestProxy(app, appProxyRetryTransport{
		base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			attempts++
			if _, err := io.ReadAll(req.Body); err != nil {
				t.Fatalf("read attempt body: %v", err)
			}
			return nil, errors.New("read tcp 10.42.0.1:1234->10.43.0.2:8000: read: connection reset by peer")
		}),
		maxAttempts: 3,
	}, nil)

	req := httptest.NewRequest(http.MethodPost, "http://"+app.Route.Hostname+"/api/jobs", strings.NewReader(`{"input":"hello"}`))
	req.Host = app.Route.Hostname
	recorder := httptest.NewRecorder()
	testkit.Require(t, proxy.Handle(recorder, req), "proxy did not handle known route")

	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("expected status %d, got %d body=%s", http.StatusBadGateway, recorder.Code, recorder.Body.String())
	}
	testkit.Requiref(t, attempts == 1, "expected non-idempotent request to be attempted once, got %d attempts", attempts)
}

func TestAppProxyRetryTransportDoesNotRetryNonReplayableBody(t *testing.T) {
	t.Parallel()

	attempts := 0
	transport := appProxyRetryTransport{
		base: roundTripFunc(func(req *http.Request) (*http.Response, error) {
			attempts++
			if _, err := io.ReadAll(req.Body); err != nil {
				t.Fatalf("read attempt body: %v", err)
			}
			return nil, errors.New("EOF")
		}),
		maxAttempts: 3,
	}
	req := httptest.NewRequest(http.MethodPost, "http://app.example/api/jobs", io.NopCloser(strings.NewReader("payload")))
	req.GetBody = nil

	_, err := transport.RoundTrip(req)
	testkit.Require(t, err != nil, "expected transient upstream error")
	testkit.Requiref(t, attempts == 1, "expected non-replayable body to be attempted once, got %d attempts", attempts)
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func proxyTestApp() model.App {
	return model.App{ID: "app_demo", TenantID: "tenant_demo", Name: "demo", Route: &model.AppRoute{Hostname: "demo.apps.example.com", ServicePort: 8080}}
}

func newTestProxy(app model.App, transport http.RoundTripper, logger *log.Logger) *Proxy {
	return New(Dependencies{
		LookupRoute:   func(string, string) (model.App, error) { return app, nil },
		OverlayStatus: func(app model.App) model.App { return app },
		RouteStatus:   func(model.App, string) string { return model.EdgeRouteStatusActive },
		Transport:     transport,
		Log:           logger,
	})
}

func TestRouteCacheKeysByHostAndPath(t *testing.T) {
	const host = "demo.apps.example.com"
	port := 8080
	lookups := 0
	proxy := New(Dependencies{LookupRoute: func(host, path string) (model.App, error) {
		lookups++
		return model.App{Route: &model.AppRoute{Hostname: host, PathPrefix: path, ServicePort: port}}, nil
	}})
	check := func(path string, wantPort, wantLookups int) {
		t.Helper()
		app, err := proxy.loadAppByRouteCached(host, path)
		if err != nil || app.Route == nil || app.Route.ServicePort != wantPort || lookups != wantLookups {
			t.Fatalf("path %s got %+v, %v with %d lookups, want port %d with %d lookups", path, app.Route, err, lookups, wantPort, wantLookups)
		}
	}
	check("/first", 8080, 1)
	port = 9090
	check("/first", 8080, 1)
	check("/second", 9090, 2)
	proxy.routes.Clear(host + "\x00/first")
	check("/first", 9090, 3)
}
