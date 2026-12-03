package edge

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/localwal"
	"fugue/internal/model"
	"fugue/internal/tcpdiag"

	"github.com/gorilla/websocket"
)

const (
	testEdgeRouteDigestA = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testEdgeRouteDigestB = "sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	testCacheEdgeGroupID = "edge-group-country-hk"
	testCacheKeyID       = "test-edge-control-key-v1"
	testCacheKey         = "0123456789abcdef0123456789abcdef"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// NewService is a test-only constructor for unit fixtures that do not execute
// the production route synchronization path. Production workers must provide
// an explicit Edge Control route bundle source.
func NewService(cfg config.EdgeConfig, logger *log.Logger) *Service {
	return newServiceWithEdgeSources(cfg, RouteBundleSourceConfig{}, InventoryProducerConfig{}, false, logger)
}

func newTestEdgeControlRouteSource(t *testing.T, serverURL, groupID string) RouteBundleSourceConfig {
	t.Helper()
	root := t.TempDir()
	tokenFile := filepath.Join(root, "reader-token")
	const token = "test-edge-control-reader-token-0123456789"
	if err := os.WriteFile(tokenFile, []byte(token+"\n"), 0o600); err != nil {
		t.Fatalf("write route reader token: %v", err)
	}
	keyringFile := filepath.Join(root, "verifier-keyring.json")
	writeEdgeVerifierKeyring(t, keyringFile, groupID, "test-edge-control-key-v1", []byte("0123456789abcdef0123456789abcdef"))
	return RouteBundleSourceConfig{
		URL:                 serverURL + edgeControlBundlePath,
		TokenFile:           tokenFile,
		VerifierKeyringFile: keyringFile,
	}
}

func writeTestEdgeControlBundle(w http.ResponseWriter, bundle model.EdgeRouteBundle, groupID string, sequence uint64) {
	w.Header().Set("ETag", strconv.Quote(bundle.Version))
	w.Header().Set(edgeControlGroupHeader, groupID)
	w.Header().Set(edgeControlGenerationHeader, bundle.Generation)
	w.Header().Set(edgeControlPublicationHeader, strconv.FormatUint(sequence, 10))
	w.Header().Set(edgeControlRecoveryEpochHeader, "0")
	if err := json.NewEncoder(w).Encode(bundle); err != nil {
		panic(err)
	}
}

func isolateParallelTestHTTPClient(t *testing.T, service *Service, server *httptest.Server) {
	t.Helper()

	client := server.Client()
	if client.Transport == nil || client.Transport == http.DefaultTransport {
		t.Fatal("httptest server did not provide an isolated HTTP transport")
	}
	client.Timeout = service.HTTPClient.Timeout
	service.HTTPClient = client
}

type shortReadReader struct {
	data []byte
	err  error
	done bool
}

func (r *shortReadReader) Read(data []byte) (int, error) {
	if r.done {
		return 0, io.EOF
	}
	r.done = true
	n := copy(data, r.data)
	return n, r.err
}

func TestEdgeProxyObservationRequestFactFieldsAreRedactedAndRouted(t *testing.T) {
	t.Parallel()
	observed := edgeProxyObservation{
		ReceivedAt:           time.Date(2026, 6, 6, 1, 2, 3, 0, time.UTC),
		Host:                 "demo.fugue.pro",
		Method:               http.MethodPost,
		Path:                 "/v1/chat?...",
		TraceID:              "4bf92f3577b34da6a3ce929d0e0e4736",
		RequestID:            "req_123",
		StatusCode:           http.StatusServiceUnavailable,
		Duration:             1500 * time.Millisecond,
		TTFB:                 200 * time.Millisecond,
		Upstream:             1200 * time.Millisecond,
		OriginDNS:            3 * time.Millisecond,
		OriginConnect:        9 * time.Millisecond,
		OriginGotConn:        true,
		OriginRemoteAddr:     "10.42.5.112:8000",
		OriginLocalAddr:      "10.42.1.10:45678",
		OriginWroteHeaders:   true,
		OriginWroteRequest:   true,
		OriginRequestWrite:   20 * time.Millisecond,
		OriginTTFB:           200 * time.Millisecond,
		OriginTotal:          1200 * time.Millisecond,
		RequestBytes:         123,
		RequestBodyReadBytes: 100,
		RequestBodyReadError: "unexpected EOF",
		RequestBodyBuffered:  true,
		RequestBodyBuffer:    90 * time.Millisecond,
		BodyReadBlock:        70 * time.Millisecond,
		FileWrite:            2 * time.Millisecond,
		FirstBodyByte:        10 * time.Millisecond,
		LastBodyByte:         80 * time.Millisecond,
		MaxReadGap:           40 * time.Millisecond,
		ReadCalls:            4,
		AvgBPS:               1024,
		MinWindowBPS:         128,
		EdgeRequestID:        "edge_req_123",
		Protocol:             "HTTP/1.1",
		ClientIP:             "203.0.113.10",
		ClientRemoteAddr:     "203.0.113.10:45678",
		ResponseBytes:        456,
		Streaming:            true,
		CacheStatus:          edgeCacheStatusBypass,
		Upload:               true,
		Route: model.EdgeRouteBinding{
			Hostname:             "demo.fugue.pro",
			PathPrefix:           "/v1",
			RouteKind:            model.EdgeRouteKindPlatform,
			AppID:                "app_123",
			TenantID:             "tenant_123",
			RuntimeID:            "runtime_123",
			EdgeGroupID:          "edge-group-us",
			RuntimeEdgeGroupID:   "edge-group-us",
			RouteGeneration:      "routegen_123",
			DecisionID:           "decision_123",
			StatusReason:         "runtime invariant violation: image_missing",
			DeploymentGeneration: "deploygen_123",
			UpstreamScope:        "cluster_service",
		},
		BundleVersion: "routegen_bundle_123",
	}

	fields := edgeProxyObservationRequestFactFields(observed, config.EdgeConfig{EdgeID: "edge_123"}, "lkg_123")
	if fields["event_type"] != "request_fact" || fields["app_id"] != "app_123" || fields["status_class"] != "5xx" {
		t.Fatalf("unexpected request fact fields: %+v", fields)
	}
	if fields["path_template"] != "/v1" || fields["trace_id"] == "" || fields["request_id"] != "req_123" {
		t.Fatalf("missing route or trace fields: %+v", fields)
	}
	if fields["lkg_generation"] != "lkg_123" {
		t.Fatalf("missing LKG generation: %+v", fields)
	}
	if fields["decision_id"] != "decision_123" || fields["bundle_version"] != "routegen_bundle_123" || fields["status_reason"] != "runtime invariant violation: image_missing" {
		t.Fatalf("missing route decision binding: %+v", fields)
	}
	if fields["route_generation"] != "routegen_123" || fields["correlation_key"] != `["decision_123","routegen_bundle_123","routegen_123"]` {
		t.Fatalf("missing canonical route decision correlation key: %+v", fields)
	}
	summary := fmt.Sprint(fields["summary_json"])
	if strings.Contains(summary, "token=") || strings.Contains(summary, "Authorization") || strings.Contains(summary, "upstream_url") {
		t.Fatalf("summary leaked sensitive data: %s", summary)
	}
	if !strings.Contains(summary, `"path":"/v1/chat?..."`) || !strings.Contains(summary, `"upload":true`) {
		t.Fatalf("summary missing expected safe details: %s", summary)
	}
	if !strings.Contains(summary, `"origin_wrote_request":true`) || !strings.Contains(summary, `"origin_response_wait_ms":180`) || !strings.Contains(summary, `"origin_remote_addr":"10.42.5.112:8000"`) {
		t.Fatalf("summary missing origin phase details: %s", summary)
	}
	if !strings.Contains(summary, `"route_generation":"routegen_123"`) ||
		!strings.Contains(summary, `"decision_id":"decision_123"`) ||
		!strings.Contains(summary, `"bundle_version":"routegen_bundle_123"`) ||
		!strings.Contains(summary, `"correlation_key":"[\"decision_123\",\"routegen_bundle_123\",\"routegen_123\"]"`) ||
		!strings.Contains(summary, `"status_reason":"runtime invariant violation: image_missing"`) ||
		!strings.Contains(summary, `"lkg_generation":"lkg_123"`) ||
		!strings.Contains(summary, `"origin_resolution_mode":"cluster_service"`) {
		t.Fatalf("summary missing route/LKG observability details: %s", summary)
	}
	if !strings.Contains(summary, `"edge_request_id":"edge_req_123"`) ||
		!strings.Contains(summary, `"request_body_read_bytes":100`) ||
		!strings.Contains(summary, `"request_body_missing_bytes":23`) ||
		!strings.Contains(summary, `"request_body_complete":false`) ||
		!strings.Contains(summary, `"request_body_read_error":"unexpected EOF"`) ||
		!strings.Contains(summary, `"body_read_block_ms":70`) ||
		!strings.Contains(summary, `"file_write_ms":2`) ||
		!strings.Contains(summary, `"first_body_byte_ms":10`) ||
		!strings.Contains(summary, `"last_body_byte_ms":80`) ||
		!strings.Contains(summary, `"max_read_gap_ms":40`) ||
		!strings.Contains(summary, `"read_calls":4`) ||
		!strings.Contains(summary, `"avg_bps":1024`) ||
		!strings.Contains(summary, `"min_window_bps":128`) {
		t.Fatalf("summary missing request body observability details: %s", summary)
	}
}

func TestEdgeProxyObservationBackfillsRequestIDFromOriginResponse(t *testing.T) {
	t.Parallel()

	target, err := url.Parse("http://origin.internal")
	if err != nil {
		t.Fatalf("parse target: %v", err)
	}
	service := NewService(config.EdgeConfig{}, log.New(ioDiscard{}, "", 0))
	service.proxyBase = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"X-Request-Id": []string{"origin_req_123"},
			},
			Body:    io.NopCloser(strings.NewReader("ok")),
			Request: req,
		}, nil
	})
	observed := edgeProxyObservation{}
	proxy := service.newEdgeReverseProxy("demo.fugue.pro", target, model.EdgeRouteBinding{}, &observed, false, nil)

	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/v1", nil))

	if observed.RequestID != "origin_req_123" {
		t.Fatalf("expected origin response request id to be backfilled, got %q", observed.RequestID)
	}
}

func TestEdgeProxyObservationKeepsInboundRequestID(t *testing.T) {
	t.Parallel()

	target, err := url.Parse("http://origin.internal")
	if err != nil {
		t.Fatalf("parse target: %v", err)
	}
	service := NewService(config.EdgeConfig{}, log.New(ioDiscard{}, "", 0))
	service.proxyBase = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"X-Request-Id": []string{"origin_req_123"},
			},
			Body:    io.NopCloser(strings.NewReader("ok")),
			Request: req,
		}, nil
	})
	observed := edgeProxyObservation{RequestID: "inbound_req_456"}
	proxy := service.newEdgeReverseProxy("demo.fugue.pro", target, model.EdgeRouteBinding{}, &observed, false, nil)

	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/v1", nil))

	if observed.RequestID != "inbound_req_456" {
		t.Fatalf("expected inbound request id to be preserved, got %q", observed.RequestID)
	}
}

func TestProxyHandlerEmitsAndForwardsEdgeRequestID(t *testing.T) {
	t.Parallel()

	var originEdgeRequestID string
	var originTraceID string
	var originTraceparent string
	var originClientRemoteAddr string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originEdgeRequestID = r.Header.Get(edgeRequestIDHeader)
		originTraceID = r.Header.Get(edgeTraceIDHeader)
		originTraceparent = r.Header.Get("traceparent")
		originClientRemoteAddr = r.Header.Get(edgeClientRemoteAddrHeader)
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_edge_request_id")
	bundle.Routes[0].UpstreamURL = backend.URL
	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_edge_request_id"`, now, false)

	req := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/upload", strings.NewReader("payload"))
	req.Header.Set("X-Forwarded-For", "198.51.100.7")
	req.Header.Set(edgeClientRemoteAddrHeader, "198.51.100.7:45678")
	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, req)

	edgeRequestID := recorder.Header().Get(edgeRequestIDHeader)
	if edgeRequestID == "" {
		t.Fatalf("expected edge request id response header")
	}
	if originEdgeRequestID != edgeRequestID {
		t.Fatalf("expected origin edge request id %q, got %q", edgeRequestID, originEdgeRequestID)
	}
	traceID := recorder.Header().Get(edgeTraceIDHeader)
	if len(traceID) != 32 {
		t.Fatalf("expected generated trace id response header, got %q", traceID)
	}
	if originTraceID != traceID {
		t.Fatalf("expected origin trace id %q, got %q", traceID, originTraceID)
	}
	if !strings.Contains(originTraceparent, traceID) {
		t.Fatalf("expected traceparent to contain trace id %q, got %q", traceID, originTraceparent)
	}
	if originClientRemoteAddr != "" {
		t.Fatalf("expected internal client remote addr header not to reach origin, got %q", originClientRemoteAddr)
	}
}

func TestCandidateProxyResponseAttestsExactLoadedPublicationEvenWhenRouteIsMissing(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{}, log.New(ioDiscard{}, "", 0))
	service.mu.Lock()
	service.routePublication = routePublicationMetadata{
		Source: edgeControlRouteSourceV1, GroupID: "edge-group-pool-a", Generation: "candidate-1",
		PublicationSequence: 9, Candidate: true, CandidateRecord: testEdgeRouteDigestA,
		ReleaseRecord: testEdgeRouteDigestB, WorkerSlot: model.EdgeSlotB,
	}
	service.bundle = &model.EdgeRouteBundle{Version: "candidate-missing-route", EdgeGroupID: "edge-group-pool-a"}
	service.mu.Unlock()

	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "https://canary.fugue.pro/route-canary", nil))
	if recorder.Code != http.StatusNotFound {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	if got := recorder.Header().Get(edgeControlCandidateRecordHeader); got != testEdgeRouteDigestA {
		t.Fatalf("candidate record header=%q", got)
	}
	if got := recorder.Header().Get(edgeControlReleaseRecordHeader); got != testEdgeRouteDigestB {
		t.Fatalf("release record header=%q", got)
	}
	if got := recorder.Header().Get(edgeControlCandidateSlotHeader); got != model.EdgeSlotB {
		t.Fatalf("candidate slot header=%q", got)
	}
}

func TestPromotedCurrentProxyResponseRetainsCandidateAttestation(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{}, log.New(ioDiscard{}, "", 0))
	service.mu.Lock()
	service.routePublication = routePublicationMetadata{
		Source: edgeControlRouteSourceV1, GroupID: "edge-group-pool-a", Generation: "current-1",
		PublicationSequence: 8, CandidateRecord: testEdgeRouteDigestA, ReleaseRecord: testEdgeRouteDigestB, WorkerSlot: model.EdgeSlotA,
	}
	service.bundle = &model.EdgeRouteBundle{Version: "current-route", EdgeGroupID: "edge-group-pool-a"}
	service.mu.Unlock()

	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "https://canary.fugue.pro/route-canary", nil))
	for header, expected := range map[string]string{
		edgeControlCandidateRecordHeader: testEdgeRouteDigestA,
		edgeControlReleaseRecordHeader:   testEdgeRouteDigestB,
		edgeControlCandidateSlotHeader:   model.EdgeSlotA,
	} {
		if value := recorder.Header().Get(header); value != expected {
			t.Fatalf("current response %s=%q, want %q", header, value, expected)
		}
	}
}

func TestProxyHandlerBuffersJSONSSERequestBodyBeforeOrigin(t *testing.T) {
	t.Parallel()

	var originBody string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read origin body: %v", err)
			return
		}
		originBody = string(body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_buffer_body")
	bundle.Routes[0].UpstreamURL = backend.URL
	service := NewService(config.EdgeConfig{
		APIURL:                         "https://api.example.invalid",
		EdgeToken:                      "edge-secret",
		RequestBodyBufferPath:          t.TempDir(),
		RequestBodyBufferMaxBytes:      1024,
		RequestBodyBufferTotalMaxBytes: 1024,
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_buffer_body"`, time.Now().UTC(), false)

	req := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/v1/tasks", strings.NewReader(`{"prompt":"hello"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d body=%q", recorder.Code, recorder.Body.String())
	}
	if originBody != `{"prompt":"hello"}` {
		t.Fatalf("unexpected origin body %q", originBody)
	}
	if used := service.edgeRequestBodyBufferManager().usedBytes(); used != 0 {
		t.Fatalf("expected buffer reservation to be released, used=%d", used)
	}
	if active := service.edgeRequestBodyBufferManager().activeRequests(); active != 0 {
		t.Fatalf("expected no active buffer reservations, active=%d", active)
	}
	metrics := httptest.NewRecorder()
	service.handleMetrics(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	for _, want := range []string{
		"fugue_edge_request_body_read_seconds_count",
		"fugue_edge_request_body_file_write_seconds_count",
		"fugue_edge_request_body_throughput_bps_count",
	} {
		if !strings.Contains(metrics.Body.String(), want) {
			t.Fatalf("expected metrics to include %q, got:\n%s", want, metrics.Body.String())
		}
	}
}

func TestRequestBodyBuffersEndpointReportsActiveReads(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{EdgeID: "edge_123"}, log.New(ioDiscard{}, "", 0))
	started := time.Now().Add(-2 * time.Second)
	observed := edgeProxyObservation{
		Host:             "demo.fugue.pro",
		Method:           http.MethodPost,
		Path:             "/v1/tasks",
		TraceID:          "4bf92f3577b34da6a3ce929d0e0e4736",
		RequestID:        "req_123",
		EdgeRequestID:    "edge_req_123",
		ClientRemoteAddr: "203.0.113.10:45678",
		EdgeProxyTCPInfo: tcpdiag.Snapshot{Available: true, RTTUsec: 1234, TotalRetrans: 2},
		Route: model.EdgeRouteBinding{
			Hostname:        "demo.fugue.pro",
			PathPrefix:      "/v1",
			AppID:           "app_123",
			TenantID:        "tenant_123",
			RuntimeID:       "runtime_123",
			RouteKind:       model.EdgeRouteKindPlatform,
			RouteGeneration: "routegen_123",
		},
	}
	activeID := service.startActiveRequestBodyBufferRead(observed, 100, started)
	service.updateActiveRequestBodyBufferRead(activeID, edgeRequestBodyBufferCopyResult{
		Written:       40,
		BytesRead:     40,
		BodyReadBlock: 120 * time.Millisecond,
		FileWrite:     time.Millisecond,
		FirstBodyByte: 100 * time.Millisecond,
		LastBodyByte:  200 * time.Millisecond,
		MaxReadGap:    100 * time.Millisecond,
		ReadCalls:     2,
		AvgBPS:        20,
		MinWindowBPS:  10,
	}, time.Now().Add(-1500*time.Millisecond))
	defer service.finishActiveRequestBodyBufferRead(activeID)

	recorder := httptest.NewRecorder()
	service.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/edge/request-body-buffers", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d", recorder.Code)
	}
	body := recorder.Body.String()
	for _, want := range []string{
		`"edge_request_id":"edge_req_123"`,
		`"client_remote_addr":"203.0.113.10:45678"`,
		`"bytes_read":40`,
		`"content_length":100`,
		`"last_read_age_ms"`,
		`"body_read_block_ms":120`,
		`"tcp_info_available":true`,
		`"tcp_rtt_us":1234`,
		`"tcp_total_retrans":2`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("debug endpoint missing %q in %s", want, body)
		}
	}
}

func TestRequestBodyBufferSlowEventLogsStructuredFact(t *testing.T) {
	t.Parallel()

	var logs bytes.Buffer
	service := NewService(config.EdgeConfig{
		EdgeID:                         "edge_123",
		RequestBodyBufferSlowThreshold: time.Millisecond,
	}, log.New(&logs, "", 0))
	started := time.Now().Add(-10 * time.Millisecond)
	observed := edgeProxyObservation{
		Host:             "demo.fugue.pro",
		Method:           http.MethodPost,
		Path:             "/v1/tasks",
		TraceID:          "4bf92f3577b34da6a3ce929d0e0e4736",
		RequestID:        "req_123",
		EdgeRequestID:    "edge_req_123",
		ClientRemoteAddr: "203.0.113.10:45678",
		Route: model.EdgeRouteBinding{
			Hostname:        "demo.fugue.pro",
			PathPrefix:      "/v1",
			AppID:           "app_123",
			TenantID:        "tenant_123",
			RuntimeID:       "runtime_123",
			RouteGeneration: "routegen_123",
		},
	}
	activeID := service.startActiveRequestBodyBufferRead(observed, 100, started)
	defer service.finishActiveRequestBodyBufferRead(activeID)
	service.updateActiveRequestBodyBufferRead(activeID, edgeRequestBodyBufferCopyResult{
		BytesRead:     10,
		Written:       10,
		BodyReadBlock: 9 * time.Millisecond,
		ReadCalls:     1,
		AvgBPS:        1000,
	}, time.Now().Add(-9*time.Millisecond))

	service.logRequestBodyBufferSlowIfNeeded(observed, activeID)
	output := logs.String()
	if !strings.Contains(output, `"event_type":"edge_request_body_buffer_slow"`) ||
		!strings.Contains(output, `"edge_request_id":"edge_req_123"`) ||
		!strings.Contains(output, `"client_remote_addr":"203.0.113.10:45678"`) ||
		!strings.Contains(output, `"edge_proxy_tcp_info_available"`) ||
		!strings.Contains(output, `"last_read_age_ms"`) {
		t.Fatalf("missing slow event fields in %s", output)
	}
}

func TestProxyHandlerDoesNotReachOriginWhenBufferedBodyShortReads(t *testing.T) {
	t.Parallel()

	var originHits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_buffer_short_read")
	bundle.Routes[0].UpstreamURL = backend.URL
	service := NewService(config.EdgeConfig{
		APIURL:                         "https://api.example.invalid",
		EdgeToken:                      "edge-secret",
		RequestBodyBufferPath:          t.TempDir(),
		RequestBodyBufferMaxBytes:      1024,
		RequestBodyBufferTotalMaxBytes: 1024,
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_buffer_short_read"`, time.Now().UTC(), false)

	req := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/v1/tasks", io.NopCloser(&shortReadReader{
		data: []byte(`{"bad"`),
		err:  io.ErrUnexpectedEOF,
	}))
	req.ContentLength = 20
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, req)

	if recorder.Code != edgeStatusClientClosedRequest {
		t.Fatalf("expected status %d, got %d body=%q", edgeStatusClientClosedRequest, recorder.Code, recorder.Body.String())
	}
	if hits := originHits.Load(); hits != 0 {
		t.Fatalf("expected origin not to be reached, hits=%d", hits)
	}
}

func TestProxyHandlerRejectsBufferedBodyOverLimit(t *testing.T) {
	t.Parallel()

	var originHits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originHits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_buffer_too_large")
	bundle.Routes[0].UpstreamURL = backend.URL
	service := NewService(config.EdgeConfig{
		APIURL:                         "https://api.example.invalid",
		EdgeToken:                      "edge-secret",
		RequestBodyBufferPath:          t.TempDir(),
		RequestBodyBufferMaxBytes:      3,
		RequestBodyBufferTotalMaxBytes: 1024,
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_buffer_too_large"`, time.Now().UTC(), false)

	req := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/v1/tasks", strings.NewReader("abcd"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected status %d, got %d body=%q", http.StatusRequestEntityTooLarge, recorder.Code, recorder.Body.String())
	}
	if hits := originHits.Load(); hits != 0 {
		t.Fatalf("expected origin not to be reached, hits=%d", hits)
	}
}

func TestProxyHandlerRaisesBufferedBodyLimitFromBudget(t *testing.T) {
	t.Parallel()

	var originBody string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read origin body: %v", err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		originBody = string(body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_buffer_dynamic_limit")
	bundle.Routes[0].UpstreamURL = backend.URL
	service := NewService(config.EdgeConfig{
		APIURL:                          "https://api.example.invalid",
		EdgeToken:                       "edge-secret",
		RequestBodyBufferPath:           t.TempDir(),
		RequestBodyBufferMaxBytes:       3,
		RequestBodyBufferMaxBudgetRatio: 1,
		RequestBodyBufferTotalMaxBytes:  1024,
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_buffer_dynamic_limit"`, time.Now().UTC(), false)

	req := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/v1/tasks", strings.NewReader("abcd"))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d body=%q", recorder.Code, recorder.Body.String())
	}
	if originBody != "abcd" {
		t.Fatalf("unexpected origin body %q", originBody)
	}
	if used := service.edgeRequestBodyBufferManager().usedBytes(); used != 0 {
		t.Fatalf("expected buffer reservation to be released, used=%d", used)
	}
}

func TestProxyHandlerRaisesUnknownLengthBufferedBodyLimitFromBudget(t *testing.T) {
	t.Parallel()

	var originBody string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read origin body: %v", err)
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		originBody = string(body)
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_buffer_dynamic_limit_unknown_length")
	bundle.Routes[0].UpstreamURL = backend.URL
	service := NewService(config.EdgeConfig{
		APIURL:                          "https://api.example.invalid",
		EdgeToken:                       "edge-secret",
		RequestBodyBufferPath:           t.TempDir(),
		RequestBodyBufferMaxBytes:       3,
		RequestBodyBufferMaxBudgetRatio: 1,
		RequestBodyBufferTotalMaxBytes:  1024,
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_buffer_dynamic_limit_unknown_length"`, time.Now().UTC(), false)

	req := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/v1/tasks", io.NopCloser(strings.NewReader("abcd")))
	req.ContentLength = -1
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "text/event-stream")
	recorder := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status 200, got %d body=%q", recorder.Code, recorder.Body.String())
	}
	if originBody != "abcd" {
		t.Fatalf("unexpected origin body %q", originBody)
	}
	if used := service.edgeRequestBodyBufferManager().usedBytes(); used != 0 {
		t.Fatalf("expected buffer reservation to be released, used=%d", used)
	}
}

func TestEdgeProxyObservedRequestBodyRecordsShortRead(t *testing.T) {
	t.Parallel()

	observed := edgeProxyObservation{}
	body := &edgeProxyObservedRequestBody{
		ReadCloser:  io.NopCloser(&shortReadReader{data: []byte("abc"), err: io.ErrUnexpectedEOF}),
		observation: &observed,
	}
	data, err := io.ReadAll(body)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("expected unexpected EOF, got data=%q err=%v", string(data), err)
	}
	if string(data) != "abc" || observed.RequestBodyReadBytes != 3 {
		t.Fatalf("unexpected body observation data=%q read=%d", string(data), observed.RequestBodyReadBytes)
	}
	if observed.RequestBodyReadError != io.ErrUnexpectedEOF.Error() || observed.RequestBodyEOF {
		t.Fatalf("unexpected body error observation error=%q eof=%t", observed.RequestBodyReadError, observed.RequestBodyEOF)
	}
}

func TestEdgeProxyTransportRecordsOriginRequestPhases(t *testing.T) {
	t.Parallel()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Errorf("read request body: %v", err)
			return
		}
		if string(body) != "payload" {
			t.Errorf("unexpected body %q", string(body))
			return
		}
		time.Sleep(10 * time.Millisecond)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	transport := http.DefaultTransport.(*http.Transport).Clone()
	defer transport.CloseIdleConnections()
	observed := edgeProxyObservation{Streaming: true, Upload: true}
	proxyTransport := &edgeProxyTransport{
		base:        transport,
		observation: &observed,
	}
	req, err := http.NewRequest(http.MethodPost, backend.URL, strings.NewReader("payload"))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := proxyTransport.RoundTrip(req)
	if err != nil {
		t.Fatalf("round trip: %v", err)
	}
	defer resp.Body.Close()
	if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "ok" {
		t.Fatalf("unexpected response body=%q err=%v", string(body), err)
	}

	if !observed.OriginGotConn || !observed.OriginWroteHeaders || !observed.OriginWroteRequest {
		t.Fatalf("origin phases not recorded: %+v", observed)
	}
	if observed.OriginRemoteAddr == "" || observed.OriginLocalAddr == "" {
		t.Fatalf("origin addresses not recorded: remote=%q local=%q", observed.OriginRemoteAddr, observed.OriginLocalAddr)
	}
	if observed.OriginRequestWrite <= 0 || observed.OriginTTFB <= 0 || observed.OriginTotal <= 0 {
		t.Fatalf("origin durations not recorded: write=%s ttfb=%s total=%s", observed.OriginRequestWrite, observed.OriginTTFB, observed.OriginTotal)
	}
	if wait := originResponseHeaderWait(observed); wait <= 0 {
		t.Fatalf("expected positive response wait after request write, got %s from %+v", wait, observed)
	}
}

func TestRootedKubernetesServiceDialAddress(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		address string
		want    string
	}{
		{
			name:    "cluster service",
			address: "app-demo.fg-tenant-demo.svc.cluster.local:8080",
			want:    "app-demo.fg-tenant-demo.svc.cluster.local.:8080",
		},
		{
			name:    "uppercase cluster service",
			address: "APP-DEMO.FG-TENANT-DEMO.SVC.CLUSTER.LOCAL:8080",
			want:    "APP-DEMO.FG-TENANT-DEMO.SVC.CLUSTER.LOCAL.:8080",
		},
		{
			name:    "already rooted cluster service",
			address: "app-demo.fg-tenant-demo.svc.cluster.local.:8080",
			want:    "app-demo.fg-tenant-demo.svc.cluster.local.:8080",
		},
		{
			name:    "public hostname",
			address: "api.example.com:443",
			want:    "api.example.com:443",
		},
		{
			name:    "lookalike public hostname",
			address: "app.svc.cluster.local.example.com:8080",
			want:    "app.svc.cluster.local.example.com:8080",
		},
		{
			name:    "ip address",
			address: "10.42.5.243:8000",
			want:    "10.42.5.243:8000",
		},
		{
			name:    "ipv6 address",
			address: "[fd00::1]:8000",
			want:    "[fd00::1]:8000",
		},
		{
			name:    "invalid dial address",
			address: "app-demo.fg-tenant-demo.svc.cluster.local",
			want:    "app-demo.fg-tenant-demo.svc.cluster.local",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			if got := rootedKubernetesServiceDialAddress(tt.address); got != tt.want {
				t.Fatalf("expected rooted dial address %q, got %q", tt.want, got)
			}
		})
	}
}

func TestEdgeOriginDialContextRootsOnlyServiceAddresses(t *testing.T) {
	t.Parallel()

	const originalAddress = "app-demo.fg-tenant-demo.svc.cluster.local:8080"
	const rootedAddress = "app-demo.fg-tenant-demo.svc.cluster.local.:8080"
	sentinel := errors.New("dial stopped")
	var gotNetwork string
	var gotAddress string
	dial := edgeOriginDialContext(func(_ context.Context, _, _ string) (net.Conn, error) {
		return nil, errors.New("unexpected normal dial")
	}, func(_ context.Context, network, address string) (net.Conn, error) {
		gotNetwork = network
		gotAddress = address
		return nil, sentinel
	})

	if _, err := dial(context.Background(), "tcp", originalAddress); !errors.Is(err, sentinel) {
		t.Fatalf("expected wrapped dial error, got %v", err)
	}
	if gotNetwork != "tcp" || gotAddress != rootedAddress {
		t.Fatalf("unexpected dial call network=%q address=%q", gotNetwork, gotAddress)
	}
}

func TestRootedKubernetesServiceDialKeepsUpstreamHostUnchanged(t *testing.T) {
	t.Parallel()

	const upstreamHost = "app-demo.fg-tenant-demo.svc.cluster.local:8080"
	target, err := url.Parse("http://" + upstreamHost)
	if err != nil {
		t.Fatalf("parse target: %v", err)
	}
	service := NewService(config.EdgeConfig{}, log.New(ioDiscard{}, "", 0))
	var gotHost string
	service.proxyBase = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		gotHost = req.Host
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body:       io.NopCloser(strings.NewReader("ok")),
			Request:    req,
		}, nil
	})
	proxy := service.newEdgeReverseProxy("demo.fugue.pro", target, model.EdgeRouteBinding{}, &edgeProxyObservation{}, false, nil)

	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/v1/models", nil))

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected successful proxy response, got %d", recorder.Code)
	}
	if gotHost != upstreamHost {
		t.Fatalf("expected upstream Host %q to remain unchanged, got %q", upstreamHost, gotHost)
	}
}

func TestSyncOnceWritesRouteBundleCache(t *testing.T) {
	t.Parallel()

	groupID := "edge-group-country-hk"
	bundle := signedEdgeControlTestBundle(groupID, "routegen_first", 1, 0, "test-edge-control-key-v1", []byte("0123456789abcdef0123456789abcdef"))
	var gotAuthorization string
	var gotEdgeGroupID string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/edge/routes" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		gotAuthorization = r.Header.Get("Authorization")
		gotEdgeGroupID = r.URL.Query().Get("edge_group_id")
		if got := r.Header.Get("If-None-Match"); got != "" {
			t.Fatalf("expected no conditional header on first sync, got %q", got)
		}
		writeTestEdgeControlBundle(w, bundle, groupID, 1)
	}))
	defer server.Close()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	walPath := filepath.Join(t.TempDir(), "edge-autonomy.wal")
	var logs bytes.Buffer
	service := NewService(config.EdgeConfig{
		APIURL:          server.URL,
		EdgeToken:       "heartbeat-secret",
		EdgeGroupID:     groupID,
		CachePath:       cachePath,
		AutonomyWALPath: walPath,
	}, log.New(&logs, "", 0))
	service = NewServiceWithRouteBundleSource(service.Config, newTestEdgeControlRouteSource(t, server.URL, groupID), service.Logger)

	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("sync once: %v", err)
	}
	if gotAuthorization != "Bearer test-edge-control-reader-token-0123456789" {
		t.Fatalf("expected Edge Control bearer credential, got %q", gotAuthorization)
	}
	if gotEdgeGroupID != "edge-group-country-hk" {
		t.Fatalf("expected edge group filter, got %q", gotEdgeGroupID)
	}

	data, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("read cache: %v", err)
	}
	var cached cacheFile
	if err := json.Unmarshal(data, &cached); err != nil {
		t.Fatalf("decode cache: %v", err)
	}
	if cached.Bundle.Version != bundle.Version || cached.ETag != strconv.Quote(bundle.Version) {
		t.Fatalf("unexpected cached bundle: %+v", cached)
	}
	status := service.Status()
	if !status.Healthy || status.Status != "ok" || status.BundleVersion != bundle.Version || status.RouteCount != 1 {
		t.Fatalf("unexpected status after sync: %+v", status)
	}
	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`fugue_edge_info{component="worker",group="edge-group-country-hk",slot="",release_epoch=""} 1`,
		`fugue_edge_bundle_sync_total{result="success"} 1`,
		`fugue_edge_bundle_sync_total{result="not_modified"} 0`,
		`fugue_edge_bundle_sync_total{result="error"} 0`,
		`fugue_edge_cache_write_total{result="success"} 1`,
		`fugue_edge_cache_write_total{result="error"} 0`,
		`fugue_edge_bundle_sync_duration_seconds`,
		`fugue_edge_bundle_age_seconds`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
	if !strings.Contains(logs.String(), "edge route bundle sync success; version="+bundle.Version+" routes=1 tls_allowlist=1") {
		t.Fatalf("expected sync success log, got %s", logs.String())
	}
	records, err := localwal.ReadAll(walPath)
	if err != nil {
		t.Fatalf("read edge autonomy wal: %v", err)
	}
	if len(records) != 1 {
		t.Fatalf("expected one edge LKG write WAL record, got %+v", records)
	}
	record := records[0]
	if record.Component != "edge-worker" || record.Action != "lkg_write" || record.SafetyClass != "L0_observe_only" {
		t.Fatalf("unexpected edge WAL record: %+v", record)
	}
	if record.Generation != bundle.Generation || record.Subject != bundle.Generation {
		t.Fatalf("unexpected edge WAL generation/subject: %+v", record)
	}
	if record.ExpiresAt == nil {
		t.Fatalf("expected WAL expiry for edge LKG write, got %+v", record)
	}
	for key, want := range map[string]string{
		"edge_group_id":       "edge-group-country-hk",
		"route_count":         "1",
		"tls_allowlist_count": "1",
		"cache_path":          cachePath,
	} {
		if got := record.Evidence[key]; got != want {
			t.Fatalf("expected WAL evidence %s=%q, got %q in %+v", key, want, got, record.Evidence)
		}
	}
}

func TestSyncOnceActivatesBundleBeforeAsynchronousWarmupCompletes(t *testing.T) {
	t.Parallel()

	groupID := "edge-group-default"
	bundle := signedEdgeControlTestBundle(groupID, "routegen_async_warmup", 1, 0, "test-edge-control-key-v1", []byte("0123456789abcdef0123456789abcdef"))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/edge/routes":
			writeTestEdgeControlBundle(w, bundle, groupID, 1)
		case "/load":
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	warmupStarted := make(chan struct{})
	releaseWarmup := make(chan struct{})
	defer close(releaseWarmup)
	service := NewService(config.EdgeConfig{
		APIURL:               server.URL,
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        server.URL,
		CaddyListenAddr:      "127.0.0.1:18443",
		CaddyTLSMode:         caddyTLSModePublicOnDemand,
		CaddyTLSAskURL:       server.URL + "/v1/edge/tls/ask",
		CaddyProxyListenAddr: "127.0.0.1:7833",
		CacheWarmupEnabled:   false,
	}, log.New(ioDiscard{}, "", 0))
	service = NewServiceWithRouteBundleSource(service.Config, newTestEdgeControlRouteSource(t, server.URL, groupID), service.Logger)
	service.caddyWarmup = func(context.Context, string, string) error {
		close(warmupStarted)
		<-releaseWarmup
		return nil
	}

	started := time.Now()
	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("sync once: %v", err)
	}
	if elapsed := time.Since(started); elapsed > 500*time.Millisecond {
		t.Fatalf("route sync blocked on warmup for %s", elapsed)
	}
	status := service.Status()
	if status.BundleVersion != bundle.Version || status.CaddyAppliedVersion != bundle.Version || !status.Healthy {
		t.Fatalf("bundle was not active before warmup: %+v", status)
	}
	select {
	case <-warmupStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("asynchronous warmup did not start")
	}
}

func TestSyncOnceDoesNotCancelEquivalentWarmupOnNotModified(t *testing.T) {
	t.Parallel()

	groupID := "edge-group-default"
	bundle := signedEdgeControlTestBundle(groupID, "routegen_warmup_idempotent", 1, 0, "test-edge-control-key-v1", []byte("0123456789abcdef0123456789abcdef"))
	var routeFetches atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/edge/routes":
			if routeFetches.Add(1) == 1 {
				writeTestEdgeControlBundle(w, bundle, groupID, 1)
				return
			}
			w.Header().Set("ETag", strconv.Quote(bundle.Version))
			w.Header().Set(edgeControlGroupHeader, groupID)
			w.Header().Set(edgeControlGenerationHeader, bundle.Generation)
			w.Header().Set(edgeControlPublicationHeader, "1")
			w.Header().Set(edgeControlRecoveryEpochHeader, "0")
			w.WriteHeader(http.StatusNotModified)
		case "/load":
			w.WriteHeader(http.StatusOK)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	warmupStarted := make(chan struct{})
	releaseWarmup := make(chan struct{})
	warmupCompleted := make(chan struct{})
	var warmupStarts atomic.Int64
	var warmupCancels atomic.Int64
	service := NewService(config.EdgeConfig{
		APIURL:               server.URL,
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        server.URL,
		CaddyListenAddr:      "127.0.0.1:18443",
		CaddyTLSMode:         caddyTLSModePublicOnDemand,
		CaddyTLSAskURL:       server.URL + "/v1/edge/tls/ask",
		CaddyProxyListenAddr: "127.0.0.1:7833",
		CacheWarmupEnabled:   false,
	}, log.New(ioDiscard{}, "", 0))
	service = NewServiceWithRouteBundleSource(service.Config, newTestEdgeControlRouteSource(t, server.URL, groupID), service.Logger)
	service.caddyWarmup = func(ctx context.Context, _ string, _ string) error {
		if warmupStarts.Add(1) == 1 {
			close(warmupStarted)
		}
		select {
		case <-releaseWarmup:
			close(warmupCompleted)
			return nil
		case <-ctx.Done():
			warmupCancels.Add(1)
			return ctx.Err()
		}
	}

	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("initial sync: %v", err)
	}
	select {
	case <-warmupStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("initial warmup did not start")
	}
	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("not-modified sync: %v", err)
	}
	if got := warmupStarts.Load(); got != 1 {
		t.Fatalf("equivalent bundle started %d warmups while the first was active", got)
	}
	if got := warmupCancels.Load(); got != 0 {
		t.Fatalf("equivalent bundle canceled the active warmup %d times", got)
	}
	close(releaseWarmup)
	select {
	case <-warmupCompleted:
	case <-time.After(2 * time.Second):
		t.Fatal("warmup did not finish after release")
	}
	configSignature, err := service.caddyConfigSignature(bundle)
	if err != nil {
		t.Fatalf("caddy signature: %v", err)
	}
	tlsWarmupSignature := service.caddyTLSWarmupSignature(bundle, configSignature)
	deadline := time.Now().Add(2 * time.Second)
	for service.needsCaddyWarmup(tlsWarmupSignature) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if service.needsCaddyWarmup(tlsWarmupSignature) {
		t.Fatal("completed warmup was not recorded")
	}
	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("post-warmup not-modified sync: %v", err)
	}
	if got := warmupStarts.Load(); got != 1 {
		t.Fatalf("completed equivalent warmup was redundantly scheduled; starts=%d", got)
	}
}

func TestSyncOnceDoesNotPromoteBundleToLKGWhenCaddyApplyFails(t *testing.T) {
	t.Parallel()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	walPath := filepath.Join(t.TempDir(), "edge-autonomy.wal")
	oldCached := testEdgeControlCacheFile("generation-old", 1, 0, time.Now().UTC(), 30*time.Minute)
	writeTestCache(t, cachePath, oldCached)
	newCached := testEdgeControlCacheFile("generation-new", 2, 0, time.Now().UTC(), 30*time.Minute)
	newBundle := newCached.Bundle
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/edge/routes":
			writeTestEdgeControlBundle(w, newBundle, testCacheEdgeGroupID, 2)
		case "/load":
			http.Error(w, "bad caddy config", http.StatusInternalServerError)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	var logs bytes.Buffer
	service := NewServiceWithRouteBundleSource(config.EdgeConfig{
		APIURL:                server.URL,
		EdgeToken:             "edge-secret",
		EdgeGroupID:           testCacheEdgeGroupID,
		CachePath:             cachePath,
		AutonomyWALPath:       walPath,
		CaddyEnabled:          true,
		CaddyAdminURL:         server.URL,
		CaddyListenAddr:       "127.0.0.1:18080",
		CaddyProxyListenAddr:  "127.0.0.1:7833",
		CaddySharedTLSEnabled: false,
		CacheWarmupEnabled:    false,
	}, newTestEdgeControlRouteSource(t, server.URL, testCacheEdgeGroupID), log.New(&logs, "", 0))
	service.HTTPClient = server.Client()
	if err := service.LoadCache(); err != nil {
		t.Fatalf("load old cache: %v", err)
	}
	if err := service.SyncOnce(context.Background()); err == nil {
		t.Fatal("expected caddy apply failure")
	}
	data, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("read cache: %v", err)
	}
	var cached cacheFile
	if err := json.Unmarshal(data, &cached); err != nil {
		t.Fatalf("decode cache: %v", err)
	}
	if cached.Bundle.Version != oldCached.Bundle.Version {
		t.Fatalf("failed Caddy apply must not promote new LKG, got %+v", cached.Bundle.Version)
	}
	status := service.Status()
	if status.BundleVersion != oldCached.Bundle.Version || !status.StaleCache || status.Healthy || status.Status != "caddy-error" {
		t.Fatalf("expected old LKG to remain stale with Caddy error, got %+v", status)
	}
	records, err := localwal.ReadAll(walPath)
	if err != nil {
		t.Fatalf("read edge autonomy wal: %v", err)
	}
	for _, record := range records {
		if record.Action == "lkg_write" && record.Generation == newCached.Bundle.Generation {
			t.Fatalf("new bundle should not be written as LKG after failed Caddy apply: %+v", records)
		}
	}
	if !strings.Contains(logs.String(), "edge route bundle sync failed; error=apply caddy config") ||
		!strings.Contains(logs.String(), "edge caddy cached config reapply failed; reason=route sync failed") {
		t.Fatalf("expected Caddy failure with stale-cache replay, got %s", logs.String())
	}
}

func TestSyncOnceRefreshesDynamicDesiredStateBeforeRoutes(t *testing.T) {
	t.Parallel()

	groupID := "edge-group-country-jp"
	bundle := signedEdgeControlTestBundle(groupID, "routegen_dynamic", 1, 0, "test-edge-control-key-v1", []byte("0123456789abcdef0123456789abcdef"))
	var gotDesiredToken string
	var gotRoutesToken string
	var gotRoutesEdgeID string
	var gotRoutesEdgeGroupID string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/v1/edge/nodes/dynamic-edge-1/desired-state":
			gotDesiredToken = r.URL.Query().Get("token")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"desired_state": map[string]any{
					"edge_id":             "dynamic-edge-1",
					"edge_group_id":       "edge-group-country-jp",
					"workload_mode":       "dynamic",
					"canary_state":        "canary",
					"canary_weight":       1,
					"public_probe_status": "passing",
					"dns_eligible":        true,
					"route_ready":         true,
					"tls_ready":           true,
				},
			})
		case "/v1/edge/routes":
			gotRoutesToken = r.Header.Get("Authorization")
			gotRoutesEdgeID = r.URL.Query().Get("edge_id")
			gotRoutesEdgeGroupID = r.URL.Query().Get("edge_group_id")
			writeTestEdgeControlBundle(w, bundle, groupID, 1)
		default:
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
	}))
	defer server.Close()

	service := NewService(config.EdgeConfig{
		APIURL:              server.URL,
		EdgeDesiredStateURL: server.URL + "/v1/edge/nodes/dynamic-edge-1/desired-state",
		EdgeToken:           "edge-secret",
		EdgeID:              "dynamic-edge-1",
		WorkloadMode:        "dynamic",
		CachePath:           filepath.Join(t.TempDir(), "routes-cache.json"),
	}, log.New(ioDiscard{}, "", 0))
	service = NewServiceWithRouteBundleSource(service.Config, newTestEdgeControlRouteSource(t, server.URL, groupID), service.Logger)

	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("sync once: %v", err)
	}
	if gotDesiredToken != "edge-secret" {
		t.Fatalf("expected desired-state token, got %q", gotDesiredToken)
	}
	if gotRoutesToken != "Bearer test-edge-control-reader-token-0123456789" || gotRoutesEdgeID != "dynamic-edge-1" || gotRoutesEdgeGroupID != "edge-group-country-jp" {
		t.Fatalf("unexpected route query token=%q edge_id=%q edge_group_id=%q", gotRoutesToken, gotRoutesEdgeID, gotRoutesEdgeGroupID)
	}
	if service.Config.EdgeGroupID != "edge-group-country-jp" || service.Config.WorkloadMode != model.EdgeWorkloadModeDynamic {
		t.Fatalf("desired state was not applied to config: %+v", service.Config)
	}
}

func TestLoadCacheFallsBackToPreviousVerifiedGeneration(t *testing.T) {
	t.Parallel()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	service := newTestEdgeControlCacheService(t, config.EdgeConfig{
		CachePath:         cachePath,
		CacheArchiveLimit: 3,
		MaxStale:          time.Hour,
	}, log.New(ioDiscard{}, "", 0))
	oldCached := testEdgeControlCacheFile("generation-old", 1, 0, time.Now().UTC(), 30*time.Minute)
	if err := service.writeCache(oldCached); err != nil {
		t.Fatalf("write old cache: %v", err)
	}
	newCached := testEdgeControlCacheFile("generation-new", 2, 0, time.Now().UTC(), 30*time.Minute)
	if err := service.writeCache(newCached); err != nil {
		t.Fatalf("write new cache: %v", err)
	}
	if err := os.WriteFile(cachePath, []byte("{corrupt"), 0o600); err != nil {
		t.Fatalf("corrupt current cache: %v", err)
	}

	if err := service.LoadCache(); err != nil {
		t.Fatalf("load cache with fallback: %v", err)
	}
	status := service.Status()
	if status.ServingGeneration != oldCached.Bundle.Generation || status.CacheCorruptGeneration != "unknown" {
		t.Fatalf("expected previous LKG after corrupt current cache, got %+v", status)
	}
}

func TestLoadCacheRejectsEmptyPublicationSource(t *testing.T) {
	t.Parallel()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	cached := testEdgeControlCacheFile("generation-empty-source", 1, 0, time.Now().UTC(), 30*time.Minute)
	cached.RouteBundleSource = ""
	cached.PublicationSequence = 0
	writeTestCache(t, cachePath, cached)
	service := newTestEdgeControlCacheService(t, config.EdgeConfig{CachePath: cachePath}, log.New(ioDiscard{}, "", 0))
	if err := service.LoadCache(); err == nil {
		t.Fatal("cache without a signed publication source was accepted")
	}
}

func TestHeartbeatOnceReportsEdgeInventory(t *testing.T) {
	t.Parallel()

	var gotToken string
	var gotServingActive string
	var gotBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/edge/heartbeat" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		gotToken = r.URL.Query().Get("token")
		gotServingActive = r.Header.Get(edgeServingActiveHeader)
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Fatalf("decode heartbeat: %v", err)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true, "node": gotBody})
	}))
	defer server.Close()

	service := NewService(config.EdgeConfig{
		APIURL:            server.URL,
		EdgeToken:         "edge-secret",
		EdgeID:            "edge-us-1",
		EdgeGroupID:       "edge-group-country-us",
		EdgeSlot:          model.EdgeSlotB,
		EdgeInstanceUID:   "pod-uid-b",
		EdgeReleaseEpoch:  "pdp-release-b",
		Region:            "us-east",
		Country:           "US",
		PublicIPv4:        "203.0.113.10",
		MeshIP:            "100.64.0.10",
		HeartbeatInterval: time.Minute,
	}, log.New(ioDiscard{}, "", 0))
	bundle := testBundle("routegen_heartbeat")
	bundle.EdgeID = "edge-us-1"
	bundle.EdgeGroupID = "edge-group-country-us"
	service.recordSyncSuccess(bundle, `"routegen_heartbeat"`, time.Now().UTC(), false)
	service.recordCaddyApply("routegen_heartbeat", 1, "routegen_heartbeat", nil)

	if err := service.HeartbeatOnce(context.Background()); err != nil {
		t.Fatalf("heartbeat once: %v", err)
	}
	if gotToken != "edge-secret" {
		t.Fatalf("expected edge token, got %q", gotToken)
	}
	if gotServingActive != "true" {
		t.Fatalf("expected direct worker to report serving-active, got %q", gotServingActive)
	}
	for key, want := range map[string]any{
		"edge_id":               "edge-us-1",
		"edge_group_id":         "edge-group-country-us",
		"slot":                  model.EdgeSlotB,
		"instance_uid":          "pod-uid-b",
		"release_epoch":         "pdp-release-b",
		"region":                "us-east",
		"country":               "US",
		"public_ipv4":           "203.0.113.10",
		"mesh_ip":               "100.64.0.10",
		"route_bundle_version":  "routegen_heartbeat",
		"route_bundle_source":   "",
		"caddy_applied_version": "routegen_heartbeat",
		"cache_status":          "ready",
		"tls_status":            "",
		"tls_last_message":      "",
		"status":                model.EdgeHealthHealthy,
		"healthy":               true,
		"draining":              false,
	} {
		if got := gotBody[key]; got != want {
			t.Fatalf("heartbeat field %s: expected %#v, got %#v in %#v", key, want, got, gotBody)
		}
	}
	if got := gotBody["tls_ready_at"]; got != nil {
		t.Fatalf("expected nil tls_ready_at for non-Caddy heartbeat, got %#v", got)
	}
	if got := gotBody["caddy_route_count"]; got != float64(1) {
		t.Fatalf("expected caddy_route_count 1, got %#v", got)
	}
}

func TestHeartbeatClassifiesBundleSignatureFailure(t *testing.T) {
	t.Parallel()
	service := NewService(config.EdgeConfig{
		APIURL: "https://api.example.com", EdgeToken: "edge-secret", EdgeID: "edge-us-1",
		EdgeGroupID: "edge-group-country-us", EdgeSlot: model.EdgeSlotB,
		EdgeInstanceUID: "pod-uid-b", EdgeReleaseEpoch: "release-b",
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncError(fmt.Errorf("verify edge route bundle: %w", bundleauth.ErrInvalidSignature))
	req, _, err := service.newHeartbeatRequest(context.Background())
	if err != nil {
		t.Fatalf("build heartbeat: %v", err)
	}
	var body map[string]any
	if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
		t.Fatalf("decode heartbeat: %v", err)
	}
	if body["failure_class"] != model.EdgeInstanceFailureSignatureInvalid {
		t.Fatalf("signature failure must be a hard-failure heartbeat class: %#v", body)
	}
}

func TestPublicOnDemandTLSHeartbeatReportsServingReady(t *testing.T) {
	service := NewService(config.EdgeConfig{
		CaddyEnabled: true,
		CaddyTLSMode: caddyTLSModePublicOnDemand,
	}, log.New(ioDiscard{}, "", 0))
	status, message, readyAt := service.edgeTLSHeartbeatStatus(Status{CaddyEnabled: true})
	if status != model.EdgeTLSStatusReady || readyAt == nil || message != "public on-demand TLS serving is configured" {
		t.Fatalf("unexpected public on-demand TLS heartbeat: status=%q message=%q ready_at=%v", status, message, readyAt)
	}
}

func TestHeartbeatOnceReportsPerformanceSamples(t *testing.T) {
	t.Parallel()

	var gotBody struct {
		PerformanceSamples []model.EdgePerformanceSample `json:"performance_samples"`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/edge/heartbeat" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if err := json.NewDecoder(r.Body).Decode(&gotBody); err != nil {
			t.Fatalf("decode heartbeat: %v", err)
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true})
	}))
	defer server.Close()

	service := NewService(config.EdgeConfig{
		APIURL:            server.URL,
		EdgeToken:         "edge-secret",
		EdgeID:            "edge-us-1",
		EdgeGroupID:       "edge-group-country-us",
		EdgeSlot:          model.EdgeSlotB,
		EdgeInstanceUID:   "pod-uid-b",
		EdgeReleaseEpoch:  "pdp-release-b",
		Region:            "us-east",
		Country:           "US",
		HeartbeatInterval: time.Minute,
	}, log.New(ioDiscard{}, "", 0))
	bundle := testBundle("routegen_perf")
	bundle.EdgeID = "edge-us-1"
	bundle.EdgeGroupID = "edge-group-country-us"
	bundle.Routes[0].EdgeGroupID = "edge-group-country-us"
	bundle.Routes[0].RuntimeEdgeGroupID = "edge-group-country-us"
	service.recordSyncSuccess(bundle, `"routegen_perf"`, time.Now().UTC(), false)
	service.recordProxyObservation(edgeProxyObservation{
		Host:                 "demo.fugue.pro",
		Route:                bundle.Routes[0],
		Method:               http.MethodPost,
		StatusCode:           http.StatusOK,
		Duration:             120 * time.Millisecond,
		TTFB:                 80 * time.Millisecond,
		Upstream:             70 * time.Millisecond,
		Proxied:              true,
		Upload:               true,
		RequestBytes:         300 * 1024,
		RequestBodyReadBytes: 200 * 1024,
		RequestBodyBuffered:  true,
		BodyReadBlock:        250 * time.Millisecond,
		FileWrite:            30 * time.Millisecond,
		AvgBPS:               128 * 1024,
		MinWindowBPS:         64 * 1024,
		MaxReadGap:           1500 * time.Millisecond,
		OriginDNS:            5 * time.Millisecond,
		OriginConnect:        15 * time.Millisecond,
		OriginWroteRequest:   true,
		OriginRequestWrite:   20 * time.Millisecond,
		OriginTTFB:           60 * time.Millisecond,
		OriginTotal:          95 * time.Millisecond,
		ResponseWrite:        2 * time.Millisecond,
		ResponseBytes:        4096,
		CacheStatus:          edgeCacheStatusMiss,
		ClientCountry:        "us",
		ClientRegion:         "us-east",
		ClientASN:            "as123",
	})
	service.recordProxyObservation(edgeProxyObservation{
		Host:          "demo.fugue.pro",
		Route:         bundle.Routes[0],
		Method:        http.MethodPost,
		StatusCode:    http.StatusOK,
		Duration:      10 * time.Millisecond,
		TTFB:          10 * time.Millisecond,
		Upload:        true,
		CacheStatus:   edgeCacheStatusHit,
		ClientCountry: "us",
		ClientRegion:  "us-east",
		ClientASN:     "as123",
	})

	if err := service.HeartbeatOnce(context.Background()); err != nil {
		t.Fatalf("heartbeat once: %v", err)
	}
	if len(gotBody.PerformanceSamples) != 1 {
		t.Fatalf("expected one performance sample, got %+v", gotBody.PerformanceSamples)
	}
	sample := gotBody.PerformanceSamples[0]
	if sample.EdgeID != "edge-us-1" ||
		sample.EdgeGroupID != "edge-group-country-us" ||
		sample.Hostname != "demo.fugue.pro" ||
		sample.Method != http.MethodPost ||
		sample.TrafficClass != "large_body_api" ||
		sample.ClientCountry != "us" ||
		sample.ClientRegion != "us-east" ||
		sample.ClientASN != "as123" ||
		sample.RuntimeRegion != "us" ||
		sample.DNSPolicy != "client_scope_header" ||
		sample.SampleCount != 2 ||
		sample.CacheHitCount != 1 ||
		sample.CacheObservationCount != 2 ||
		sample.TTFBMS != 80 ||
		sample.UpstreamMS != 70 ||
		sample.TotalMS != 80 ||
		sample.UploadRequestCount != 2 ||
		sample.BodyBufferCount != 1 ||
		sample.BodyReadBlockMS != 250 ||
		sample.FileWriteMS != 30 ||
		sample.UploadEffectiveBPS != 128*1024 ||
		sample.MinWindowBPS != 64*1024 ||
		sample.MaxReadGapMS != 1500 ||
		sample.RequestBodyBytes != 300*1024 ||
		sample.RequestBodyReadBytes != 200*1024 ||
		sample.BodyIncompleteCount != 1 ||
		sample.OriginDNSMS != 5 ||
		sample.OriginConnectMS != 15 ||
		sample.OriginRequestWriteMS != 20 ||
		sample.OriginResponseWaitMS != 40 ||
		sample.OriginTTFBMS != 60 ||
		sample.OriginTotalMS != 95 ||
		sample.ResponseWriteMS != 2 ||
		sample.ResponseBytes != 4096 ||
		sample.ResponseEgressBPS != 2048000 ||
		sample.GoroutineCount <= 0 ||
		sample.MemoryAllocBytes <= 0 {
		t.Fatalf("unexpected performance sample: %+v", sample)
	}
}

func TestSyncOnceNotModifiedKeepsExistingCacheFile(t *testing.T) {
	t.Parallel()

	groupID := "edge-group-default"
	bundle := signedEdgeControlTestBundle(groupID, "routegen_cached", 1, 0, "test-edge-control-key-v1", []byte("0123456789abcdef0123456789abcdef"))
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		switch requests {
		case 1:
			writeTestEdgeControlBundle(w, bundle, groupID, 1)
		case 2:
			if got := r.Header.Get("If-None-Match"); got != strconv.Quote(bundle.Version) {
				t.Fatalf("expected If-None-Match header %q, got %q", strconv.Quote(bundle.Version), got)
			}
			w.Header().Set(edgeControlGroupHeader, "edge-group-default")
			w.Header().Set(edgeControlGenerationHeader, bundle.Generation)
			w.Header().Set(edgeControlPublicationHeader, "1")
			w.Header().Set(edgeControlRecoveryEpochHeader, "0")
			w.WriteHeader(http.StatusNotModified)
		default:
			t.Fatalf("unexpected request %d", requests)
		}
	}))
	defer server.Close()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	service := NewService(config.EdgeConfig{
		APIURL:      server.URL,
		EdgeToken:   "heartbeat-secret",
		EdgeGroupID: groupID,
		CachePath:   cachePath,
	}, log.New(ioDiscard{}, "", 0))
	service = NewServiceWithRouteBundleSource(service.Config, newTestEdgeControlRouteSource(t, server.URL, groupID), service.Logger)

	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("first sync: %v", err)
	}
	before, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("read first cache: %v", err)
	}
	if err := service.SyncOnce(context.Background()); err != nil {
		t.Fatalf("second sync: %v", err)
	}
	after, err := os.ReadFile(cachePath)
	if err != nil {
		t.Fatalf("read second cache: %v", err)
	}
	if !bytes.Equal(before, after) {
		t.Fatalf("expected 304 sync to leave cache unchanged")
	}
	status := service.Status()
	if !status.Healthy || status.Status != "ok" || status.StaleCache {
		t.Fatalf("unexpected status after 304: %+v", status)
	}
	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`fugue_edge_bundle_sync_total{result="success"} 1`,
		`fugue_edge_bundle_sync_total{result="not_modified"} 1`,
		`fugue_edge_bundle_sync_total{result="error"} 0`,
		`fugue_edge_cache_write_total{result="success"} 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestSyncOnceUsesStaleCacheWhenAPIUnavailable(t *testing.T) {
	t.Parallel()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	walPath := filepath.Join(t.TempDir(), "edge-autonomy.wal")
	cached := testEdgeControlCacheFile("generation-stale", 1, 0, time.Now().UTC(), 30*time.Minute)
	writeTestCache(t, cachePath, cached)
	var logs bytes.Buffer
	service := newTestEdgeControlCacheService(t, config.EdgeConfig{
		APIURL:          "https://api.example.invalid",
		EdgeToken:       "edge-secret",
		CachePath:       cachePath,
		AutonomyWALPath: walPath,
	}, log.New(&logs, "", 0))
	service.HTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("control plane unavailable")
	})}

	if err := service.LoadCache(); err != nil {
		t.Fatalf("load cache: %v", err)
	}
	if err := service.SyncOnce(context.Background()); err == nil {
		t.Fatal("expected sync error")
	}
	status := service.Status()
	if !status.Healthy || status.Status != "stale" || !status.StaleCache || status.BundleVersion != cached.Bundle.Version {
		t.Fatalf("expected stale but healthy status, got %+v", status)
	}
	bundle, ok := service.Bundle()
	if !ok || bundle.Version != cached.Bundle.Version {
		t.Fatalf("expected cached bundle to remain available, got ok=%v bundle=%+v", ok, bundle)
	}
	recorder := httptest.NewRecorder()
	service.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected stale cache health to be 200, got %d body=%s", recorder.Code, recorder.Body.String())
	}
	metrics := httptest.NewRecorder()
	service.Handler().ServeHTTP(metrics, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if metrics.Code != http.StatusOK {
		t.Fatalf("expected metrics status 200, got %d body=%s", metrics.Code, metrics.Body.String())
	}
	if !strings.Contains(metrics.Body.String(), `fugue_edge_stale_cache 1`) ||
		!strings.Contains(metrics.Body.String(), `fugue_edge_routes 1`) ||
		!strings.Contains(metrics.Body.String(), `fugue_edge_bundle_sync_total{result="error"} 1`) ||
		!strings.Contains(metrics.Body.String(), `fugue_edge_cache_load_total{result="success"} 1`) {
		t.Fatalf("expected stale cache metrics, got %s", metrics.Body.String())
	}
	logOutput := logs.String()
	if !strings.Contains(logOutput, "edge route cache loaded; version="+cached.Bundle.Version) ||
		!strings.Contains(logOutput, "edge route bundle sync failed; using stale cache; version="+cached.Bundle.Version) {
		t.Fatalf("expected cache loaded and stale fallback logs, got %s", logOutput)
	}
	records, err := localwal.ReadAll(walPath)
	if err != nil {
		t.Fatalf("read edge autonomy wal: %v", err)
	}
	if len(records) != 2 {
		t.Fatalf("expected load_cache and control_plane_sync_failed serve_lkg WAL records, got %+v", records)
	}
	byReason := map[string]localwal.Record{}
	for _, record := range records {
		if record.Component != "edge-worker" || record.Action != "serve_lkg" || record.SafetyClass != "L0_observe_only" {
			t.Fatalf("unexpected stale LKG WAL record: %+v", record)
		}
		if record.Generation != cached.Bundle.Generation || record.Subject != cached.Bundle.Generation {
			t.Fatalf("unexpected stale WAL generation/subject: %+v", record)
		}
		byReason[record.Evidence["reason"]] = record
	}
	for _, reason := range []string{"load_cache", "control_plane_sync_failed"} {
		if _, ok := byReason[reason]; !ok {
			t.Fatalf("missing stale WAL reason %q in %+v", reason, records)
		}
	}
	for _, record := range byReason {
		if record.Evidence["stale_cache"] != "true" || record.Evidence["route_count"] != "1" {
			t.Fatalf("unexpected stale WAL evidence: %+v", record.Evidence)
		}
	}
}

func TestSyncOnceWithoutCacheIsUnhealthyWhenAPIUnavailable(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
		CachePath: filepath.Join(t.TempDir(), "routes-cache.json"),
	}, log.New(ioDiscard{}, "", 0))
	service.HTTPClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, errors.New("control plane unavailable")
	})}

	if err := service.SyncOnce(context.Background()); err == nil {
		t.Fatal("expected sync error")
	}
	status := service.Status()
	if status.Healthy || status.Status != "unhealthy" || status.BundleVersion != "" {
		t.Fatalf("expected unhealthy status without cache, got %+v", status)
	}
	recorder := httptest.NewRecorder()
	service.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/healthz", nil))
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected health status %d, got %d body=%s", http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
	}
	ready := httptest.NewRecorder()
	service.Handler().ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if ready.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected readiness status %d without a bundle, got %d body=%s", http.StatusServiceUnavailable, ready.Code, ready.Body.String())
	}
	live := httptest.NewRecorder()
	service.Handler().ServeHTTP(live, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if live.Code != http.StatusOK || !strings.Contains(live.Body.String(), `"status":"live"`) {
		t.Fatalf("expected liveness status 200 without a bundle, got %d body=%s", live.Code, live.Body.String())
	}
	metrics := renderMetrics(t, service)
	if !strings.Contains(metrics, `fugue_edge_bundle_sync_total{result="error"} 1`) {
		t.Fatalf("expected sync error metric, got %s", metrics)
	}
}

func TestLivenessStaysUpWhenMaxStaleExceedsServingReadiness(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{MaxStale: time.Minute}, log.New(ioDiscard{}, "", 0))
	bundle := testBundle("routegen_expired")
	bundle.ValidUntil = time.Now().UTC().Add(-2 * time.Minute)
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_expired"`, now, true)

	status := service.Status()
	if status.Healthy || !status.MaxStaleExceeded || status.BundleVersion != bundle.Version {
		t.Fatalf("expected max-stale bundle to remain loaded but not serving-ready, got %+v", status)
	}
	ready := httptest.NewRecorder()
	service.Handler().ServeHTTP(ready, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if ready.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected max-stale readiness status %d, got %d body=%s", http.StatusServiceUnavailable, ready.Code, ready.Body.String())
	}
	live := httptest.NewRecorder()
	service.Handler().ServeHTTP(live, httptest.NewRequest(http.MethodGet, "/livez", nil))
	if live.Code != http.StatusOK {
		t.Fatalf("expected process liveness to remain 200 after max-stale, got %d body=%s", live.Code, live.Body.String())
	}
}

func TestLoadCacheServesSignedLKGAfterMaxStaleWhileUnhealthy(t *testing.T) {
	t.Parallel()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	now := time.Now().UTC()
	cached := testEdgeControlCacheFile("generation-expired-lkg", 1, 0, now.Add(-72*time.Hour), 24*time.Hour)
	writeTestCache(t, cachePath, cached)
	service := newTestEdgeControlCacheService(t, config.EdgeConfig{APIURL: "https://api.example.invalid", EdgeToken: "edge-secret", CachePath: cachePath, MaxStale: time.Hour}, log.New(ioDiscard{}, "", 0))
	if err := service.LoadCache(); err != nil {
		t.Fatalf("expired signed LKG was rejected: %v", err)
	}
	status := service.Status()
	if status.BundleVersion != cached.Bundle.Version || status.Healthy || !status.MaxStaleExceeded || status.Status != "unhealthy" {
		t.Fatalf("expired LKG must remain available but unhealthy: %+v", status)
	}
}

func TestExpiredLKGServingRequiresValidSignatureAndBoundedAge(t *testing.T) {
	t.Parallel()

	now := time.Now().UTC()
	cached := testEdgeControlCacheFile("generation-emergency-lkg", 1, 0, now.Add(-72*time.Hour), 24*time.Hour)
	service := newTestEdgeControlCacheService(t, config.EdgeConfig{}, log.New(ioDiscard{}, "", 0))
	if err := service.verifyCachedBundleForServing(cached, now); err != nil {
		t.Fatalf("bounded signed LKG was rejected: %v", err)
	}
	tampered := cached
	tampered.Bundle.Routes[0].UpstreamURL = "http://tampered.invalid"
	if err := service.verifyCachedBundleForServing(tampered, now); err == nil {
		t.Fatal("tampered expired LKG was accepted")
	}
	if err := service.verifyCachedBundleForServing(cached, cached.Bundle.ValidUntil.Add(edgeEmergencyLKGMaxAge+time.Second)); err == nil {
		t.Fatal("expired LKG outside the emergency window was accepted")
	}
}

func TestLoadCacheKeepsRouteAvailableDuringProlongedControlPlaneOutage(t *testing.T) {
	t.Parallel()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	now := time.Now().UTC()
	cached := testEdgeControlCacheFile("generation-prolonged-outage", 1, 0, now.Add(-10*24*time.Hour), 24*time.Hour)
	writeTestCache(t, cachePath, cached)
	service := newTestEdgeControlCacheService(t, config.EdgeConfig{
		APIURL: "https://api.example.invalid", EdgeToken: "edge-secret", CachePath: cachePath,
		MaxStale: time.Hour,
	}, log.New(ioDiscard{}, "", 0))
	if err := service.LoadCache(); err != nil {
		t.Fatalf("signed LKG should survive a prolonged outage: %v", err)
	}
	got, ok := service.Bundle()
	if !ok || got.Version != cached.Bundle.Version {
		t.Fatalf("expected the signed LKG to remain routable, ok=%v bundle=%+v", ok, got)
	}
	if status := service.Status(); status.Healthy || !status.MaxStaleExceeded || status.RouteCount != 1 {
		t.Fatalf("prolonged-outage LKG must remain unhealthy but loaded: %+v", status)
	}
	route, ok, _ := service.routeForHost("demo.fugue.pro")
	if !ok || route.UpstreamURL == "" {
		t.Fatalf("expected loaded LKG route to be selectable, ok=%v route=%+v", ok, route)
	}
}

func TestSyncErrorsAndLogsRedactEdgeToken(t *testing.T) {
	t.Parallel()

	const secret = "edge-secret"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "bad token "+r.URL.Query().Get("token"), http.StatusInternalServerError)
	}))
	defer server.Close()

	var logs bytes.Buffer
	service := NewService(config.EdgeConfig{
		APIURL:    server.URL,
		EdgeToken: secret,
		CachePath: filepath.Join(t.TempDir(), "routes-cache.json"),
	}, log.New(&logs, "", 0))
	err := service.SyncOnce(context.Background())
	if err == nil {
		t.Fatal("expected sync error")
	}
	if strings.Contains(err.Error(), secret) {
		t.Fatalf("sync error leaked token: %v", err)
	}
	status := service.Status()
	if strings.Contains(status.LastError, secret) {
		t.Fatalf("status leaked token: %+v", status)
	}
	service.logSyncFailure(err)
	if strings.Contains(logs.String(), secret) {
		t.Fatalf("log leaked token: %s", logs.String())
	}
}

func TestLoadCacheMissAndErrorMetrics(t *testing.T) {
	t.Parallel()

	cachePath := filepath.Join(t.TempDir(), "routes-cache.json")
	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
		CachePath: cachePath,
	}, log.New(ioDiscard{}, "", 0))

	if err := service.LoadCache(); err != nil {
		t.Fatalf("missing cache should not fail: %v", err)
	}
	metrics := renderMetrics(t, service)
	if !strings.Contains(metrics, `fugue_edge_cache_load_total{result="miss"} 1`) {
		t.Fatalf("expected cache miss metric, got %s", metrics)
	}

	if err := os.WriteFile(cachePath, []byte("{"), 0o600); err != nil {
		t.Fatalf("write invalid cache: %v", err)
	}
	if err := service.LoadCache(); err == nil {
		t.Fatal("expected invalid cache to fail")
	}
	metrics = renderMetrics(t, service)
	if !strings.Contains(metrics, `fugue_edge_cache_load_total{result="error"} 1`) {
		t.Fatalf("expected cache error metric, got %s", metrics)
	}
}

func TestApplyCaddyConfigBuildsHostRoutesForBundle(t *testing.T) {
	t.Parallel()

	var loads []string
	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			t.Fatalf("read caddy config body: %v", err)
		}
		loads = append(loads, string(body))
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	bundle := testBundle("routegen_caddy")
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	bundle.Routes = append(bundle.Routes, custom)

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        admin.URL,
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: ":7833",
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply unchanged caddy config: %v", err)
	}
	equivalentBundle := bundle
	equivalentBundle.Version = "routegen_caddy_equivalent"
	equivalentBundle.Generation = "routegen_caddy_equivalent"
	if err := service.applyCaddyConfig(context.Background(), equivalentBundle); err != nil {
		t.Fatalf("apply semantically equivalent caddy config: %v", err)
	}
	if len(loads) != 1 {
		t.Fatalf("expected route-only bundle generation change not to reload caddy, got %d loads", len(loads))
	}
	adminURL, err := url.Parse(admin.URL)
	if err != nil {
		t.Fatalf("parse admin url: %v", err)
	}
	for _, want := range []string{
		`"listen":"` + adminURL.Host + `"`,
		`"listen":["127.0.0.1:18080"]`,
		`"automatic_https":{"disable":true}`,
		`"host":["demo.fugue.pro"]`,
		`"host":["www.customer.com"]`,
		`"dial":"127.0.0.1:7833"`,
		`"fugue_route_host":"demo.fugue.pro"`,
		`"fugue_route_host":"www.customer.com"`,
		`"X-Fugue-Edge-Route-Host":["{http.vars.fugue_route_host}"]`,
		`"default_logger_name":"fugue_edge_access"`,
		`"include":["http.log.access.fugue_edge_access"]`,
	} {
		if !strings.Contains(loads[0], want) {
			t.Fatalf("caddy config missing %q:\n%s", want, loads[0])
		}
	}
	status := service.Status()
	if status.CaddyAppliedVersion != "routegen_caddy_equivalent" || status.CaddyTLSMode != caddyTLSModeOff || status.CaddyLastError != "" {
		t.Fatalf("unexpected caddy status: %+v", status)
	}
	metrics := renderMetrics(t, service)
	if !strings.Contains(metrics, `fugue_edge_caddy_config_apply_total{result="success"} 1`) ||
		!strings.Contains(metrics, `fugue_edge_caddy_routes 2`) {
		t.Fatalf("expected caddy apply metrics, got %s", metrics)
	}
}

func TestCaddyConfigSignatureTracksHostsNotRouteGeneration(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18443",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))
	bundle := testBundle("routegen_signature_one")
	first, err := service.caddyConfigSignature(bundle)
	if err != nil {
		t.Fatalf("first signature: %v", err)
	}
	bundle.Version = "routegen_signature_two"
	bundle.Generation = "routegen_signature_two"
	bundle.Routes[0].RouteGeneration = "routegen_route_two"
	second, err := service.caddyConfigSignature(bundle)
	if err != nil {
		t.Fatalf("equivalent signature: %v", err)
	}
	if first != second {
		t.Fatalf("route-only generation change altered caddy signature: first=%s second=%s", first, second)
	}

	additional := bundle.Routes[0]
	additional.Hostname = "second.example.com"
	bundle.Routes = append(bundle.Routes, additional)
	third, err := service.caddyConfigSignature(bundle)
	if err != nil {
		t.Fatalf("host-changing signature: %v", err)
	}
	if third == second {
		t.Fatal("host set change did not alter caddy signature")
	}
}

func TestBuildCaddyConfigRedactsSensitiveAccessLogHeaders(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	configBody, _, err := service.buildCaddyConfig(testBundle("routegen_caddy_redact"))
	if err != nil {
		t.Fatalf("build caddy config: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(configBody, &parsed); err != nil {
		t.Fatalf("decode caddy config: %v", err)
	}
	logging := parsed["logging"].(map[string]any)
	logs := logging["logs"].(map[string]any)
	access := logs["fugue_edge_access"].(map[string]any)
	encoder := access["encoder"].(map[string]any)
	if encoder["format"] != "filter" {
		t.Fatalf("expected filter encoder, got %#v", encoder)
	}
	fields := encoder["fields"].(map[string]any)
	for _, header := range []string{
		"request>headers>Authorization",
		"request>headers>Cookie",
		"request>headers>Proxy-Authorization",
		"request>headers>X-Tailscale-Handshake",
	} {
		filter, ok := fields[header].(map[string]any)
		if !ok || filter["filter"] != "delete" {
			t.Fatalf("expected %s to be deleted by access log filter, got %#v", header, fields[header])
		}
	}
}

func TestApplyCaddyConfigWarmsPlatformHost(t *testing.T) {
	t.Parallel()

	var loads int
	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		loads++
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	bundle := testBundle("routegen_caddy_warmup")
	platformDomain := bundle.Routes[0]
	platformDomain.Hostname = "www.fugue.pro"
	platformDomain.RouteKind = model.EdgeRouteKindPlatformDomain
	platformDomain.RouteGeneration = "routegen_platform_domain"
	bundle.Routes = append(bundle.Routes, platformDomain)
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	bundle.Routes = append(bundle.Routes, custom)

	var warmups []string
	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		ListenAddr:           "127.0.0.1:7832",
		CaddyEnabled:         true,
		CaddyAdminURL:        admin.URL,
		CaddyListenAddr:      ":18443",
		CaddyTLSMode:         caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr: ":7833",
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.caddyWarmup = func(_ context.Context, addr, host string) error {
		warmups = append(warmups, addr+"|"+host)
		return nil
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if loads != 1 {
		t.Fatalf("expected one caddy config load, got %d", loads)
	}
	if got, want := fmt.Sprint(warmups), "[127.0.0.1:18443|demo.fugue.pro 127.0.0.1:18443|www.customer.com 127.0.0.1:18443|www.fugue.pro]"; got != want {
		t.Fatalf("unexpected warmups: got %s want %s", got, want)
	}
	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply unchanged caddy config: %v", err)
	}
	if loads != 1 || len(warmups) != 3 {
		t.Fatalf("expected unchanged config not to reload or rewarm, got loads=%d warmups=%v", loads, warmups)
	}
	metrics := renderMetrics(t, service)
	if !strings.Contains(metrics, `fugue_edge_caddy_tls_warmup_total{result="success"} 1`) ||
		!strings.Contains(metrics, `fugue_edge_caddy_tls_warmup_total{result="error"} 0`) {
		t.Fatalf("expected caddy warmup metrics, got %s", metrics)
	}
}

func TestCaddyWarmupOnlyTargetsCurrentEdgeGroup(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_caddy_group_warmup")
	local := bundle.Routes[0]
	local.Hostname = "de.fugue.pro"
	local.EdgeGroupID = "edge-group-country-de"
	remote := bundle.Routes[0]
	remote.Hostname = "us.fugue.pro"
	remote.EdgeGroupID = "edge-group-country-us"
	bundle.Routes = []model.EdgeRouteBinding{local, remote}

	service := NewService(config.EdgeConfig{
		EdgeGroupID:          "edge-group-country-de",
		CaddyEnabled:         true,
		CaddyTLSMode:         caddyTLSModePublicOnDemand,
		CaddyListenAddr:      ":18443",
		CaddyProxyListenAddr: ":7833",
	}, log.New(ioDiscard{}, "", 0))

	if got, want := fmt.Sprint(service.caddyWarmupHosts(bundle)), "[de.fugue.pro]"; got != want {
		t.Fatalf("warmup targets crossed edge-group boundary: got %s want %s", got, want)
	}
}

func TestApplyCaddyConfigMaintainsVerifiedDisabledCustomDomainTLS(t *testing.T) {
	t.Parallel()

	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	var apiCalls int
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiCalls++
		switch r.Method {
		case http.MethodGet:
			w.WriteHeader(http.StatusNotFound)
		case http.MethodPost:
			var report map[string]string
			if json.NewDecoder(r.Body).Decode(&report) != nil || report["tls_status"] != "ready" || report["hostname"] != "disabled.customer.com" || report["certificate_pem"] == "" {
				t.Error("renewed TLS report missing")
			}
			w.WriteHeader(http.StatusOK)
		default:
			t.Error("unexpected TLS request")
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer api.Close()

	bundle := testBundle("routegen_disabled_custom_tls")
	custom := bundle.Routes[0]
	custom.Hostname = "disabled.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	custom.Status = model.EdgeRouteStatusDisabled
	custom.StatusReason = "desired replicas is 0"
	custom.UpstreamURL = ""
	bundle.Routes = []model.EdgeRouteBinding{custom}
	bundle.TLSAllowlist = []model.EdgeTLSAllowlistEntry{{
		Hostname:  custom.Hostname,
		AppID:     custom.AppID,
		TenantID:  custom.TenantID,
		Status:    model.AppDomainStatusVerified,
		TLSStatus: model.AppDomainTLSStatusReady,
	}}

	var warmups int
	service := NewService(config.EdgeConfig{
		APIURL:                api.URL,
		EdgeToken:             "edge-secret",
		EdgeGroupID:           "edge-group-default",
		ListenAddr:            "127.0.0.1:7832",
		CaddyEnabled:          true,
		CaddyAdminURL:         admin.URL,
		CaddyListenAddr:       ":18443",
		CaddyTLSMode:          caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:  ":7833",
		CaddyDataDir:          t.TempDir(),
		CaddySharedTLSEnabled: true,
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	cert, key := testCaddyTLSKeyPair(t, custom.Hostname)
	service.caddyWarmup = func(_ context.Context, _ string, host string) error {
		warmups++
		if host != custom.Hostname {
			t.Fatal("wrong renewal hostname")
		}
		writeLocalCaddyTLSBundle(t, service.Config.CaddyDataDir, host, cert, key, `{}`)
		return nil
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if warmups != 1 || apiCalls != 2 {
		t.Fatalf("verified stopped domain must renew/report TLS, got warmups=%d api_calls=%d", warmups, apiCalls)
	}
	if bundle.Routes[0].Status != model.EdgeRouteStatusDisabled || bundle.Routes[0].UpstreamURL != "" {
		t.Fatal("TLS renewal re-enabled origin")
	}
}

func TestApplyCaddyConfigDoesNotRepeatSharedTLSSyncForUnchangedBundle(t *testing.T) {
	t.Parallel()

	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	var bundleFetches int
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bundleFetches++
		w.WriteHeader(http.StatusNotFound)
	}))
	defer api.Close()

	bundle := testBundle("routegen_shared_tls_once")
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	bundle.Routes = []model.EdgeRouteBinding{custom}

	service := NewService(config.EdgeConfig{
		APIURL:                api.URL,
		EdgeToken:             "edge-secret",
		EdgeGroupID:           "edge-group-default",
		ListenAddr:            "127.0.0.1:7832",
		CaddyEnabled:          true,
		CaddyAdminURL:         admin.URL,
		CaddyListenAddr:       ":18443",
		CaddyTLSMode:          caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:  ":7833",
		CaddyDataDir:          t.TempDir(),
		CaddySharedTLSEnabled: true,
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.caddyWarmup = func(context.Context, string, string) error { return nil }

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply unchanged caddy config: %v", err)
	}
	if bundleFetches != 1 {
		t.Fatalf("expected one shared TLS fetch for unchanged bundle, got %d", bundleFetches)
	}
}

func TestApplyCaddyConfigWarmsPendingCustomDomainAndReportsReady(t *testing.T) {
	t.Parallel()

	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	dataDir := t.TempDir()
	certPEM, keyPEM := testCaddyTLSKeyPair(t, "www.customer.com")
	writeLocalCaddyTLSBundle(t, dataDir, "www.customer.com", certPEM, keyPEM, `{"issuer":"test"}`)

	var reports []map[string]string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/edge/domains/www.customer.com/tls-bundle":
			w.WriteHeader(http.StatusNotFound)
			return
		case r.Method == http.MethodPost && r.URL.Path == "/v1/edge/domains/tls-report":
		default:
			t.Fatalf("unexpected API request %s %s", r.Method, r.URL.Path)
		}
		if got := r.URL.Query().Get("token"); got != "edge-secret" {
			t.Fatalf("unexpected edge token %q", got)
		}
		var report map[string]string
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Fatalf("decode TLS report: %v", err)
		}
		reports = append(reports, report)
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()

	bundle := testBundle("routegen_custom_tls_warmup")
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	custom.Status = model.EdgeRouteStatusUnavailable
	custom.StatusReason = "custom domain ownership or TLS verification is pending"
	custom.UpstreamURL = ""
	custom.RouteGeneration = "routegen_custom_domain"
	bundle.Routes = []model.EdgeRouteBinding{custom}
	bundle.TLSAllowlist = []model.EdgeTLSAllowlistEntry{
		{
			Hostname:  "www.customer.com",
			AppID:     "app_demo",
			TenantID:  "tenant_demo",
			Status:    model.AppDomainStatusVerified,
			TLSStatus: model.AppDomainTLSStatusPending,
		},
	}

	var warmups []string
	service := NewService(config.EdgeConfig{
		APIURL:                api.URL,
		EdgeToken:             "edge-secret",
		EdgeGroupID:           "edge-group-default",
		ListenAddr:            "127.0.0.1:7832",
		CaddyEnabled:          true,
		CaddyAdminURL:         admin.URL,
		CaddyListenAddr:       ":18443",
		CaddyTLSMode:          caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:  ":7833",
		CaddyDataDir:          dataDir,
		CaddySharedTLSEnabled: true,
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.caddyWarmup = func(_ context.Context, addr, host string) error {
		warmups = append(warmups, addr+"|"+host)
		return nil
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if got, want := fmt.Sprint(warmups), "[127.0.0.1:18443|www.customer.com]"; got != want {
		t.Fatalf("unexpected warmups: got %s want %s", got, want)
	}
	if len(reports) != 1 {
		t.Fatalf("expected one TLS report, got %d reports=%v", len(reports), reports)
	}
	if reports[0]["hostname"] != "www.customer.com" || reports[0]["tls_status"] != model.AppDomainTLSStatusReady || reports[0]["tls_last_message"] != "" {
		t.Fatalf("unexpected TLS report: %+v", reports[0])
	}
	if reports[0]["certificate_pem"] != certPEM || reports[0]["private_key_pem"] != keyPEM {
		t.Fatalf("expected TLS report to include local Caddy certificate bundle, got %+v", reports[0])
	}
	if reports[0]["issuer_storage"] != defaultCaddyIssuerStorage {
		t.Fatalf("expected TLS report issuer storage %q, got %+v", defaultCaddyIssuerStorage, reports[0])
	}
}

func TestApplyCaddyConfigBackfillsSharedCertificateForReadyCustomDomain(t *testing.T) {
	t.Parallel()

	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	dataDir := t.TempDir()
	certPEM, keyPEM := testCaddyTLSKeyPair(t, "www.customer.com")
	writeLocalCaddyTLSBundle(t, dataDir, "www.customer.com", certPEM, keyPEM, `{"issuer":"test"}`)

	var reports []map[string]string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/v1/edge/domains/www.customer.com/tls-bundle":
			w.WriteHeader(http.StatusNotFound)
			return
		case r.Method == http.MethodPost && r.URL.Path == "/v1/edge/domains/tls-report":
		default:
			t.Fatalf("unexpected API request %s %s", r.Method, r.URL.Path)
		}
		if got := r.URL.Query().Get("token"); got != "edge-secret" {
			t.Fatalf("unexpected edge token %q", got)
		}
		var report map[string]string
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Fatalf("decode TLS report: %v", err)
		}
		reports = append(reports, report)
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()

	bundle := testBundle("routegen_custom_tls_backfill")
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	custom.RouteGeneration = "routegen_custom_domain"
	bundle.Routes = []model.EdgeRouteBinding{custom}
	bundle.TLSAllowlist = []model.EdgeTLSAllowlistEntry{
		{
			Hostname:  "www.customer.com",
			AppID:     "app_demo",
			TenantID:  "tenant_demo",
			Status:    model.AppDomainStatusVerified,
			TLSStatus: model.AppDomainTLSStatusReady,
		},
	}

	var warmups []string
	service := NewService(config.EdgeConfig{
		APIURL:                api.URL,
		EdgeToken:             "edge-secret",
		EdgeGroupID:           "edge-group-default",
		ListenAddr:            "127.0.0.1:7832",
		CaddyEnabled:          true,
		CaddyAdminURL:         admin.URL,
		CaddyListenAddr:       ":18443",
		CaddyTLSMode:          caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:  ":7833",
		CaddyDataDir:          dataDir,
		CaddySharedTLSEnabled: true,
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.caddyWarmup = func(_ context.Context, addr, host string) error {
		warmups = append(warmups, addr+"|"+host)
		return nil
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if got, want := fmt.Sprint(warmups), "[127.0.0.1:18443|www.customer.com]"; got != want {
		t.Fatalf("unexpected warmups: got %s want %s", got, want)
	}
	if len(reports) != 1 {
		t.Fatalf("expected one TLS report, got %d reports=%v", len(reports), reports)
	}
	if reports[0]["hostname"] != "www.customer.com" || reports[0]["tls_status"] != model.AppDomainTLSStatusReady || reports[0]["tls_last_message"] != "" {
		t.Fatalf("unexpected TLS report: %+v", reports[0])
	}
	if reports[0]["certificate_pem"] != certPEM || reports[0]["private_key_pem"] != keyPEM {
		t.Fatalf("expected TLS report to include local Caddy certificate bundle, got %+v", reports[0])
	}
}

func TestApplyCaddyConfigDoesNotDowngradeReadyCustomDomainOnWarmupFailure(t *testing.T) {
	t.Parallel()

	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	var reports []map[string]string
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/v1/edge/domains/tls-report" {
			t.Fatalf("unexpected API request %s %s", r.Method, r.URL.Path)
		}
		var report map[string]string
		if err := json.NewDecoder(r.Body).Decode(&report); err != nil {
			t.Fatalf("decode TLS report: %v", err)
		}
		reports = append(reports, report)
		w.WriteHeader(http.StatusOK)
	}))
	defer api.Close()

	bundle := testBundle("routegen_custom_tls_no_downgrade")
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	custom.RouteGeneration = "routegen_custom_domain"
	bundle.Routes = []model.EdgeRouteBinding{custom}
	bundle.TLSAllowlist = []model.EdgeTLSAllowlistEntry{
		{
			Hostname:  "www.customer.com",
			AppID:     "app_demo",
			TenantID:  "tenant_demo",
			Status:    model.AppDomainStatusVerified,
			TLSStatus: model.AppDomainTLSStatusReady,
		},
	}

	service := NewService(config.EdgeConfig{
		APIURL:               api.URL,
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		ListenAddr:           "127.0.0.1:7832",
		CaddyEnabled:         true,
		CaddyAdminURL:        admin.URL,
		CaddyListenAddr:      ":18443",
		CaddyTLSMode:         caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr: ":7833",
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.caddyWarmup = func(context.Context, string, string) error {
		return errors.New("warmup failed")
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if len(reports) != 0 {
		t.Fatalf("expected ready custom domain not to be downgraded on warmup failure, got reports=%v", reports)
	}
}

func TestApplyCaddyConfigInstallsSharedCustomDomainCertificate(t *testing.T) {
	t.Parallel()
	certPEM, keyPEM := testCaddyTLSKeyPair(t, "www.customer.com")

	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1/edge/domains/www.customer.com/tls-bundle" {
			t.Fatalf("unexpected API request %s %s", r.Method, r.URL.Path)
		}
		if got := r.URL.Query().Get("token"); got != "edge-secret" {
			t.Fatalf("unexpected edge token %q", got)
		}
		if err := json.NewEncoder(w).Encode(map[string]any{
			"certificate": caddyTLSCertificateBundle{
				CertificatePEM: certPEM,
				PrivateKeyPEM:  keyPEM,
				MetadataJSON:   `{"issuer":"shared"}`,
				IssuerStorage:  defaultCaddyIssuerStorage,
			},
		}); err != nil {
			t.Fatalf("encode shared TLS bundle: %v", err)
		}
	}))
	defer api.Close()

	bundle := testBundle("routegen_custom_tls_sync")
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	custom.RouteGeneration = "routegen_custom_domain"
	bundle.Routes = []model.EdgeRouteBinding{custom}
	bundle.TLSAllowlist = nil

	dataDir := t.TempDir()
	var warmups []string
	service := NewService(config.EdgeConfig{
		APIURL:                api.URL,
		EdgeToken:             "edge-secret",
		EdgeGroupID:           "edge-group-default",
		ListenAddr:            "127.0.0.1:7832",
		CaddyEnabled:          true,
		CaddyAdminURL:         admin.URL,
		CaddyListenAddr:       ":18443",
		CaddyTLSMode:          caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:  ":7833",
		CaddyDataDir:          dataDir,
		CaddySharedTLSEnabled: true,
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.caddyWarmup = func(_ context.Context, addr, host string) error {
		warmups = append(warmups, addr+"|"+host)
		return nil
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if got, want := fmt.Sprint(warmups), "[127.0.0.1:18443|www.customer.com]"; got != want {
		t.Fatalf("unexpected warmups: got %s want %s", got, want)
	}
	hostDir := filepath.Join(dataDir, "certificates", defaultCaddyIssuerStorage, "www.customer.com")
	for _, item := range []struct {
		Path string
		Want string
	}{
		{Path: filepath.Join(hostDir, "www.customer.com.crt"), Want: certPEM + "\n"},
		{Path: filepath.Join(hostDir, "www.customer.com.key"), Want: keyPEM + "\n"},
		{Path: filepath.Join(hostDir, "www.customer.com.json"), Want: `{"issuer":"shared"}` + "\n"},
	} {
		data, err := os.ReadFile(item.Path)
		if err != nil {
			t.Fatalf("read installed cert file %s: %v", item.Path, err)
		}
		if string(data) != item.Want {
			t.Fatalf("unexpected installed file %s content %q", item.Path, string(data))
		}
	}
}

func TestSyncSharedCaddyTLSCertificatesSkipsUnchangedInstall(t *testing.T) {
	t.Parallel()
	certPEM, keyPEM := testCaddyTLSKeyPair(t, "www.customer.com")

	var apiCalls int
	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		apiCalls++
		if r.Method != http.MethodGet || r.URL.Path != "/v1/edge/domains/www.customer.com/tls-bundle" {
			t.Fatalf("unexpected API request %s %s", r.Method, r.URL.Path)
		}
		if err := json.NewEncoder(w).Encode(map[string]any{
			"certificate": caddyTLSCertificateBundle{
				CertificatePEM: certPEM,
				PrivateKeyPEM:  keyPEM,
				MetadataJSON:   `{"issuer":"shared"}`,
				IssuerStorage:  defaultCaddyIssuerStorage,
			},
		}); err != nil {
			t.Fatalf("encode shared TLS bundle: %v", err)
		}
	}))
	defer api.Close()

	var logs bytes.Buffer
	service := NewService(config.EdgeConfig{
		APIURL:                api.URL,
		EdgeToken:             "edge-secret",
		CaddyDataDir:          t.TempDir(),
		CaddySharedTLSEnabled: true,
	}, log.New(&logs, "", 0))

	for range 2 {
		if err := service.syncSharedCaddyTLSCertificates(context.Background(), []string{"www.customer.com"}); err != nil {
			t.Fatalf("sync shared TLS certificate: %v", err)
		}
	}
	if apiCalls != 2 {
		t.Fatalf("expected shared TLS certificate to be fetched twice, got %d", apiCalls)
	}
	if installs := strings.Count(logs.String(), "shared TLS certificate installed"); installs != 1 {
		t.Fatalf("expected unchanged shared TLS certificate to be installed once, got %d logs=%q", installs, logs.String())
	}
}

func TestInstallSharedCaddyTLSCertificateAtomicallyReplacesDirectory(t *testing.T) {
	t.Parallel()

	dataDir := t.TempDir()
	writeLocalCaddyTLSBundle(t, dataDir, "www.customer.com", "old-cert", "old-key", `{"issuer":"old"}`)
	certPEM, keyPEM := testCaddyTLSKeyPair(t, "www.customer.com")
	service := NewService(config.EdgeConfig{CaddyDataDir: dataDir, CaddySharedTLSEnabled: true}, log.New(io.Discard, "", 0))
	installed, err := service.installSharedCaddyTLSCertificate("www.customer.com", caddyTLSCertificateBundle{
		CertificatePEM: certPEM,
		PrivateKeyPEM:  keyPEM,
		MetadataJSON:   `{"issuer":"new"}`,
		IssuerStorage:  defaultCaddyIssuerStorage,
	})
	if err != nil || !installed {
		t.Fatalf("atomic shared TLS install: installed=%t err=%v", installed, err)
	}
	got, err := service.readLocalCaddyTLSCertificate("www.customer.com")
	if err != nil {
		t.Fatalf("read atomically installed shared TLS certificate: %v", err)
	}
	if got.CertificatePEM != certPEM || got.PrivateKeyPEM != keyPEM || got.MetadataJSON != `{"issuer":"new"}` {
		t.Fatalf("atomic shared TLS install exposed mixed content: %+v", got)
	}
	matches, err := filepath.Glob(filepath.Join(dataDir, "certificates", defaultCaddyIssuerStorage, ".fugue-tls-www.customer.com-*"))
	if err != nil || len(matches) != 0 {
		t.Fatalf("atomic shared TLS install left staging directories: matches=%v err=%v", matches, err)
	}
}

func TestInstallSharedCaddyTLSCertificateRejectsIssuerPathTraversal(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{CaddyDataDir: t.TempDir(), CaddySharedTLSEnabled: true}, log.New(io.Discard, "", 0))
	installed, err := service.installSharedCaddyTLSCertificate("www.customer.com", caddyTLSCertificateBundle{
		CertificatePEM: "cert",
		PrivateKeyPEM:  "key",
		MetadataJSON:   `{}`,
		IssuerStorage:  "../escape",
	})
	if err == nil || installed {
		t.Fatalf("issuer path traversal was accepted: installed=%t err=%v", installed, err)
	}
}

func TestInstallSharedCaddyTLSCertificateRejectsHostnamePathTraversal(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{CaddyDataDir: t.TempDir(), CaddySharedTLSEnabled: true}, log.New(io.Discard, "", 0))
	installed, err := service.installSharedCaddyTLSCertificate("../escape", caddyTLSCertificateBundle{
		CertificatePEM: "cert", PrivateKeyPEM: "key", MetadataJSON: `{}`, IssuerStorage: defaultCaddyIssuerStorage,
	})
	if err == nil || installed {
		t.Fatalf("hostname path traversal reached Caddy storage: installed=%t err=%v", installed, err)
	}
}

func TestWarmupReleasesItsOwnIdleConnection(t *testing.T) {
	closed := make(chan struct{}, 1)
	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "ok")
	}))
	origin.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			select {
			case closed <- struct{}{}:
			default:
			}
		}
	}
	origin.Start()
	defer origin.Close()
	s := NewService(config.EdgeConfig{CacheWarmupTimeout: time.Second}, log.New(io.Discard, "", 0))
	report, err := s.warmupEdgeCacheHost(context.Background(), origin.Listener.Addr().String(), "http", "warmup.fixture.test")
	if err != nil || report.DiscoveryRequests == 0 {
		t.Fatalf("host warmup = %+v, %v", report, err)
	}
	select {
	case <-closed:
	case <-time.After(2 * time.Second):
		t.Fatal("completed host warmup kept its private transport open")
	}
}

func TestApplyCaddyConfigWarmsHTTPAssetCache(t *testing.T) {
	t.Parallel()

	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	bundle := testBundle("routegen_cache_warmup")
	bundle.Routes[0].CachePolicyID = "static-assets-immutable-v1"
	bundle.Routes[0].CacheNamespace = "app_demo_deploy_1"

	var requests []string
	service := NewService(config.EdgeConfig{
		APIURL:                "https://api.example.invalid",
		EdgeToken:             "edge-secret",
		EdgeGroupID:           "edge-group-default",
		ListenAddr:            "127.0.0.1:7832",
		CaddyEnabled:          true,
		CaddyAdminURL:         admin.URL,
		CaddyListenAddr:       "127.0.0.1:18080",
		CaddyTLSMode:          caddyTLSModeOff,
		CaddyProxyListenAddr:  "127.0.0.1:7833",
		CacheWarmupEnabled:    true,
		CacheWarmupTimeout:    time.Second,
		CacheWarmupMaxTargets: 16,
		CacheWarmupMaxDepth:   2,
		AssetCacheMaxBytes:    1024 * 1024,
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.cacheWarmupClientFactory = func(_, _ string) *http.Client {
		return &http.Client{
			Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				if got := req.Header.Get(edgeCacheWarmupHeader); got != "1" {
					t.Errorf("warmup request missing internal marker: %q", got)
				}
				requests = append(requests, req.URL.Path+"|"+req.Header.Get("Accept-Encoding")+"|"+req.Header.Get(edgeCacheWarmupDiscoveryHeader))
				switch req.URL.Path {
				case "/":
					return warmupTestResponse(http.StatusOK, "text/html; charset=utf-8", `<!doctype html>
<link rel="stylesheet" href="/_next/static/chunks/app.css">
<script src="/_next/static/chunks/app.js"></script>
<link rel="preload" as="font" href="/_next/static/media/font.woff2">`), nil
				case "/_next/static/chunks/app.css":
					return warmupTestResponse(http.StatusOK, "text/css", `@font-face{font-family:test;src:url("../media/font2.woff2") format("woff2")}`), nil
				case "/_next/static/chunks/app.js":
					return warmupTestResponse(http.StatusOK, "application/javascript", `console.log("ok")`), nil
				case "/_next/static/media/font.woff2", "/_next/static/media/font2.woff2":
					return warmupTestResponse(http.StatusOK, "font/woff2", "font"), nil
				default:
					return warmupTestResponse(http.StatusNotFound, "text/plain", "missing"), nil
				}
			}),
			CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	wantRequests := []string{
		"/|identity|1",
		"/_next/static/chunks/app.css|identity|1",
		"/|br, gzip|",
		"/_next/static/chunks/app.css|br, gzip|",
		"/_next/static/chunks/app.js|br, gzip|",
		"/_next/static/media/font.woff2|br, gzip|",
		"/_next/static/media/font2.woff2|br, gzip|",
	}
	for _, want := range wantRequests {
		if countString(requests, want) == 0 {
			t.Fatalf("expected warmup request %q in %v", want, requests)
		}
	}

	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply unchanged caddy config: %v", err)
	}
	if count := countString(requests, "/|identity|1"); count != 1 {
		t.Fatalf("expected unchanged config not to rerun cache warmup, root discovery count=%d requests=%v", count, requests)
	}
	newDeployment := bundle
	newDeployment.Version = "routegen_cache_warmup_new_deployment"
	newDeployment.Generation = "routegen_cache_warmup_new_deployment"
	newDeployment.Routes[0].DeploymentGeneration = "deploygen_cache_warmup_new"
	newDeployment.Routes[0].CacheNamespace = "app_demo_deploy_2"
	if err := service.applyCaddyConfig(context.Background(), newDeployment); err != nil {
		t.Fatalf("apply new cache deployment: %v", err)
	}
	if count := countString(requests, "/|identity|1"); count != 2 {
		t.Fatalf("expected new deployment to rerun cache warmup without requiring caddy route reload, root discovery count=%d requests=%v", count, requests)
	}

	metrics := renderMetrics(t, service)
	if !strings.Contains(metrics, `fugue_edge_http_cache_warmup_total{result="success"} 2`) ||
		!strings.Contains(metrics, `fugue_edge_http_cache_warmup_total{result="error"} 0`) {
		t.Fatalf("expected cache warmup metrics, got %s", metrics)
	}
}

func TestInternalCacheWarmupDoesNotEnterBusinessQualityMetrics(t *testing.T) {
	t.Parallel()

	var originWarmupHeader string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		originWarmupHeader = r.Header.Get(edgeCacheWarmupHeader)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = io.WriteString(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_internal_warmup_metrics")
	bundle.Routes[0].UpstreamURL = backend.URL
	var logs bytes.Buffer
	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(&logs, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_internal_warmup_metrics"`, time.Now().UTC(), false)

	internal := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	internal.RemoteAddr = "127.0.0.1:41000"
	internal.Header.Set(edgeClientRemoteAddrHeader, "127.0.0.1:42000")
	internal.Header.Set(edgeCacheWarmupHeader, "1")
	internalResponse := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(internalResponse, internal)
	if internalResponse.Code != http.StatusOK {
		t.Fatalf("internal warmup status=%d body=%q", internalResponse.Code, internalResponse.Body.String())
	}
	internalLogs := logs.String()
	if !strings.Contains(internalLogs, "request_source=cache_warmup") {
		t.Fatalf("plain warmup request log is not explicitly sourced: %s", internalLogs)
	}
	if strings.Contains(internalLogs, `"event_type":"request_fact"`) {
		t.Fatalf("internal warmup emitted a request_fact consumed by quality/release gates: %s", internalLogs)
	}
	logs.Reset()

	forged := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	forged.RemoteAddr = "198.51.100.10:43000"
	forged.Header.Set(edgeClientRemoteAddrHeader, "127.0.0.1:44000")
	forged.Header.Set(edgeCacheWarmupHeader, "1")
	forgedResponse := httptest.NewRecorder()
	service.ProxyHandler().ServeHTTP(forgedResponse, forged)
	if forgedResponse.Code != http.StatusOK {
		t.Fatalf("forged warmup status=%d body=%q", forgedResponse.Code, forgedResponse.Body.String())
	}

	if originWarmupHeader != "" {
		t.Fatalf("internal warmup marker leaked to origin: %q", originWarmupHeader)
	}
	metrics := renderMetrics(t, service)
	want := `fugue_edge_route_requests_total 1`
	if !strings.Contains(metrics, want) {
		t.Fatalf("expected only the non-loopback forged request in business metrics; missing %q:\n%s", want, metrics)
	}
}

func TestApplyCaddyConfigReappliesWhenStaticTLSFilesChange(t *testing.T) {
	t.Parallel()

	var loads int
	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		loads++
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	tmpdir := t.TempDir()
	certFile := filepath.Join(tmpdir, "tls.crt")
	keyFile := filepath.Join(tmpdir, "tls.key")
	if err := os.WriteFile(certFile, []byte("cert-one"), 0o600); err != nil {
		t.Fatalf("write cert: %v", err)
	}
	if err := os.WriteFile(keyFile, []byte("key-one"), 0o600); err != nil {
		t.Fatalf("write key: %v", err)
	}

	var warmups int
	service := NewService(config.EdgeConfig{
		APIURL:                 "https://api.example.invalid",
		EdgeToken:              "edge-secret",
		EdgeGroupID:            "edge-group-default",
		ListenAddr:             "127.0.0.1:7832",
		CaddyEnabled:           true,
		CaddyAdminURL:          admin.URL,
		CaddyListenAddr:        ":18443",
		CaddyTLSMode:           caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:   ":7833",
		CaddyStaticTLSCertFile: certFile,
		CaddyStaticTLSKeyFile:  keyFile,
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.caddyWarmup = func(_ context.Context, _, _ string) error {
		warmups++
		return nil
	}

	bundle := testBundle("routegen_caddy_static_tls_reload")
	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config: %v", err)
	}
	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply unchanged caddy config: %v", err)
	}
	if loads != 1 || warmups != 1 {
		t.Fatalf("expected unchanged static TLS files not to reload or rewarm, got loads=%d warmups=%d", loads, warmups)
	}
	if err := os.WriteFile(certFile, []byte("cert-two"), 0o600); err != nil {
		t.Fatalf("rewrite cert: %v", err)
	}
	if err := service.applyCaddyConfig(context.Background(), bundle); err != nil {
		t.Fatalf("apply caddy config after cert update: %v", err)
	}
	if loads != 2 || warmups != 2 {
		t.Fatalf("expected static TLS file change to reload and rewarm, got loads=%d warmups=%d", loads, warmups)
	}
}

func TestSyncFailureReappliesCachedCaddyConfig(t *testing.T) {
	t.Parallel()

	var loads int
	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.URL.Path != "/load" {
			t.Fatalf("unexpected caddy admin request %s %s", r.Method, r.URL.Path)
		}
		loads++
		w.WriteHeader(http.StatusOK)
	}))
	defer admin.Close()

	api := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "invariant failed", http.StatusInternalServerError)
	}))
	defer api.Close()

	bundle := testBundle("routegen_cached_reapply")
	service := NewService(config.EdgeConfig{
		APIURL:               api.URL,
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        admin.URL,
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: ":7833",
	}, log.New(ioDiscard{}, "", 0))
	isolateParallelTestHTTPClient(t, service, admin)
	service.recordSyncSuccess(bundle, `"routegen_cached_reapply"`, time.Now().UTC(), false)
	service.recordCaddyApply(bundle.Version, 0, "", errors.New("apply caddy config: connect: connection refused"))

	if err := service.SyncOnce(context.Background()); err == nil {
		t.Fatal("expected route sync failure")
	}
	if loads != 1 {
		t.Fatalf("expected cached Caddy config to be replayed once, got %d loads", loads)
	}
	status := service.Status()
	if status.CaddyLastError != "" || status.CaddyAppliedVersion != bundle.Version {
		t.Fatalf("expected Caddy config to recover from cached bundle, got %+v", status)
	}
}

func TestBuildCaddyConfigSupportsInternalTLSCanary(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_tls")
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	bundle.Routes = append(bundle.Routes, custom)

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      ":18443",
		CaddyTLSMode:         caddyTLSModeInternal,
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	configBody, routeCount, err := service.buildCaddyConfig(bundle)
	if err != nil {
		t.Fatalf("build caddy config: %v", err)
	}
	if routeCount != 2 {
		t.Fatalf("expected 2 caddy routes, got %d", routeCount)
	}
	if strings.Contains(string(configBody), `"automatic_https":{"disable":true}`) {
		t.Fatalf("internal tls config should not disable automatic https:\n%s", configBody)
	}

	var parsed map[string]any
	if err := json.Unmarshal(configBody, &parsed); err != nil {
		t.Fatalf("decode caddy config: %v", err)
	}
	apps := parsed["apps"].(map[string]any)
	httpApp := apps["http"].(map[string]any)
	servers := httpApp["servers"].(map[string]any)
	server := servers["fugue_edge"].(map[string]any)
	policies := server["tls_connection_policies"].([]any)
	if len(policies) != 1 {
		t.Fatalf("expected one TLS connection policy, got %#v", policies)
	}
	tlsApp := apps["tls"].(map[string]any)
	automation := tlsApp["automation"].(map[string]any)
	automationPolicies := automation["policies"].([]any)
	if len(automationPolicies) != 1 {
		t.Fatalf("expected one TLS automation policy, got %#v", automationPolicies)
	}
	policy := automationPolicies[0].(map[string]any)
	subjects := policy["subjects"].([]any)
	if got := fmt.Sprint(subjects); got != "[demo.fugue.pro www.customer.com]" {
		t.Fatalf("unexpected TLS subjects: %s", got)
	}
	issuers := policy["issuers"].([]any)
	issuer := issuers[0].(map[string]any)
	if issuer["module"] != caddyTLSModeInternal {
		t.Fatalf("unexpected TLS issuer: %#v", issuer)
	}
}

func TestBuildCaddyConfigEnablesProxyProtocolBeforeTLS(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		APIURL:                         "https://api.example.invalid",
		EdgeToken:                      "edge-secret",
		EdgeGroupID:                    "edge-group-default",
		ListenAddr:                     ":7832",
		CaddyEnabled:                   true,
		CaddyAdminURL:                  "http://127.0.0.1:2019",
		CaddyListenAddr:                ":18443",
		CaddyTLSMode:                   caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:           "127.0.0.1:7833",
		CaddyProxyProtocolEnabled:      true,
		CaddyProxyProtocolTrustedCIDRs: []string{"127.0.0.1/32", "10.0.0.0/8"},
	}, log.New(ioDiscard{}, "", 0))

	configBody, _, err := service.buildCaddyConfig(testBundle("routegen_caddy_proxy_protocol"))
	if err != nil {
		t.Fatalf("build caddy config: %v", err)
	}
	var parsed map[string]any
	if err := json.Unmarshal(configBody, &parsed); err != nil {
		t.Fatalf("decode caddy config: %v", err)
	}
	apps := parsed["apps"].(map[string]any)
	httpApp := apps["http"].(map[string]any)
	servers := httpApp["servers"].(map[string]any)
	server := servers["fugue_edge"].(map[string]any)
	wrappers := server["listener_wrappers"].([]any)
	if len(wrappers) != 2 {
		t.Fatalf("expected proxy_protocol and tls listener wrappers, got %#v", wrappers)
	}
	proxyWrapper := wrappers[0].(map[string]any)
	if proxyWrapper["wrapper"] != "proxy_protocol" || proxyWrapper["fallback_policy"] != "USE" {
		t.Fatalf("unexpected proxy protocol wrapper: %#v", proxyWrapper)
	}
	if fmt.Sprint(proxyWrapper["allow"]) != "[127.0.0.1/32 10.0.0.0/8]" {
		t.Fatalf("unexpected proxy protocol allow list: %#v", proxyWrapper["allow"])
	}
	tlsWrapper := wrappers[1].(map[string]any)
	if tlsWrapper["wrapper"] != "tls" {
		t.Fatalf("expected tls wrapper after proxy_protocol, got %#v", tlsWrapper)
	}
}

func TestBuildCaddyConfigSkipsRouteAOnlyHosts(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_route_a_only_caddy")
	routeAOnly := bundle.Routes[0]
	routeAOnly.Hostname = "legacy.fugue.pro"
	routeAOnly.RoutePolicy = model.EdgeRoutePolicyRouteAOnly
	routeAOnly.RouteGeneration = "routegen_legacy"
	bundle.Routes = append(bundle.Routes, routeAOnly)

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	configBody, routeCount, err := service.buildCaddyConfig(bundle)
	if err != nil {
		t.Fatalf("build caddy config: %v", err)
	}
	if routeCount != 1 {
		t.Fatalf("expected only the opt-in route to be emitted, got %d", routeCount)
	}
	configText := string(configBody)
	if !strings.Contains(configText, `"host":["demo.fugue.pro"]`) {
		t.Fatalf("expected canary host in caddy config:\n%s", configText)
	}
	if strings.Contains(configText, "legacy.fugue.pro") {
		t.Fatalf("Route A-only host must not be emitted to caddy config:\n%s", configText)
	}
}

func TestBuildCaddyConfigIncludesDifferentEdgeGroupRoutes(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_edge_group_caddy")
	bundle.Routes[0].EdgeGroupID = "edge-group-country-us"
	bundle.Routes[0].RuntimeEdgeGroupID = "edge-group-country-us"
	bundle.Routes[0].PolicyEdgeGroupID = "edge-group-country-us"
	hkRoute := bundle.Routes[0]
	hkRoute.Hostname = "hk.fugue.pro"
	hkRoute.EdgeGroupID = "edge-group-country-hk"
	hkRoute.RuntimeEdgeGroupID = "edge-group-country-hk"
	hkRoute.PolicyEdgeGroupID = "edge-group-country-hk"
	hkRoute.RouteGeneration = "routegen_hk"
	remoteRuntimeRoute := bundle.Routes[0]
	remoteRuntimeRoute.Hostname = "remote-runtime.fugue.pro"
	remoteRuntimeRoute.RuntimeEdgeGroupID = "edge-group-country-hk"
	remoteRuntimeRoute.PolicyEdgeGroupID = "edge-group-country-us"
	remoteRuntimeRoute.RouteGeneration = "routegen_remote_runtime"
	bundle.Routes = append(bundle.Routes, hkRoute, remoteRuntimeRoute)

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-country-us",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	configBody, routeCount, err := service.buildCaddyConfig(bundle)
	if err != nil {
		t.Fatalf("build caddy config: %v", err)
	}
	if routeCount != 3 {
		t.Fatalf("expected all active host routes to be emitted, got %d", routeCount)
	}
	configText := string(configBody)
	if !strings.Contains(configText, `"host":["demo.fugue.pro"]`) {
		t.Fatalf("expected local edge group host in caddy config:\n%s", configText)
	}
	if !strings.Contains(configText, "hk.fugue.pro") {
		t.Fatalf("expected different edge group host in caddy config:\n%s", configText)
	}
	if !strings.Contains(configText, `"host":["remote-runtime.fugue.pro"]`) {
		t.Fatalf("expected nearest-edge fallback route to be emitted by serving edge group:\n%s", configText)
	}
}

func TestBuildCaddyConfigAddsNotFoundFallbackForUnmatchedHosts(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_fallback")
	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	configBody, routeCount, err := service.buildCaddyConfig(bundle)
	if err != nil {
		t.Fatalf("build caddy config: %v", err)
	}
	if routeCount != 1 {
		t.Fatalf("expected one emitted host route, got %d", routeCount)
	}
	configText := string(configBody)
	if !strings.Contains(configText, `"handler":"static_response"`) ||
		!strings.Contains(configText, `"status_code":404`) ||
		!strings.Contains(configText, "fugue route not found") {
		t.Fatalf("expected 404 fallback route in caddy config:\n%s", configText)
	}
}

func TestRouteForRequestPrefersLongestPathPrefix(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_path_prefix")
	apiRoute := bundle.Routes[0]
	apiRoute.PathPrefix = "/api"
	apiRoute.AppID = "app_api"
	apiRoute.UpstreamURL = "http://api.fg-tenant-demo.svc.cluster.local:8080"
	bundle.Routes = append(bundle.Routes, apiRoute)

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_path_prefix"`, time.Now().UTC(), false)

	route, ok, fallbackHit := service.routeForRequest("demo.fugue.pro", "/api/users")
	if !ok || fallbackHit {
		t.Fatalf("expected path-prefixed route without fallback, ok=%t fallback=%t route=%+v", ok, fallbackHit, route)
	}
	if route.AppID != "app_api" || route.PathPrefix != "/api" {
		t.Fatalf("expected /api route, got %+v", route)
	}

	rootRoute, ok, fallbackHit := service.routeForRequest("demo.fugue.pro", "/")
	if !ok || fallbackHit {
		t.Fatalf("expected root route without fallback, ok=%t fallback=%t route=%+v", ok, fallbackHit, rootRoute)
	}
	if rootRoute.AppID != "app_demo" || model.NormalizeAppRoutePathPrefix(rootRoute.PathPrefix) != "/" {
		t.Fatalf("expected root route, got %+v", rootRoute)
	}
}

func TestBuildCaddyConfigSupportsPublicOnDemandTLSCanary(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_public_tls")
	service := NewService(config.EdgeConfig{
		APIURL:                 "https://api.example.invalid",
		EdgeToken:              "edge-secret",
		EdgeGroupID:            "edge-group-default",
		ListenAddr:             ":7832",
		CaddyEnabled:           true,
		CaddyAdminURL:          "http://127.0.0.1:2019",
		CaddyListenAddr:        ":443",
		CaddyTLSMode:           caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr:   "127.0.0.1:7833",
		CaddyStaticTLSCertFile: "/etc/caddy/static-tls/tls.crt",
		CaddyStaticTLSKeyFile:  "/etc/caddy/static-tls/tls.key",
	}, log.New(ioDiscard{}, "", 0))

	configBody, routeCount, err := service.buildCaddyConfig(bundle)
	if err != nil {
		t.Fatalf("build caddy config: %v", err)
	}
	if routeCount != 1 {
		t.Fatalf("expected 1 caddy route, got %d", routeCount)
	}
	if strings.Contains(string(configBody), "edge-secret") {
		t.Fatalf("public on-demand caddy config must not contain edge token:\n%s", configBody)
	}

	var parsed map[string]any
	if err := json.Unmarshal(configBody, &parsed); err != nil {
		t.Fatalf("decode caddy config: %v", err)
	}
	apps := parsed["apps"].(map[string]any)
	httpApp := apps["http"].(map[string]any)
	servers := httpApp["servers"].(map[string]any)
	server := servers["fugue_edge"].(map[string]any)
	if fmt.Sprint(server["listen"]) != "[:443]" {
		t.Fatalf("unexpected caddy listen: %#v", server["listen"])
	}
	if policies := server["tls_connection_policies"].([]any); len(policies) != 1 {
		t.Fatalf("expected one TLS connection policy, got %#v", policies)
	}
	tlsApp := apps["tls"].(map[string]any)
	automation := tlsApp["automation"].(map[string]any)
	automationPolicies := automation["policies"].([]any)
	if len(automationPolicies) != 1 || automationPolicies[0].(map[string]any)["on_demand"] != true {
		t.Fatalf("expected on-demand TLS automation policy, got %#v", automationPolicies)
	}
	onDemand := automation["on_demand"].(map[string]any)
	permission := onDemand["permission"].(map[string]any)
	if permission["module"] != "http" || permission["endpoint"] != "http://127.0.0.1:7832/edge/tls/ask" {
		t.Fatalf("unexpected on-demand permission: %#v", permission)
	}
	certificates := tlsApp["certificates"].(map[string]any)
	loadFiles := certificates["load_files"].([]any)
	if len(loadFiles) != 1 {
		t.Fatalf("expected one static certificate load file entry, got %#v", loadFiles)
	}
	staticCert := loadFiles[0].(map[string]any)
	if staticCert["certificate"] != "/etc/caddy/static-tls/tls.crt" || staticCert["key"] != "/etc/caddy/static-tls/tls.key" {
		t.Fatalf("unexpected static certificate config: %#v", staticCert)
	}
}

func TestCaddyAdminURLMustBeLoopback(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://10.0.0.10:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	err := service.validateConfig()
	if err == nil || !strings.Contains(err.Error(), "localhost") {
		t.Fatalf("expected non-loopback caddy admin URL to be rejected, got %v", err)
	}
}

func TestCaddyModeRequiresEdgeGroupID(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	err := service.validateConfig()
	if err == nil || !strings.Contains(err.Error(), "FUGUE_EDGE_GROUP_ID") {
		t.Fatalf("expected caddy mode without edge group to be rejected, got %v", err)
	}
}

func TestTLSAskOnlyAllowsActiveBundleHosts(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_tls_ask")
	custom := bundle.Routes[0]
	custom.Hostname = "pending.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	custom.Status = model.EdgeRouteStatusUnavailable
	custom.StatusReason = "custom domain ownership or TLS verification is pending"
	custom.UpstreamURL = ""
	custom.RouteGeneration = "routegen_tls_ask_custom"
	bundle.Routes = append(bundle.Routes, custom)

	disabled := bundle.Routes[0]
	disabled.Hostname = "disabled.fugue.pro"
	disabled.Status = model.EdgeRouteStatusDisabled
	bundle.Routes = append(bundle.Routes, disabled)

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_tls_ask"`, now, false)

	for _, tc := range []struct {
		name string
		host string
		code int
	}{
		{name: "active", host: "demo.fugue.pro", code: http.StatusOK},
		{name: "pending custom domain", host: "pending.customer.com", code: http.StatusOK},
		{name: "unknown", host: "unknown.fugue.pro", code: http.StatusForbidden},
		{name: "disabled", host: "disabled.fugue.pro", code: http.StatusForbidden},
		{name: "missing", host: "", code: http.StatusBadRequest},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/edge/tls/ask?domain="+url.QueryEscape(tc.host), nil)
			recorder := httptest.NewRecorder()
			service.Handler().ServeHTTP(recorder, req)
			if recorder.Code != tc.code {
				t.Fatalf("expected %d, got %d body=%s", tc.code, recorder.Code, recorder.Body.String())
			}
		})
	}
}

func TestCaddyTLSModeMustBeKnown(t *testing.T) {
	t.Parallel()

	service := NewService(config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyTLSMode:         "public",
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}, log.New(ioDiscard{}, "", 0))

	err := service.validateConfig()
	if err == nil || !strings.Contains(err.Error(), "FUGUE_EDGE_CADDY_TLS_MODE") {
		t.Fatalf("expected unknown caddy tls mode to be rejected, got %v", err)
	}
}

func TestCaddyStaticTLSFilesMustBePairedAndRequireTLS(t *testing.T) {
	t.Parallel()

	base := config.EdgeConfig{
		APIURL:               "https://api.example.invalid",
		EdgeToken:            "edge-secret",
		EdgeGroupID:          "edge-group-default",
		CaddyEnabled:         true,
		CaddyAdminURL:        "http://127.0.0.1:2019",
		CaddyListenAddr:      "127.0.0.1:18080",
		CaddyTLSMode:         caddyTLSModePublicOnDemand,
		CaddyProxyListenAddr: "127.0.0.1:7833",
	}
	onlyCert := base
	onlyCert.CaddyStaticTLSCertFile = "/etc/caddy/static-tls/tls.crt"
	if err := NewService(onlyCert, log.New(ioDiscard{}, "", 0)).validateConfig(); err == nil || !strings.Contains(err.Error(), "must be configured together") {
		t.Fatalf("expected unpaired static TLS file to be rejected, got %v", err)
	}

	offTLS := base
	offTLS.CaddyTLSMode = caddyTLSModeOff
	offTLS.CaddyStaticTLSCertFile = "/etc/caddy/static-tls/tls.crt"
	offTLS.CaddyStaticTLSKeyFile = "/etc/caddy/static-tls/tls.key"
	if err := NewService(offTLS, log.New(ioDiscard{}, "", 0)).validateConfig(); err == nil || !strings.Contains(err.Error(), "requires FUGUE_EDGE_CADDY_TLS_MODE") {
		t.Fatalf("expected static TLS with TLS off to be rejected, got %v", err)
	}
}

func TestProxyHandlerRoutesPlatformAndCustomDomainsWithStreamingMetrics(t *testing.T) {
	t.Parallel()

	var uploadRemoteAddr string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Fugue-Edge-App-ID") != "app_demo" {
			t.Fatalf("expected app id header, got %q", r.Header.Get("X-Fugue-Edge-App-ID"))
		}
		switch r.URL.Path {
		case "/upload":
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Fatalf("read upload body: %v", err)
			}
			uploadRemoteAddr = r.RemoteAddr
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, "uploaded:%s:%s", r.Header.Get("X-Forwarded-Host"), body)
		case "/events":
			if r.RemoteAddr == uploadRemoteAddr {
				t.Errorf("streaming request reused an app Service origin connection: %s", r.RemoteAddr)
			}
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = fmt.Fprint(w, "data: ready\n\n")
			if flusher, ok := w.(http.Flusher); ok {
				flusher.Flush()
			}
		default:
			http.NotFound(w, r)
		}
	}))
	defer backend.Close()

	bundle := testBundle("routegen_proxy")
	bundle.Routes[0].UpstreamURL = backend.URL
	custom := bundle.Routes[0]
	custom.Hostname = "www.customer.com"
	custom.RouteKind = model.EdgeRouteKindCustomDomain
	custom.TLSPolicy = model.EdgeRouteTLSPolicyCustomDomain
	bundle.Routes = append(bundle.Routes, custom)

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_proxy"`, now, false)

	upload := httptest.NewRecorder()
	uploadReq := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/upload", strings.NewReader("payload"))
	service.ProxyHandler().ServeHTTP(upload, uploadReq)
	if upload.Code != http.StatusCreated || upload.Body.String() != "uploaded:demo.fugue.pro:payload" {
		t.Fatalf("unexpected upload response status=%d body=%q", upload.Code, upload.Body.String())
	}

	events := httptest.NewRecorder()
	eventsReq := httptest.NewRequest(http.MethodPost, "http://www.customer.com/events", strings.NewReader("payload"))
	eventsReq.Header.Set("Accept", "text/event-stream")
	service.ProxyHandler().ServeHTTP(events, eventsReq)
	if events.Code != http.StatusOK || !strings.Contains(events.Body.String(), "data: ready") {
		t.Fatalf("unexpected sse response status=%d body=%q", events.Code, events.Body.String())
	}

	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`fugue_edge_route_requests_total 2`,
		`fugue_edge_route_upload_requests_total 2`,
		`fugue_edge_route_sse_total 1`,
		`fugue_edge_route_streaming_total 1`,
		`fugue_edge_route_upstream_latency_seconds_count 2`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestProxyHandlerPreservesCaddyForwardedFor(t *testing.T) {
	t.Parallel()

	var gotForwardedFor string
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/whoami" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		gotForwardedFor = r.Header.Get("X-Forwarded-For")
		w.WriteHeader(http.StatusNoContent)
	}))
	defer backend.Close()

	bundle := testBundle("routegen_forwarded_for")
	bundle.Routes[0].UpstreamURL = backend.URL

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_forwarded_for"`, time.Now().UTC(), false)

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/whoami", nil)
	req.RemoteAddr = "127.0.0.1:54321"
	req.Header.Set("X-Forwarded-For", "203.0.113.250, 198.51.100.42")
	service.ProxyHandler().ServeHTTP(recorder, req)

	if recorder.Code != http.StatusNoContent {
		t.Fatalf("unexpected response status=%d body=%q", recorder.Code, recorder.Body.String())
	}
	if want := "198.51.100.42, 127.0.0.1"; gotForwardedFor != want {
		t.Fatalf("expected X-Forwarded-For %q, got %q", want, gotForwardedFor)
	}
}

func TestProxyHandlerCachesStaticAssets(t *testing.T) {
	t.Parallel()

	var upstreamHits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		if r.URL.Path != "/_next/static/chunks/app.js" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		w.Header().Set("Content-Type", "application/javascript")
		time.Sleep(10 * time.Millisecond)
		_, _ = fmt.Fprintf(w, "console.log(%d)", upstreamHits.Load())
	}))
	defer backend.Close()

	bundle := testBundle("routegen_cache")
	bundle.Routes[0].UpstreamURL = backend.URL
	bundle.Routes[0].CachePolicyID = "static-assets-immutable-v1"
	bundle.Routes[0].CacheNamespace = "app_demo_deploy_1"
	bundle.CachePolicies = []model.CachePolicy{
		{
			ID:                    "static-assets-immutable-v1",
			Kind:                  model.CachePolicyKindStaticAssets,
			PathPatterns:          []string{"/_next/static/*", "*.js"},
			MethodAllowlist:       []string{http.MethodGet, http.MethodHead},
			StatusAllowlist:       []int{http.StatusOK},
			TTLSeconds:            31536000,
			EdgeCacheControl:      "public, max-age=31536000, immutable",
			BypassOnAuthorization: true,
			VaryAllowlist:         []string{"Accept-Encoding"},
			PurgeMode:             model.CachePolicyPurgeModeGeneration,
		},
	}

	service := NewService(config.EdgeConfig{
		APIURL:             "https://api.example.invalid",
		EdgeToken:          "edge-secret",
		AssetCachePath:     filepath.Join(t.TempDir(), "http-cache"),
		AssetCacheMaxBytes: 1024 * 1024,
	}, log.New(ioDiscard{}, "", 0))
	if err := service.collectHTTPCache(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	service.recordSyncSuccess(bundle, `"routegen_cache"`, time.Now().UTC(), false)

	first := httptest.NewRecorder()
	firstReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/_next/static/chunks/app.js", nil)
	service.ProxyHandler().ServeHTTP(first, firstReq)
	if first.Code != http.StatusOK || first.Header().Get("X-Fugue-Cache") != "miss" {
		t.Fatalf("expected first request to miss cache, got status=%d cache=%q body=%q", first.Code, first.Header().Get("X-Fugue-Cache"), first.Body.String())
	}
	if timing := strings.Join(first.Header().Values("Server-Timing"), ","); !strings.Contains(timing, "fugue_cache_lookup") || !strings.Contains(timing, "fugue_origin_connect") || !strings.Contains(timing, "fugue_origin_ttfb") {
		t.Fatalf("expected first response to expose cache and origin timing, got %q", timing)
	}

	second := httptest.NewRecorder()
	secondReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/_next/static/chunks/app.js", nil)
	service.ProxyHandler().ServeHTTP(second, secondReq)
	if second.Code != http.StatusOK || second.Header().Get("X-Fugue-Cache") != "hit" {
		t.Fatalf("expected second request to hit cache, got status=%d cache=%q body=%q", second.Code, second.Header().Get("X-Fugue-Cache"), second.Body.String())
	}
	if timing := strings.Join(second.Header().Values("Server-Timing"), ","); !strings.Contains(timing, "fugue_cache_lookup") || strings.Contains(timing, "fugue_origin_connect") || strings.Contains(timing, "fugue_origin_ttfb") {
		t.Fatalf("expected cached response to expose only cache timing, got %q", timing)
	}
	if upstreamHits.Load() != 1 {
		t.Fatalf("expected one upstream hit after cache hit, got %d", upstreamHits.Load())
	}
	if first.Body.String() != second.Body.String() {
		t.Fatalf("cached response body changed: first=%q second=%q", first.Body.String(), second.Body.String())
	}

	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`fugue_edge_route_cache_total 2`,
		`fugue_edge_route_cache_lookup_duration_seconds_count 2`,
		`fugue_edge_route_origin_connect_duration_seconds_count 1`,
		`fugue_edge_route_origin_ttfb_seconds_count 1`,
		`fugue_edge_route_origin_total_duration_seconds_count 1`,
		`fugue_edge_route_response_write_duration_seconds_count 2`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestProxyHandlerReusesMeshOriginConnections(t *testing.T) {
	t.Parallel()

	var upstreamHits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHits.Add(1)
		w.Header().Set("Content-Type", "text/plain")
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_reuse")
	bundle.Routes[0].UpstreamURL = backend.URL
	bundle.Routes[0].UpstreamKind = model.EdgeRouteUpstreamKindMesh
	bundle.Routes[0].UpstreamScope = model.EdgeRouteUpstreamScopeMesh

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_reuse"`, time.Now().UTC(), false)

	first := httptest.NewRecorder()
	firstReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(first, firstReq)
	if first.Code != http.StatusOK || first.Body.String() != "ok" {
		t.Fatalf("unexpected first response status=%d body=%q", first.Code, first.Body.String())
	}
	if timing := strings.Join(first.Header().Values("Server-Timing"), ","); !strings.Contains(timing, "fugue_origin_connect") || !strings.Contains(timing, "fugue_origin_ttfb") {
		t.Fatalf("expected first response to include origin connect and TTFB timing, got %q", timing)
	}

	second := httptest.NewRecorder()
	secondReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(second, secondReq)
	if second.Code != http.StatusOK || second.Body.String() != "ok" {
		t.Fatalf("unexpected second response status=%d body=%q", second.Code, second.Body.String())
	}
	if timing := strings.Join(second.Header().Values("Server-Timing"), ","); strings.Contains(timing, "fugue_origin_connect") || !strings.Contains(timing, "fugue_origin_ttfb") {
		t.Fatalf("expected reused origin connection to skip connect timing and keep TTFB timing, got %q", timing)
	}
	if upstreamHits.Load() != 2 {
		t.Fatalf("expected both uncached requests to reach upstream, got %d", upstreamHits.Load())
	}

	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`fugue_edge_route_origin_connect_duration_seconds_count 1`,
		`fugue_edge_route_origin_ttfb_seconds_count 2`,
		`fugue_edge_route_origin_total_duration_seconds_count 2`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestDefaultEdgeProxyTransportKeepsConcurrentOriginConnectionsIdle(t *testing.T) {
	t.Parallel()

	transport, ok := newDefaultEdgeProxyTransport().(*http.Transport)
	if !ok {
		t.Fatalf("expected *http.Transport, got %T", transport)
	}
	defer transport.CloseIdleConnections()
	if transport.DisableKeepAlives {
		t.Fatal("edge origin transport must keep deployment-scoped connections reusable")
	}
	if transport.MaxIdleConns != edgeOriginMaxIdleConns || transport.MaxIdleConnsPerHost != edgeOriginMaxIdleConnsPerHost {
		t.Fatalf("unexpected origin idle pool bounds: total=%d per_host=%d", transport.MaxIdleConns, transport.MaxIdleConnsPerHost)
	}
}

func TestObservationWriterCapturesBodyOnlyWhenCacheCandidate(t *testing.T) {
	t.Parallel()

	uncached := newEdgeProxyObservationResponseWriter(httptest.NewRecorder(), time.Now(), &edgeProxyObservation{})
	if _, err := uncached.Write([]byte("uncached response")); err != nil {
		t.Fatalf("write uncached response: %v", err)
	}
	if len(uncached.body) != 0 {
		t.Fatalf("uncached response unexpectedly retained %d body bytes", len(uncached.body))
	}

	cacheCandidate := newEdgeProxyObservationResponseWriter(httptest.NewRecorder(), time.Now(), &edgeProxyObservation{})
	cacheCandidate.maxBytes = 4
	cacheCandidate.cacheDecision = &edgeHTTPCacheDecision{Cacheable: true}
	if _, err := cacheCandidate.Write([]byte("cache")); err != nil {
		t.Fatalf("write cache candidate: %v", err)
	}
	if got := string(cacheCandidate.body); got != "cach" || !cacheCandidate.overflow {
		t.Fatalf("unexpected bounded cache capture body=%q overflow=%t", got, cacheCandidate.overflow)
	}
}

func TestObservationWriterStopsCapturingWhenOriginDisallowsCache(t *testing.T) {
	t.Parallel()

	payload := bytes.Repeat([]byte("x"), 1024*1024)
	tests := []struct {
		name        string
		header      http.Header
		wantCapture bool
	}{
		{
			name: "no-store",
			header: http.Header{
				"Content-Type":  []string{"application/javascript"},
				"Cache-Control": []string{"no-store"},
			},
		},
		{
			name: "set-cookie",
			header: http.Header{
				"Content-Type": []string{"application/javascript"},
				"Set-Cookie":   []string{"session=private; HttpOnly"},
			},
		},
		{
			name: "cacheable",
			header: http.Header{
				"Content-Type":  []string{"application/javascript"},
				"Cache-Control": []string{"public, max-age=60"},
			},
			wantCapture: true,
		},
	}
	for _, test := range tests {
		test := test
		t.Run(test.name, func(t *testing.T) {
			service := NewService(config.EdgeConfig{}, log.New(ioDiscard{}, "", 0))
			service.proxyBase = roundTripFunc(func(req *http.Request) (*http.Response, error) {
				return &http.Response{
					StatusCode:    http.StatusOK,
					Header:        test.header.Clone(),
					Body:          io.NopCloser(bytes.NewReader(payload)),
					ContentLength: int64(len(payload)),
					Request:       req,
				}, nil
			})
			target, err := url.Parse("http://origin.example")
			if err != nil {
				t.Fatalf("parse target: %v", err)
			}
			decision := edgeHTTPCacheDecision{
				Enabled:   true,
				Cacheable: true,
				PolicyID:  "static-assets",
				Status:    edgeCacheStatusMiss,
				Policy:    model.CachePolicy{Kind: model.CachePolicyKindStaticAssets, StatusAllowlist: []int{http.StatusOK}},
			}
			observed := &edgeProxyObservation{}
			recorder := httptest.NewRecorder()
			writer := newEdgeProxyObservationResponseWriter(recorder, time.Now(), observed)
			writer.maxBytes = int64(len(payload) + 1)
			writer.cacheDecision = &decision
			proxy := service.newEdgeReverseProxy("demo.fugue.pro", target, model.EdgeRouteBinding{}, observed, false, &decision)
			proxy.ServeHTTP(writer, httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/app.js", nil))

			if recorder.Code != http.StatusOK || recorder.Body.Len() != len(payload) {
				t.Fatalf("client response changed: status=%d bytes=%d", recorder.Code, recorder.Body.Len())
			}
			if test.wantCapture {
				if len(writer.body) != len(payload) || !decision.Cacheable {
					t.Fatalf("cacheable response was not retained: captured=%d cacheable=%t", len(writer.body), decision.Cacheable)
				}
				return
			}
			if len(writer.body) != 0 || decision.Cacheable {
				t.Fatalf("non-cacheable response retained body: captured=%d cacheable=%t", len(writer.body), decision.Cacheable)
			}
		})
	}
}

func TestProxyHandlerDoesNotReuseMeshOriginConnectionAcrossDeploymentGenerations(t *testing.T) {
	t.Parallel()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		_, _ = fmt.Fprint(w, r.RemoteAddr)
	}))
	defer backend.Close()

	bundle := testBundle("routegen_origin_generation_1")
	bundle.Routes[0].UpstreamURL = backend.URL
	bundle.Routes[0].UpstreamKind = model.EdgeRouteUpstreamKindMesh
	bundle.Routes[0].UpstreamScope = model.EdgeRouteUpstreamScopeMesh
	bundle.Routes[0].DeploymentGeneration = "deploygen_origin_1"

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_origin_generation_1"`, time.Now().UTC(), false)

	proxyRequest := func() *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
		service.ProxyHandler().ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("unexpected proxy status=%d body=%q", recorder.Code, recorder.Body.String())
		}
		return recorder
	}

	first := proxyRequest()
	second := proxyRequest()
	firstOriginConnection := strings.TrimSpace(first.Body.String())
	secondOriginConnection := strings.TrimSpace(second.Body.String())
	if firstOriginConnection == "" || firstOriginConnection != secondOriginConnection {
		t.Fatalf("expected same-generation requests to reuse one origin connection, got first=%q second=%q", firstOriginConnection, secondOriginConnection)
	}
	if timing := strings.Join(second.Header().Values("Server-Timing"), ","); strings.Contains(timing, "fugue_origin_connect") {
		t.Fatalf("expected same-generation request to reuse its origin connection, got %q", timing)
	}

	service.proxyTransportMu.Lock()
	poolCount := len(service.proxyTransports)
	service.proxyTransportMu.Unlock()
	if poolCount != 1 {
		t.Fatalf("expected one active origin pool before rollout, got %d", poolCount)
	}

	bundle.Version = "routegen_origin_generation_2"
	bundle.Routes[0].DeploymentGeneration = "deploygen_origin_2"
	service.recordSyncSuccess(bundle, `"routegen_origin_generation_2"`, time.Now().UTC(), false)

	service.proxyTransportMu.Lock()
	poolCount = len(service.proxyTransports)
	service.proxyTransportMu.Unlock()
	if poolCount != 0 {
		t.Fatalf("expected rollout to retire the old generation pool, got %d pools", poolCount)
	}

	third := proxyRequest()
	thirdOriginConnection := strings.TrimSpace(third.Body.String())
	if thirdOriginConnection == "" || thirdOriginConnection == secondOriginConnection {
		t.Fatalf("expected new deployment generation to dial a new origin connection, got old=%q new=%q", secondOriginConnection, thirdOriginConnection)
	}
	if timing := strings.Join(third.Header().Values("Server-Timing"), ","); !strings.Contains(timing, "fugue_origin_connect") {
		t.Fatalf("expected first request in new generation to include origin connect timing, got %q", timing)
	}
}

func TestProxyHandlerCachesHTMLDocumentsWithShortTTL(t *testing.T) {
	t.Parallel()

	var upstreamHits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" && r.URL.Path != "/zh-CN" {
			t.Fatalf("unexpected path %s", r.URL.Path)
		}
		if r.Header.Get("RSC") != "" {
			w.Header().Set("Content-Type", "text/x-component")
			_, _ = fmt.Fprintf(w, "rsc shell %d", upstreamHits.Add(1))
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Vary", "RSC, Next-Router-State-Tree, Next-Router-Prefetch, Next-Router-Segment-Prefetch, Accept-Encoding")
		_, _ = fmt.Fprintf(w, "<!doctype html><title>shell %d</title>", upstreamHits.Add(1))
	}))
	defer backend.Close()

	bundle := testBundle("routegen_html_cache")
	bundle.Routes[0].UpstreamURL = backend.URL
	bundle.Routes[0].CachePolicyID = "static-assets-immutable-v1"
	bundle.Routes[0].CacheNamespace = "app_demo_deploy_1"
	bundle.CachePolicies = []model.CachePolicy{
		{
			ID:                    "static-assets-immutable-v1",
			Kind:                  model.CachePolicyKindStaticAssets,
			PathPatterns:          []string{"/_next/static/*", "*.js"},
			MethodAllowlist:       []string{http.MethodGet, http.MethodHead},
			StatusAllowlist:       []int{http.StatusOK},
			TTLSeconds:            31536000,
			EdgeCacheControl:      "public, max-age=31536000, immutable",
			BypassOnAuthorization: true,
			VaryAllowlist:         []string{"Accept-Encoding"},
			PurgeMode:             model.CachePolicyPurgeModeGeneration,
		},
		{
			ID:                          "html-documents-short-v1",
			Kind:                        model.CachePolicyKindHTMLDocuments,
			PathPatterns:                []string{"/", "/index.html", "*.html"},
			MethodAllowlist:             []string{http.MethodGet, http.MethodHead},
			StatusAllowlist:             []int{http.StatusOK},
			TTLSeconds:                  60,
			StaleWhileRevalidateSeconds: 300,
			EdgeCacheControl:            "public, max-age=60, stale-while-revalidate=300",
			BypassOnAuthorization:       true,
			BypassOnCookie:              true,
			VaryAllowlist:               nextDocumentVaryAllowlist,
			PurgeMode:                   model.CachePolicyPurgeModeGeneration,
		},
	}

	service := NewService(config.EdgeConfig{
		APIURL:             "https://api.example.invalid",
		EdgeToken:          "edge-secret",
		AssetCachePath:     filepath.Join(t.TempDir(), "http-cache"),
		AssetCacheMaxBytes: 1024 * 1024,
	}, log.New(ioDiscard{}, "", 0))
	if err := service.collectHTTPCache(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	service.recordSyncSuccess(bundle, `"routegen_html_cache"`, time.Now().UTC(), false)

	first := httptest.NewRecorder()
	firstReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(first, firstReq)
	if first.Code != http.StatusOK || first.Header().Get("X-Fugue-Cache") != "miss" {
		t.Fatalf("expected first HTML request to miss cache, got status=%d cache=%q body=%q", first.Code, first.Header().Get("X-Fugue-Cache"), first.Body.String())
	}

	second := httptest.NewRecorder()
	secondReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(second, secondReq)
	if second.Code != http.StatusOK || second.Header().Get("X-Fugue-Cache") != "hit" {
		t.Fatalf("expected second HTML request to hit cache, got status=%d cache=%q body=%q", second.Code, second.Header().Get("X-Fugue-Cache"), second.Body.String())
	}
	if first.Body.String() != second.Body.String() || upstreamHits.Load() != 1 {
		t.Fatalf("expected cached HTML shell, hits=%d first=%q second=%q", upstreamHits.Load(), first.Body.String(), second.Body.String())
	}
	if timing := strings.Join(second.Header().Values("Server-Timing"), ","); !strings.Contains(timing, "fugue_cache_lookup") || strings.Contains(timing, "fugue_origin_ttfb") {
		t.Fatalf("expected HTML cache hit to expose only cache timing, got %q", timing)
	}

	decision := service.edgeCacheDecision(secondReq, bundle.Routes[0])
	entry, ok := service.edgeCacheLoad(decision)
	if !ok {
		t.Fatal("expected cached HTML entry")
	}
	entry.ExpiresAt = time.Now().Add(-time.Second)
	if err := service.edgeCacheStore(decision, entry); err != nil {
		t.Fatalf("mark cached HTML stale: %v", err)
	}
	stale := httptest.NewRecorder()
	staleReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(stale, staleReq)
	if stale.Code != http.StatusOK || stale.Header().Get("X-Fugue-Cache") != "stale" {
		t.Fatalf("expected stale HTML response while revalidating, got status=%d cache=%q body=%q", stale.Code, stale.Header().Get("X-Fugue-Cache"), stale.Body.String())
	}
	if stale.Body.String() != second.Body.String() {
		t.Fatalf("expected stale response to serve previous shell, stale=%q second=%q", stale.Body.String(), second.Body.String())
	}
	deadline := time.Now().Add(2 * time.Second)
	for upstreamHits.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if upstreamHits.Load() != 2 {
		t.Fatalf("expected stale response to trigger one background revalidation, hits=%d", upstreamHits.Load())
	}
	deadline = time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		entry, ok = service.edgeCacheLoad(decision)
		if ok && strings.Contains(string(entry.Body), "shell 2") {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	entry, ok = service.edgeCacheLoad(decision)
	if !ok || !strings.Contains(string(entry.Body), "shell 2") {
		t.Fatalf("expected background revalidation to refresh cached shell, ok=%t body=%q", ok, string(entry.Body))
	}
	// The rename makes the refreshed entry readable before the writer finishes
	// disk accounting and releases its lock. Wait for that writer: subsequent
	// cache misses deliberately skip storage rather than block on a busy disk.
	disk := service.httpCacheDisk()
	disk.mu.Lock()
	disk.mu.Unlock()
	refreshed := httptest.NewRecorder()
	refreshedReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(refreshed, refreshedReq)
	if refreshed.Code != http.StatusOK || refreshed.Header().Get("X-Fugue-Cache") != "hit" {
		t.Fatalf("expected refreshed HTML cache hit, got status=%d cache=%q body=%q", refreshed.Code, refreshed.Header().Get("X-Fugue-Cache"), refreshed.Body.String())
	}
	if !strings.Contains(refreshed.Body.String(), "shell 2") {
		t.Fatalf("expected refreshed cache body from background revalidation, got %q", refreshed.Body.String())
	}

	rsc := httptest.NewRecorder()
	rscReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	rscReq.Header.Set("RSC", "1")
	service.ProxyHandler().ServeHTTP(rsc, rscReq)
	if rsc.Code != http.StatusOK || rsc.Header().Get("X-Fugue-Cache") != "" || upstreamHits.Load() != 3 {
		t.Fatalf("expected Next RSC request to bypass HTML cache, status=%d cache=%q hits=%d body=%q", rsc.Code, rsc.Header().Get("X-Fugue-Cache"), upstreamHits.Load(), rsc.Body.String())
	}
	if rsc.Body.String() != "rsc shell 3" {
		t.Fatalf("expected uncached RSC response, got %q", rsc.Body.String())
	}

	cookie := httptest.NewRecorder()
	cookieReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	cookieReq.Header.Set("Cookie", "session=abc")
	service.ProxyHandler().ServeHTTP(cookie, cookieReq)
	if cookie.Code != http.StatusOK || cookie.Header().Get("X-Fugue-Cache") != "" || upstreamHits.Load() != 4 {
		t.Fatalf("expected cookie request to bypass HTML cache, status=%d cache=%q hits=%d body=%q", cookie.Code, cookie.Header().Get("X-Fugue-Cache"), upstreamHits.Load(), cookie.Body.String())
	}

	localizedFirst := httptest.NewRecorder()
	localizedFirstReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/zh-CN", nil)
	service.ProxyHandler().ServeHTTP(localizedFirst, localizedFirstReq)
	if localizedFirst.Code != http.StatusOK || localizedFirst.Header().Get("X-Fugue-Cache") != "miss" {
		t.Fatalf("expected extensionless localized HTML request to miss cache, got status=%d cache=%q body=%q", localizedFirst.Code, localizedFirst.Header().Get("X-Fugue-Cache"), localizedFirst.Body.String())
	}

	localizedSecond := httptest.NewRecorder()
	localizedSecondReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/zh-CN", nil)
	service.ProxyHandler().ServeHTTP(localizedSecond, localizedSecondReq)
	if localizedSecond.Code != http.StatusOK || localizedSecond.Header().Get("X-Fugue-Cache") != "hit" {
		t.Fatalf("expected extensionless localized HTML request to hit cache, got status=%d cache=%q body=%q", localizedSecond.Code, localizedSecond.Header().Get("X-Fugue-Cache"), localizedSecond.Body.String())
	}
	if localizedFirst.Body.String() != localizedSecond.Body.String() || upstreamHits.Load() != 5 {
		t.Fatalf("expected cached localized HTML shell, hits=%d first=%q second=%q", upstreamHits.Load(), localizedFirst.Body.String(), localizedSecond.Body.String())
	}

	apiDecision := service.edgeCacheDecision(httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/api/status", nil), bundle.Routes[0])
	if apiDecision.Enabled || apiDecision.AssetClass == "html_document" {
		t.Fatalf("expected common API path to stay outside HTML document cache, enabled=%v asset=%q reason=%q", apiDecision.Enabled, apiDecision.AssetClass, apiDecision.Reason)
	}
	v1Decision := service.edgeCacheDecision(httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/v1/chat/completions", nil), bundle.Routes[0])
	if v1Decision.Enabled || v1Decision.AssetClass == "html_document" {
		t.Fatalf("expected common versioned API path to stay outside HTML document cache, enabled=%v asset=%q reason=%q", v1Decision.Enabled, v1Decision.AssetClass, v1Decision.Reason)
	}

	metrics := renderMetrics(t, service)
	for _, want := range []string{`fugue_edge_route_cache_total 8`} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestProxyHandlerDoesNotCacheNoStoreHTMLDocuments(t *testing.T) {
	t.Parallel()

	var upstreamHits atomic.Int64
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Header().Set("Cache-Control", "no-store")
		_, _ = fmt.Fprintf(w, "<!doctype html><title>dynamic %d</title>", upstreamHits.Add(1))
	}))
	defer backend.Close()

	bundle := testBundle("routegen_html_no_store")
	bundle.Routes[0].UpstreamURL = backend.URL
	bundle.Routes[0].CachePolicyID = "static-assets-immutable-v1"
	bundle.Routes[0].CacheNamespace = "app_demo_deploy_1"
	bundle.CachePolicies = []model.CachePolicy{
		{
			ID:                    "static-assets-immutable-v1",
			Kind:                  model.CachePolicyKindStaticAssets,
			PathPatterns:          []string{"/_next/static/*"},
			MethodAllowlist:       []string{http.MethodGet, http.MethodHead},
			StatusAllowlist:       []int{http.StatusOK},
			TTLSeconds:            31536000,
			BypassOnAuthorization: true,
			VaryAllowlist:         []string{"Accept-Encoding"},
			PurgeMode:             model.CachePolicyPurgeModeGeneration,
		},
		{
			ID:                    "html-documents-short-v1",
			Kind:                  model.CachePolicyKindHTMLDocuments,
			PathPatterns:          []string{"/"},
			MethodAllowlist:       []string{http.MethodGet, http.MethodHead},
			StatusAllowlist:       []int{http.StatusOK},
			TTLSeconds:            60,
			EdgeCacheControl:      "public, max-age=60, stale-while-revalidate=300",
			BypassOnAuthorization: true,
			BypassOnCookie:        true,
			VaryAllowlist:         []string{"Accept-Encoding"},
			PurgeMode:             model.CachePolicyPurgeModeGeneration,
		},
	}

	service := NewService(config.EdgeConfig{
		APIURL:             "https://api.example.invalid",
		EdgeToken:          "edge-secret",
		AssetCachePath:     filepath.Join(t.TempDir(), "http-cache"),
		AssetCacheMaxBytes: 1024 * 1024,
	}, log.New(ioDiscard{}, "", 0))
	if err := service.collectHTTPCache(context.Background(), time.Now()); err != nil {
		t.Fatal(err)
	}
	service.recordSyncSuccess(bundle, `"routegen_html_no_store"`, time.Now().UTC(), false)

	first := httptest.NewRecorder()
	firstReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(first, firstReq)
	second := httptest.NewRecorder()
	secondReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(second, secondReq)

	if upstreamHits.Load() != 2 || first.Header().Get("X-Fugue-Cache") != "bypass" || second.Header().Get("X-Fugue-Cache") != "bypass" {
		t.Fatalf("expected no-store HTML to bypass cache twice, hits=%d firstCache=%q secondCache=%q", upstreamHits.Load(), first.Header().Get("X-Fugue-Cache"), second.Header().Get("X-Fugue-Cache"))
	}
	if first.Header().Get("Cache-Control") != "no-store" || second.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("expected origin no-store cache-control to survive, first=%q second=%q", first.Header().Get("Cache-Control"), second.Header().Get("Cache-Control"))
	}
	if first.Body.String() == second.Body.String() {
		t.Fatalf("expected dynamic no-store HTML to be fetched twice, first=%q second=%q", first.Body.String(), second.Body.String())
	}
}

func TestProxyHandlerIgnoresRouteAOnlyHosts(t *testing.T) {
	t.Parallel()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_route_a_only_proxy")
	bundle.Routes[0].UpstreamURL = backend.URL
	routeAOnly := bundle.Routes[0]
	routeAOnly.Hostname = "legacy.fugue.pro"
	routeAOnly.RoutePolicy = model.EdgeRoutePolicyRouteAOnly
	routeAOnly.RouteGeneration = "routegen_legacy"
	bundle.Routes = append(bundle.Routes, routeAOnly)

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_route_a_only_proxy"`, time.Now().UTC(), false)

	canary := httptest.NewRecorder()
	canaryReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(canary, canaryReq)
	if canary.Code != http.StatusOK || canary.Body.String() != "ok" {
		t.Fatalf("unexpected canary response status=%d body=%q", canary.Code, canary.Body.String())
	}

	legacy := httptest.NewRecorder()
	legacyReq := httptest.NewRequest(http.MethodGet, "http://legacy.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(legacy, legacyReq)
	if legacy.Code != http.StatusNotFound {
		t.Fatalf("expected Route A-only route to be ignored by edge proxy, got %d body=%s", legacy.Code, legacy.Body.String())
	}
}

func TestProxyHandlerServesDifferentEdgeGroupRoutes(t *testing.T) {
	t.Parallel()

	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = fmt.Fprint(w, "ok")
	}))
	defer backend.Close()

	bundle := testBundle("routegen_edge_group_proxy")
	bundle.Routes[0].EdgeGroupID = "edge-group-country-us"
	bundle.Routes[0].RuntimeEdgeGroupID = "edge-group-country-us"
	bundle.Routes[0].PolicyEdgeGroupID = "edge-group-country-us"
	bundle.Routes[0].UpstreamURL = backend.URL
	hkRoute := bundle.Routes[0]
	hkRoute.Hostname = "hk.fugue.pro"
	hkRoute.EdgeGroupID = "edge-group-country-hk"
	hkRoute.RuntimeEdgeGroupID = "edge-group-country-hk"
	hkRoute.PolicyEdgeGroupID = "edge-group-country-hk"
	hkRoute.RouteGeneration = "routegen_hk"
	remoteRuntimeRoute := bundle.Routes[0]
	remoteRuntimeRoute.Hostname = "remote-runtime.fugue.pro"
	remoteRuntimeRoute.RuntimeEdgeGroupID = "edge-group-country-hk"
	remoteRuntimeRoute.PolicyEdgeGroupID = "edge-group-country-us"
	remoteRuntimeRoute.RouteGeneration = "routegen_remote_runtime"
	bundle.Routes = append(bundle.Routes, hkRoute, remoteRuntimeRoute)

	service := NewService(config.EdgeConfig{
		APIURL:      "https://api.example.invalid",
		EdgeToken:   "edge-secret",
		EdgeGroupID: "edge-group-country-us",
	}, log.New(ioDiscard{}, "", 0))
	service.recordSyncSuccess(bundle, `"routegen_edge_group_proxy"`, time.Now().UTC(), false)

	local := httptest.NewRecorder()
	localReq := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(local, localReq)
	if local.Code != http.StatusOK || local.Body.String() != "ok" {
		t.Fatalf("unexpected local edge group response status=%d body=%q", local.Code, local.Body.String())
	}

	otherGroup := httptest.NewRecorder()
	otherGroupReq := httptest.NewRequest(http.MethodGet, "http://hk.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(otherGroup, otherGroupReq)
	if otherGroup.Code != http.StatusOK || otherGroup.Body.String() != "ok" {
		t.Fatalf("expected different edge group route to be served as fallback, got %d body=%q", otherGroup.Code, otherGroup.Body.String())
	}

	remoteRuntime := httptest.NewRecorder()
	remoteRuntimeReq := httptest.NewRequest(http.MethodGet, "http://remote-runtime.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(remoteRuntime, remoteRuntimeReq)
	if remoteRuntime.Code != http.StatusOK || remoteRuntime.Body.String() != "ok" {
		t.Fatalf("expected nearest-edge fallback route to be served by local edge group, got %d body=%s", remoteRuntime.Code, remoteRuntime.Body.String())
	}
}

func TestProxyHandlerReturnsUnavailableForInactiveRoute(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_disabled")
	bundle.Routes[0].Status = model.EdgeRouteStatusDisabled
	bundle.Routes[0].StatusReason = "app is disabled"
	bundle.Routes[0].DecisionID = "decision_disabled"

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_disabled"`, now, false)

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(recorder, req)
	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected disabled route to return 503, got %d body=%s", recorder.Code, recorder.Body.String())
	}
	if recorder.Body.String() != "app is disabled\n" {
		t.Fatalf("observability changed 503 response body: %q", recorder.Body.String())
	}
	if got := recorder.Header().Get(edgeRouteDecisionIDHeader); got != "decision_disabled" {
		t.Fatalf("missing decision header: %q", got)
	}
	if got := recorder.Header().Get(edgeRouteBundleVersionHeader); got != "routegen_disabled" {
		t.Fatalf("missing bundle version header: %q", got)
	}
	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`status_class="5xx",platform_error_class="route_unavailable"} 1`,
		`fugue_edge_route_fallback_hits_total 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestProxyHandlerRecordsUpstreamErrors(t *testing.T) {
	t.Parallel()

	backend := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	backendURL := backend.URL
	backend.Close()

	bundle := testBundle("routegen_upstream_error")
	bundle.Routes[0].UpstreamURL = backendURL

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_upstream_error"`, now, false)

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "http://demo.fugue.pro/", nil)
	service.ProxyHandler().ServeHTTP(recorder, req)
	if recorder.Code != http.StatusBadGateway {
		t.Fatalf("expected upstream error to return 502, got %d body=%s", recorder.Code, recorder.Body.String())
	}
	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`status_class="5xx",platform_error_class="origin_connect"} 1`,
		`fugue_edge_route_upstream_errors_total 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
}

func TestProxyHandlerClassifiesClientCanceledOriginAs499(t *testing.T) {
	t.Parallel()

	bundle := testBundle("routegen_client_canceled")
	bundle.Routes[0].UpstreamURL = "http://origin.example.invalid"

	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	service.proxyBase = roundTripFunc(func(*http.Request) (*http.Response, error) {
		return nil, context.Canceled
	})
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_client_canceled"`, now, false)

	recorder := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://demo.fugue.pro/v1/images/generations", strings.NewReader("payload"))
	service.ProxyHandler().ServeHTTP(recorder, req)
	if recorder.Code != edgeStatusClientClosedRequest {
		t.Fatalf("expected client-canceled origin request to return 499, got %d body=%s", recorder.Code, recorder.Body.String())
	}
	metrics := renderMetrics(t, service)
	for _, want := range []string{
		`status_class="4xx",platform_error_class=""} 1`,
		`fugue_edge_route_upload_requests_total 1`,
	} {
		if !strings.Contains(metrics, want) {
			t.Fatalf("metrics missing %q:\n%s", want, metrics)
		}
	}
	if !strings.Contains(metrics, `fugue_edge_route_upstream_errors_total 0`) {
		t.Fatalf("client cancellation should not increment upstream error metrics:\n%s", metrics)
	}
}

func TestProxyHandlerSupportsWebSocket(t *testing.T) {
	t.Parallel()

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
			backendErrors <- fmt.Errorf("unexpected websocket payload %q", string(payload))
			return
		}
		if err := conn.WriteMessage(messageType, []byte("pong")); err != nil {
			backendErrors <- err
			return
		}
		backendErrors <- nil
	}))
	defer backend.Close()

	bundle := testBundle("routegen_websocket")
	bundle.Routes[0].UpstreamURL = backend.URL
	bundle.Routes[0].UpstreamKind = model.EdgeRouteUpstreamKindKubernetesService
	bundle.Routes[0].UpstreamScope = model.EdgeRouteUpstreamScopeLocalService
	service := NewService(config.EdgeConfig{
		APIURL:    "https://api.example.invalid",
		EdgeToken: "edge-secret",
	}, log.New(ioDiscard{}, "", 0))
	now := time.Now().UTC()
	service.recordSyncSuccess(bundle, `"routegen_websocket"`, now, false)

	proxy := httptest.NewServer(service.ProxyHandler())
	defer proxy.Close()
	proxyURL, err := url.Parse(proxy.URL)
	if err != nil {
		t.Fatalf("parse proxy url: %v", err)
	}
	dialer := websocket.Dialer{
		NetDialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, proxyURL.Host)
		},
	}

	conn, resp, err := dialer.Dial("ws://demo.fugue.pro/ws", nil)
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
		t.Fatalf("set websocket read deadline: %v", err)
	}
	if err := conn.WriteMessage(websocket.TextMessage, []byte("ping")); err != nil {
		t.Fatalf("write websocket message: %v", err)
	}
	_, payload, err := conn.ReadMessage()
	if err != nil {
		t.Fatalf("read websocket response: %v", err)
	}
	if string(payload) != "pong" {
		t.Fatalf("expected websocket payload pong, got %q", string(payload))
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close websocket: %v", err)
	}
	select {
	case err := <-backendErrors:
		if err != nil {
			t.Fatalf("backend websocket validation failed: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for backend websocket validation")
	}

	wantMetric := `fugue_edge_route_websocket_total 1`
	deadline := time.Now().Add(2 * time.Second)
	for {
		metrics := renderMetrics(t, service)
		if strings.Contains(metrics, wantMetric) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("expected websocket 101 metric, got %s", metrics)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func testBundle(version string) model.EdgeRouteBundle {
	now := time.Date(2026, 5, 10, 1, 2, 3, 0, time.UTC)
	return model.EdgeRouteBundle{
		Version:     version,
		GeneratedAt: now,
		Routes: []model.EdgeRouteBinding{
			{
				Hostname:        "demo.fugue.pro",
				RouteKind:       model.EdgeRouteKindPlatform,
				AppID:           "app_demo",
				TenantID:        "tenant_demo",
				RuntimeID:       model.DefaultManagedRuntimeID,
				EdgeGroupID:     "edge-group-default",
				RoutePolicy:     model.EdgeRoutePolicyCanary,
				UpstreamKind:    model.EdgeRouteUpstreamKindKubernetesService,
				UpstreamURL:     "http://demo.fg-tenant-demo.svc.cluster.local:8080",
				ServicePort:     8080,
				TLSPolicy:       model.EdgeRouteTLSPolicyPlatform,
				Streaming:       true,
				Status:          model.EdgeRouteStatusActive,
				RouteGeneration: "routegen_demo",
				CreatedAt:       now,
				UpdatedAt:       now,
			},
		},
		TLSAllowlist: []model.EdgeTLSAllowlistEntry{
			{
				Hostname: "www.example.com",
				AppID:    "app_demo",
				TenantID: "tenant_demo",
				Status:   model.AppDomainStatusVerified,
			},
		},
	}
}

func writeLocalCaddyTLSBundle(t *testing.T, dataDir, hostname, certPEM, keyPEM, metadataJSON string) {
	t.Helper()
	hostDir := filepath.Join(dataDir, "certificates", defaultCaddyIssuerStorage, hostname)
	if err := os.MkdirAll(hostDir, 0o700); err != nil {
		t.Fatalf("create local caddy cert dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostDir, hostname+".crt"), []byte(certPEM+"\n"), 0o644); err != nil {
		t.Fatalf("write local caddy cert: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostDir, hostname+".key"), []byte(keyPEM+"\n"), 0o600); err != nil {
		t.Fatalf("write local caddy key: %v", err)
	}
	if err := os.WriteFile(filepath.Join(hostDir, hostname+".json"), []byte(metadataJSON+"\n"), 0o644); err != nil {
		t.Fatalf("write local caddy metadata: %v", err)
	}
}

func testCaddyTLSKeyPair(t *testing.T, hostname string) (string, string) {
	return testCaddyTLSKeyPairAt(t, hostname, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
}
func testCaddyTLSKeyPairAt(t *testing.T, hostname string, notBefore, notAfter time.Time) (string, string) {
	t.Helper()
	privateKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate test Caddy TLS key: %v", err)
	}
	serialNumber, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 62))
	if err != nil {
		t.Fatalf("generate test Caddy TLS serial: %v", err)
	}
	template := x509.Certificate{
		SerialNumber: serialNumber,
		Subject:      pkix.Name{CommonName: hostname},
		DNSNames:     []string{hostname},
		NotBefore:    notBefore,
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, &template, &template, &privateKey.PublicKey, privateKey)
	if err != nil {
		t.Fatalf("create test Caddy TLS certificate: %v", err)
	}
	keyBytes, err := x509.MarshalECPrivateKey(privateKey)
	if err != nil {
		t.Fatalf("marshal test Caddy TLS key: %v", err)
	}
	certificate := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	key := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyBytes})
	return strings.TrimSpace(string(certificate)), strings.TrimSpace(string(key))
}

func newTestEdgeControlCacheService(t *testing.T, cfg config.EdgeConfig, logger *log.Logger) *Service {
	t.Helper()
	root := t.TempDir()
	tokenPath := filepath.Join(root, "reader-token")
	if err := os.WriteFile(tokenPath, []byte("test-reader-token\n"), 0o600); err != nil {
		t.Fatalf("write test reader token: %v", err)
	}
	keyringPath := filepath.Join(root, "verifier-keyring.json")
	writeEdgeVerifierKeyring(t, keyringPath, testCacheEdgeGroupID, testCacheKeyID, []byte(testCacheKey))
	if strings.TrimSpace(cfg.EdgeGroupID) == "" {
		cfg.EdgeGroupID = testCacheEdgeGroupID
	}
	return NewServiceWithRouteBundleSource(cfg, RouteBundleSourceConfig{
		URL:                 "http://edge-control.invalid/v1/edge/routes",
		TokenFile:           tokenPath,
		VerifierKeyringFile: keyringPath,
	}, logger)
}

func testEdgeControlCacheFile(generation string, sequence, recoveryEpoch uint64, generatedAt time.Time, validFor time.Duration) cacheFile {
	bundle := testBundle(groupPublicationVersion(generation, sequence, recoveryEpoch))
	bundle.Generation = generation
	bundle.EdgeGroupID = testCacheEdgeGroupID
	bundle.Issuer = "fugue-edge-control"
	bundle.GeneratedAt = generatedAt
	bundle.Routes[0].EdgeGroupID = testCacheEdgeGroupID
	bundle.Routes[0].RuntimeEdgeGroupID = testCacheEdgeGroupID
	bundle = bundleauth.SignEdgeRouteBundle(bundle, testCacheKey, testCacheKeyID, validFor)
	return cacheFile{
		Version:             cacheFileVersion,
		ETag:                quoteETag(bundle.Version),
		CachedAt:            generatedAt,
		RouteBundleSource:   edgeControlRouteSourceV1,
		PublicationSequence: sequence,
		RecoveryEpoch:       recoveryEpoch,
		Bundle:              bundle,
	}
}

func writeTestCache(t *testing.T, path string, cached cacheFile) {
	t.Helper()
	data, err := json.MarshalIndent(cached, "", "  ")
	if err != nil {
		t.Fatalf("marshal cache: %v", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("create cache dir: %v", err)
	}
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatalf("write cache: %v", err)
	}
}

func renderMetrics(t *testing.T, service *Service) string {
	t.Helper()
	recorder := httptest.NewRecorder()
	service.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected metrics status 200, got %d body=%s", recorder.Code, recorder.Body.String())
	}
	return recorder.Body.String()
}

func warmupTestResponse(status int, contentType, body string) *http.Response {
	resp := &http.Response{
		StatusCode: status,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(body)),
	}
	resp.Header.Set("Content-Type", contentType)
	return resp
}

func countString(values []string, want string) int {
	count := 0
	for _, value := range values {
		if value == want {
			count++
		}
	}
	return count
}

type ioDiscard struct{}

func (ioDiscard) Write(p []byte) (int, error) {
	return len(p), nil
}

func TestPreferNodeScopedEdgeToken(t *testing.T) {
	path := filepath.Join(t.TempDir(), "edge-node.env")
	if err := os.WriteFile(path, []byte("FUGUE_EDGE_WORKLOAD_MODE=dynamic\nFUGUE_EDGE_TOKEN='node-scoped'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if got := preferNodeScopedEdgeToken(path, "static-fallback"); got != "node-scoped" {
		t.Fatalf("expected node-scoped token, got %q", got)
	}
	if got := preferNodeScopedEdgeToken(filepath.Join(t.TempDir(), "missing"), "static-fallback"); got != "static-fallback" {
		t.Fatalf("expected static fallback for missing node credential, got %q", got)
	}
}

func TestPreferNodeScopedEdgeTokenKeepsStaticCredential(t *testing.T) {
	for _, mode := range []string{"static", "", "unknown"} {
		t.Run(mode, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "edge-node.env")
			if err := os.WriteFile(path, []byte("FUGUE_EDGE_TOKEN='stale-node-token'\nFUGUE_EDGE_WORKLOAD_MODE="+mode+"\n"), 0600); err != nil {
				t.Fatal(err)
			}
			service := NewService(config.EdgeConfig{EdgeNodeEnvFile: path, EdgeToken: "declarative-secret"}, log.New(io.Discard, "", 0))
			if service.Config.EdgeToken != "declarative-secret" {
				t.Fatal("non-dynamic workload replaced its declarative credential")
			}
		})
	}
}
