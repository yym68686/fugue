package edge

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestBusinessSuccessHTTPSIngress(t *testing.T) {
	for _, header := range []string{"X-Fugue-Route-Probe", "X-Fugue-Route-Probe-Nonce"} {
		probe := httptest.NewRequest("HEAD", "https://example.test/", nil)
		probe.Header.Set(header, "1")
		if businessHTTPSRequest(probe) {
			t.Fatalf("accepted release verification with %s", header)
		}
	}
	r := httptest.NewRequest("GET", "http://example.test/", nil)
	r.Header.Set("X-Forwarded-Proto", "https")
	if businessHTTPSRequest(r) {
		t.Fatal("trusted forwarded scheme from external peer")
	}
	for _, peer := range []string{"127.0.0.1:2345", "[::1]:2345"} {
		r.RemoteAddr = peer
		if !businessHTTPSRequest(r) {
			t.Fatalf("missing forwarded HTTPS from %s", peer)
		}
	}
	r.Header.Del("X-Forwarded-Proto")
	if businessHTTPSRequest(r) || !businessHTTPSRequest(httptest.NewRequest("GET", "https://example.test/", nil)) {
		t.Fatal("incorrect direct scheme")
	}
}

func TestBusinessSuccessMetric(t *testing.T) {
	s := &Service{}
	metrics := func() string {
		w := httptest.NewRecorder()
		s.handleMetrics(w, httptest.NewRequest("GET", "/metrics", nil))
		return w.Body.String()
	}
	const name = "fugue_edge_last_business_success_timestamp_seconds"
	if strings.Contains(metrics(), name) {
		t.Fatal("empty worker emitted success")
	}
	s.recordBusinessSuccess(edgeProxyObservation{Proxied: true, StatusCode: 200}, time.Unix(1700000000, 123))
	if !strings.Contains(metrics(), name+" 1700000000.000000123\n") {
		t.Fatal("missing request start time")
	}
}

func TestBusinessSuccessRequiresCompletedProxyResponse(t *testing.T) {
	s := &Service{}
	at := time.Now().UTC()
	for _, obs := range []edgeProxyObservation{
		{Proxied: true}, {StatusCode: 200}, {Proxied: true, StatusCode: 503},
		{Proxied: true, StatusCode: 200, HealthProbe: true},
		{Proxied: true, StatusCode: 200, HealthProbeTargetIP: "192.0.2.1"},
		{Proxied: true, StatusCode: 200, InternalWarmup: true},
		{Proxied: true, StatusCode: 200, ClientCanceled: true},
		{Proxied: true, StatusCode: 200, OriginResponseBodyErrorKind: "truncated"},
		{Proxied: true, StatusCode: 200, ResponseWriteErrorKind: "reset"},
	} {
		s.recordBusinessSuccess(obs, at)
		if !s.lastBusinessSuccess.IsZero() {
			t.Fatalf("unexpected success for %+v", obs)
		}
	}
	ok := edgeProxyObservation{Proxied: true, StatusCode: 204}
	s.recordBusinessSuccess(ok, at)
	s.recordBusinessSuccess(ok, at.Add(-time.Minute))
	if !s.lastBusinessSuccess.Equal(at) {
		t.Fatal("success must retain the latest request start")
	}
}
