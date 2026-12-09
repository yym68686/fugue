package main

import (
	"crypto/tls"
	"fugue/internal/testkit"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestEdgeControlRouteIntentTLSHandlerExposesOnlyExactGET(t *testing.T) {
	t.Parallel()
	var calls atomic.Int32
	handler, err := edgeControlRouteIntentTLSHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		testkit.Checkf(t, r.Header.Get("Authorization") == "Bearer exact-token", "authorization was not preserved")
		for _, name := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto", "X-Real-Ip"} {
			testkit.Checkf(t, r.Header.Get(name) == "", "untrusted forwarding header %s reached the API", name)
		}
		w.WriteHeader(http.StatusNoContent)
	}), "fugue-api-tls.fugue-system.svc")
	testkit.NoErr(t, err)

	request := httptest.NewRequest(http.MethodGet, "https://fugue-api-tls.fugue-system.svc:8443/v1/edge/route-intents", nil)
	request.Host = "fugue-api-tls.fugue-system.svc:8443"
	request.TLS = &tls.ConnectionState{ServerName: "fugue-api-tls.fugue-system.svc"}
	request.Header.Set("Authorization", "Bearer exact-token")
	request.Header.Set("Forwarded", "for=203.0.113.7")
	request.Header.Set("X-Forwarded-For", "203.0.113.7")
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusNoContent || calls.Load() != 1 {
		t.Fatalf("exact RouteIntent request was not served: status=%d calls=%d", recorder.Code, calls.Load())
	}
	request.URL.RawQuery = "edge_group_id=edge-group-test"
	groupRecorder := httptest.NewRecorder()
	handler.ServeHTTP(groupRecorder, request)
	if groupRecorder.Code != http.StatusNoContent || calls.Load() != 2 {
		t.Fatalf("documented group query rejected by TLS boundary: status=%d calls=%d", groupRecorder.Code, calls.Load())
	}
	request.URL.RawQuery = "edge_group_id=cell-public-a"
	neutral := httptest.NewRecorder()
	handler.ServeHTTP(neutral, request)
	testkit.Require(t, !(neutral.Code != http.StatusNoContent || calls.Load() != 3), "neutral cell rejected at TLS boundary")
	for _, query := range []string{"edge_group_id=cell-a&edge_group_id=cell-b", "edge_group_id=cell-A", "edge_group_id=cell-", "edge_group_id=%63ell-a", "edge_group_id=", "edge_group_id=other", "edge_group_id=edge-group-test&scope=global", "edge_group_id=edge-group-test&edge_group_id=edge-group-other", "edge_group_id=%65dge-group-test", "edge_group_id=edge-group-TEST", "edge_group_id=edge-group-test;scope=global"} {
		request.URL.RawQuery = query
		bad := httptest.NewRecorder()
		handler.ServeHTTP(bad, request)
		testkit.Requiref(t, bad.Code == http.StatusNotFound, "unexpected TLS query admitted: %s status=%d", query, bad.Code)
	}

	for _, test := range []struct {
		method string
		target string
		host   string
		tls    bool
	}{
		{http.MethodPost, "https://fugue-api-tls.fugue-system.svc:8443/v1/edge/route-intents", "fugue-api-tls.fugue-system.svc:8443", true},
		{http.MethodGet, "https://fugue-api-tls.fugue-system.svc:8443/v1/edge/route-intents?scope=global", "fugue-api-tls.fugue-system.svc:8443", true},
		{http.MethodGet, "https://fugue-api-tls.fugue-system.svc:8443/v1/edge/routes", "fugue-api-tls.fugue-system.svc:8443", true},
		{http.MethodGet, "https://other.fugue-system.svc:8443/v1/edge/route-intents", "other.fugue-system.svc:8443", true},
		{http.MethodGet, "http://fugue-api-tls.fugue-system.svc:8443/v1/edge/route-intents", "fugue-api-tls.fugue-system.svc:8443", false},
	} {
		request := httptest.NewRequest(test.method, test.target, nil)
		request.Host = test.host
		if test.tls {
			request.TLS = &tls.ConnectionState{ServerName: "fugue-api-tls.fugue-system.svc"}
		}
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusNotFound {
			t.Errorf("%s %s host=%s tls=%t: got %d", test.method, test.target, test.host, test.tls, recorder.Code)
		}
	}
	wrongSNI := httptest.NewRequest(http.MethodGet, "https://fugue-api-tls.fugue-system.svc:8443/v1/edge/route-intents", nil)
	wrongSNI.Host = "fugue-api-tls.fugue-system.svc:8443"
	wrongSNI.TLS = &tls.ConnectionState{ServerName: "other.fugue-system.svc"}
	wrongSNIRecorder := httptest.NewRecorder()
	handler.ServeHTTP(wrongSNIRecorder, wrongSNI)
	testkit.Requiref(t, wrongSNIRecorder.Code == http.StatusNotFound, "wrong SNI reached RouteIntent handler: status=%d", wrongSNIRecorder.Code)
	if calls.Load() != 3 {
		t.Fatalf("rejected request reached API handler: calls=%d", calls.Load())
	}
}

func TestEdgeControlRouteIntentTLSConfigDefaultsOffAndRequiresExactContract(t *testing.T) {
	t.Parallel()
	from := func(values map[string]string) func(string) string {
		return func(key string) string { return values[key] }
	}
	defaults, err := edgeControlRouteIntentTLSConfigFromEnv(from(nil))
	testkit.Requiref(t, !(err != nil || defaults != (edgeControlRouteIntentTLSConfig{})), "RouteIntent TLS must default off: config=%+v err=%v", defaults, err)
	configured, err := edgeControlRouteIntentTLSConfigFromEnv(from(map[string]string{
		"FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_BIND_ADDR":      ":8443",
		"FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_PROJECTION_DIR": "/var/run/secrets/fugue-api-tls",
		"FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_SERVER_NAME":    "fugue-api-tls.fugue-system.svc",
	}))
	testkit.Requiref(t, !(err != nil || configured.BindAddr != ":8443" || configured.ProjectionDir != "/var/run/secrets/fugue-api-tls" || configured.ServerName != "fugue-api-tls.fugue-system.svc"), "unexpected exact config: %+v err=%v", configured, err)
	for _, values := range []map[string]string{
		{"FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_BIND_ADDR": ":8443"},
		{"FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_BIND_ADDR": ":9443", "FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_PROJECTION_DIR": "/var/run/secrets/fugue-api-tls", "FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_SERVER_NAME": "fugue-api-tls.fugue-system.svc"},
		{"FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_BIND_ADDR": ":8443", "FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_PROJECTION_DIR": "/tmp/tls", "FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_SERVER_NAME": "fugue-api-tls.fugue-system.svc"},
		{"FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_BIND_ADDR": ":8443", "FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_PROJECTION_DIR": "/var/run/secrets/fugue-api-tls", "FUGUE_EDGE_CONTROL_ROUTE_INTENT_TLS_SERVER_NAME": "other.fugue-system.svc"},
	} {
		if _, err := edgeControlRouteIntentTLSConfigFromEnv(from(values)); err == nil {
			t.Fatalf("invalid partial or drifted contract was accepted: %+v", values)
		}
	}
}

func TestEdgeControlTLSExposesOnlyCanonicalIdentityExchange(t *testing.T) {
	const host = "fugue-api-tls.platform-system.svc"
	var calls int
	handler, err := edgeControlRouteIntentTLSHandler(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		testkit.Require(t, !(r.Header.Get("Authorization") != "Bearer bound-pod-token" || r.Header.Get("X-Forwarded-For") != ""), "identity exchange changed authentication boundary")
		w.WriteHeader(204)
	}), host)
	testkit.NoErr(t, err)
	for _, tc := range []struct {
		method, path, sni string
		want              int
	}{
		{"POST", "/v1/platform-state/consumers/identity", host, 204},
		{"POST", "/v1/platform-state/compiler-inputs/pending-roots", host, 404},
		{"GET", "/v1/platform-state/compiler-inputs/pending-roots", host, 404},
		{"POST", "/v1/platform-state/compiler-inputs/pending-roots" + "?", host, 404},
		{"POST", "/v1/platform-state/compiler-inputs/pending-roots" + "?token=foreign", host, 404},
		{"POST", "/v1/platform-state/compiler-inputs/%70ending-roots", host, 404},
		{"POST", "/v1/platform-state/compiler-inputs/pending-roots", "foreign.platform-system.svc", 404},
		{"GET", "/v1/platform-state/consumers/identity", host, 404},
		{"POST", "/v1/platform-state/consumers/identity?", host, 404},
		{"POST", "/v1/platform-state/consumers/identity?scope=global", host, 404},
		{"POST", "/v1/platform-state/consumers/%69dentity", host, 404},
		{"POST", "/v1/platform-state/consumers/trusted-heartbeat", host, 404},
		{"POST", "/v1/platform-state/consumers/identity", "foreign.platform-system.svc", 404},
	} {
		r := httptest.NewRequest(tc.method, "https://"+host+":8443"+tc.path, nil)
		r.TLS = &tls.ConnectionState{ServerName: tc.sni}
		r.Header.Set("Authorization", "Bearer bound-pod-token")
		r.Header.Set("X-Forwarded-For", "203.0.113.1")
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, r)
		testkit.Requiref(t, w.Code == tc.want, "%s %s got=%d want=%d", tc.method, tc.path, w.Code, tc.want)
	}
	testkit.Require(t, calls == 1, "unexpected private API surface", calls)
}
