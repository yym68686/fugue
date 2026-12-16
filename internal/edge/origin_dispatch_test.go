package edge

import (
	"context"
	"errors"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"strings"
	"testing"
	"time"
)

func TestOriginDispatchThroughRealHTTPHeaders(t *testing.T) {
	listener := testkit.Must(net.Listen("tcp", "0.0.0.0:0"))(t)
	defer listener.Close()
	ip := originDispatchTestIPv4(t)
	server := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Checkf(t, r.Host == fmt.Sprintf("backend.default.svc.cluster.local:%d", listener.Addr().(*net.TCPAddr).Port), "logical upstream Host changed: %s", r.Host)
		fmt.Fprintln(w, "next-release-pod")
	})}
	defer server.Close()
	go server.Serve(listener)
	exerciseVIPDispatch(t, vipTestRoute(ip.String(), listener.Addr().(*net.TCPAddr).Port, time.Now()), "next-release-pod", http.StatusBadGateway, func() { mustNoErr(t, server.Close()) }, nil)
}

func originDispatchTestIPv4(t *testing.T) net.IP {
	t.Helper()
	if addresses, err := net.InterfaceAddrs(); err == nil {
		for _, address := range addresses {
			if candidate, ok := address.(*net.IPNet); ok && candidate.IP.To4() != nil && !candidate.IP.IsLoopback() {
				return candidate.IP
			}
		}
	}
	t.Skip("requires a non-loopback local interface for an actual IP dial")
	return nil
}

func exerciseVIPDispatch(t *testing.T, route model.EdgeRouteBinding, wantPod string, faultStatus int, withdraw, restore func()) {
	t.Helper()
	s := originProbeService(t)
	s.RouteBundleSource = vipTestConfig()
	if faultStatus == http.StatusGatewayTimeout {
		// Exercise a real literal-IP dial timeout before the inbound
		// request deadline, so a stalled fixture cannot mimic the fault.
		s.originServiceLiteralDial = (&net.Dialer{Timeout: 2 * time.Second}).DialContext
	}
	route.EdgeGroupID, route.RoutePolicy = "group-a", model.EdgeRoutePolicyEnabled
	route.PathPrefix = "/"
	publish := func(version string) {
		now := time.Now()
		bundle := model.EdgeRouteBundle{Version: version, ValidUntil: now.Add(time.Hour), Routes: []model.EdgeRouteBinding{route}}
		s.recordSyncSuccess(bundle, "", now, false)
		s.mu.Lock()
		s.snapshot.Healthy, s.snapshot.CaddyAppliedVersion = true, bundle.Version
		s.mu.Unlock()
	}
	const nonce = "0123456789abcdef0123456789abcdef"
	probe := func(auth bool) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodHead, "https://app.example.test/", nil)
		req.Header.Set(routeproof.RequestHeader, "1")
		req.Header.Set(routeproof.NonceHeader, nonce)
		if auth {
			req.Header.Set(routeproof.OriginDispatchAuthorizationHeader, routeproof.OriginDispatchAuthorization(s.RouteBundleSource.OriginDispatchProofKey, nonce, req.Host, req.URL.Path))
		}
		w := httptest.NewRecorder()
		s.ProxyHandler().ServeHTTP(w, req)
		return w
	}
	publish("first")
	if w := probe(true); w.Code != http.StatusNoContent || w.Header().Get(routeproof.AppTrafficHeader) == "" || w.Header().Get(routeproof.OriginDispatchHeader) != "" {
		t.Fatalf("route load claimed dispatch before a request: status=%d headers=%v", w.Code, w.Header())
	}
	policyAt := time.Now().UTC()
	requestOrigin := func() *httptest.ResponseRecorder {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		req := httptest.NewRequest(http.MethodGet, "http://app.example.test/", nil).WithContext(ctx)
		resp := httptest.NewRecorder()
		s.ProxyHandler().ServeHTTP(resp, req)
		return resp
	}
	confirmOrigin := func() {
		resp := requestOrigin()
		testkit.Requiref(t, !(resp.Code != http.StatusOK || strings.TrimSpace(resp.Body.String()) != wantPod), "direct request reached wrong destination: status=%d body=%q", resp.Code, resp.Body.String())
		if w := probe(false); w.Code != http.StatusNoContent || w.Header().Get(routeproof.OriginDispatchHeader) != "" {
			t.Fatalf("public proof disclosed passive evidence: status=%d", w.Code)
		}
		w := probe(true)
		proof, err := routeprobe.ParseResponse(w.Result(), nonce, time.Now())
		testkit.Requiref(t, !(err != nil || proof.OriginDispatch == nil || !proof.OriginDispatch.Valid(time.Now(), policyAt) || proof.OriginDispatch.Identity != routeproof.OriginDispatchIdentity(route, route.Upstreams[0])), "successful request did not yield exact VIP evidence: proof=%+v err=%v", proof, err)
		if os.Getenv("FUGUE_TEST_ISOLATED_ORIGIN_SERVICE") != "" {
			t.Logf("isolated dispatch: pod=%s bundle=%s identity=%s", wantPod, proof.Version, proof.OriginDispatch.Identity)
		}
	}
	confirmOrigin()
	if withdraw != nil {
		withdraw()
		if w := requestOrigin(); w.Code != faultStatus {
			t.Fatalf("withdrawn origin returned %d; want %d", w.Code, faultStatus)
		}
		// A previous good response is not proof after a later failed dial.
		if w := probe(true); w.Code != http.StatusNoContent || w.Header().Get(routeproof.OriginDispatchHeader) != "" {
			t.Fatalf("withdrawn origin reused a previous dispatch: status=%d headers=%v", w.Code, w.Header())
		}
		t.Logf("VIP returned %d and invalidated the previous dispatch proof", faultStatus)
		if restore != nil {
			restore()
			if w := probe(true); w.Code != http.StatusNoContent || w.Header().Get(routeproof.OriginDispatchHeader) != "" {
				t.Fatal("restoration without a new request issued a dispatch proof")
			}
			policyAt = time.Now().UTC()
			confirmOrigin()
		}
	}
	publish("successor")
	if w := probe(true); w.Code != http.StatusNoContent || w.Header().Get(routeproof.OriginDispatchHeader) != "" {
		t.Fatal("new publication inherited old dispatch evidence")
	}
}

func TestOriginDispatchJoinsWriteAndResponseEvidence(t *testing.T) {
	for _, tc := range []struct {
		name                string
		writeBeforeResponse bool
		missingWrite        bool
		writeErr            error
		reused              bool
		wrongAddress        bool
		originStatus        int
		wantProof           bool
	}{
		{name: "write then response", writeBeforeResponse: true, wantProof: true},
		{name: "response then write", wantProof: true},
		{name: "no write receipt", missingWrite: true},
		{name: "late write failed", writeErr: io.ErrClosedPipe},
		{name: "failed write with empty message", writeBeforeResponse: true, writeErr: errors.New("")},
		{name: "connection was reused", reused: true},
		{name: "different address", wrongAddress: true},
		{name: "origin rejected the request", originStatus: http.StatusForbidden},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Now()
			route := vipTestRoute("192.0.2.21", 8000, now)
			upstream := route.Upstreams[0]
			s := &Service{RouteBundleSource: vipTestConfig()}
			observed := &edgeProxyObservation{
				ReceivedAt: now, BundleVersion: "live", Route: route,
				ReleaseID: upstream.ReleaseID, ReleaseRole: upstream.Role, TrafficWeight: upstream.Weight,
				OriginGotConn: true, OriginConnectionReused: tc.reused,
				OriginRemoteAddr: "192.0.2.21:8000",
			}
			if tc.wrongAddress {
				observed.OriginRemoteAddr = "192.0.2.22:8000"
			}

			// A real transport may return the response while its write goroutine
			// is still reporting completion. Deliver each event explicitly.
			var trace *httptrace.ClientTrace
			write := httptrace.WroteRequestInfo{Err: tc.writeErr}
			base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
				trace = httptrace.ContextClientTrace(req.Context())
				if tc.writeBeforeResponse {
					trace.WroteRequest(write)
				}
				status := tc.originStatus
				if status == 0 {
					status = http.StatusOK
				}
				return &http.Response{StatusCode: status, Body: http.NoBody}, nil
			})
			transport := edgeProxyTransport{service: s, serviceDial: true, observation: observed, base: base}
			req := httptest.NewRequest(http.MethodPost, route.UpstreamURL, strings.NewReader("sample"))
			response, err := transport.RoundTrip(req)
			if err != nil {
				t.Fatal(err)
			}
			if !tc.writeBeforeResponse && !tc.missingWrite {
				trace.WroteRequest(write)
			}
			response.Body.Close()
			completed := observed.originTraceSnapshot()
			completed.StatusCode = http.StatusOK
			s.recordOriginDispatch(completed)
			key := originDispatchCacheKey("live", routeproof.OriginDispatchIdentity(route, upstream))
			if got := s.originDispatches[key].confirmed; got != tc.wantProof {
				t.Fatalf("dispatch confirmed = %t, want %t", got, tc.wantProof)
			}
		})
	}
}

func TestOriginDispatchDoesNotReinstateAnOlderSuccess(t *testing.T) {
	s := &Service{}
	id := "sha256:" + strings.Repeat("a", 64)
	now := time.Now()
	obs := edgeProxyObservation{OriginDispatch: id, BundleVersion: "first", ReleaseRole: model.AppReleaseRoleStable, TrafficWeight: 100}
	key := originDispatchCacheKey("first", id)
	obs.ReceivedAt, obs.StatusCode, obs.OriginDispatchDialFailed = now.Add(-time.Second), http.StatusBadGateway, true
	s.recordOriginDispatch(obs)
	obs.OriginWroteRequest = true
	obs.ReceivedAt, obs.StatusCode, obs.OriginDispatchDialFailed = now.Add(-2*time.Second), http.StatusOK, false
	s.recordOriginDispatch(obs)
	if got := s.originDispatches[key]; got.confirmed || !got.at.Equal(now.Add(-time.Second)) {
		t.Fatalf("an earlier success hid a later failure: %+v", got)
	}
	obs.ReceivedAt = now
	s.recordOriginDispatch(obs)
	if got := s.originDispatches[key]; !got.confirmed || !got.at.Equal(now) {
		t.Fatalf("a new success failed to restore evidence: %+v", got)
	}
}

func TestOriginDispatchCapabilityHeader(t *testing.T) {
	const nonce = "0123456789abcdef0123456789abcdef"
	now := time.Now().UTC()
	route := vipTestRoute("198.51.100.10", 8080, now)
	route.EdgeGroupID, route.RoutePolicy = "group-a", model.EdgeRoutePolicyEnabled
	route.PathPrefix = "/"
	makeService := func(cfg RouteBundleSourceConfig) *Service {
		s := originProbeService(t)
		s.RouteBundleSource = cfg
		bundle := model.EdgeRouteBundle{Version: "v1", ValidUntil: now.Add(time.Hour), Routes: []model.EdgeRouteBinding{route}}
		s.recordSyncSuccess(bundle, "", now, false)
		s.mu.Lock()
		s.snapshot.Healthy, s.snapshot.CaddyAppliedVersion = true, bundle.Version
		s.mu.Unlock()
		return s
	}
	probe := func(s *Service, auth string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodHead, "https://app.example.test/", nil)
		req.Header.Set(routeproof.RequestHeader, "1")
		req.Header.Set(routeproof.NonceHeader, nonce)
		if auth != "" {
			req.Header.Set(routeproof.OriginDispatchAuthorizationHeader, auth)
		}
		w := httptest.NewRecorder()
		s.ProxyHandler().ServeHTTP(w, req)
		return w
	}
	base := vipTestConfig()
	validAuth := routeproof.OriginDispatchAuthorization(base.OriginDispatchProofKey, nonce, "app.example.test", "/")

	shadowCfg := base
	shadowCfg.OriginBindingMode, shadowCfg.OriginDirectTargets, shadowCfg.OriginDispatchProofKey = edgeOriginBindingShadow, "", ""
	if w := probe(makeService(shadowCfg), ""); w.Code != http.StatusNoContent || w.Header().Get(routeproof.OriginDispatchCapabilityHeader) != "" {
		t.Fatalf("unauthenticated probe exposed capability header: status=%d cap=%q", w.Code, w.Header().Get(routeproof.OriginDispatchCapabilityHeader))
	}
	if got := probe(makeService(shadowCfg), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityModeShadow {
		t.Fatalf("shadow worker capability = %q, want %q", got, routeproof.OriginDispatchCapabilityModeShadow)
	}

	noKeyCfg := base
	noKeyCfg.OriginDispatchProofKey = "short"
	if got := probe(makeService(noKeyCfg), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityMissingProofKey {
		t.Fatalf("missing key capability = %q, want %q", got, routeproof.OriginDispatchCapabilityMissingProofKey)
	}
	if got := probe(makeService(base), "bad-auth").Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityAuthMismatch {
		t.Fatalf("bad auth capability = %q, want %q", got, routeproof.OriginDispatchCapabilityAuthMismatch)
	}

	otherTargetCfg := base
	otherTargetCfg.OriginDirectTargets = "tenant/other"
	if got := probe(makeService(otherTargetCfg), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityTargetNotEnrolled {
		t.Fatalf("unenrolled capability = %q, want %q", got, routeproof.OriginDispatchCapabilityTargetNotEnrolled)
	}
	if got := probe(makeService(base), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityReady {
		t.Fatalf("ready capability = %q, want %q", got, routeproof.OriginDispatchCapabilityReady)
	}
}
