package edge

import (
	"context"
	"fmt"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
	"net"
	"net/http"
	"net/http/httptest"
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

func TestOriginDispatchDoesNotReinstateAnOlderSuccess(t *testing.T) {
	s := &Service{}
	id := "sha256:" + strings.Repeat("a", 64)
	now := time.Now()
	obs := edgeProxyObservation{OriginDispatch: id, BundleVersion: "first", ReleaseRole: model.AppReleaseRoleStable, TrafficWeight: 100}
	key := originDispatchCacheKey("first", id)
	obs.ReceivedAt, obs.StatusCode, obs.OriginDispatchDialFailed = now.Add(-time.Second), http.StatusBadGateway, true
	s.recordOriginDispatch(obs)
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
	baseService := func(mode edgeOriginBindingMode, key, targets string) *Service {
		s := &Service{
			cfg: &Config{EdgeID: "edge-test-1", EdgeGroupID: "group-test"},
			RouteBundleSource: RouteBundleSourceConfig{
				OriginBindingMode:      mode,
				OriginClusterID:        "cluster-a",
				OriginDirectTargets:    targets,
				OriginDispatchProofKey: key,
			},
		}
		idx := &edgeRouteIndex{
			hostMap: map[string][]edgeRouteEntry{{
				"api.example.test": {{
					binding: model.EdgeRouteBinding{
						TenantID: "tenant-a", AppID: "app-a", Host: "api.example.test",
						Upstreams: []model.EdgeRouteUpstream{{OriginClusterID: "cluster-a", Address: "10.0.0.10:8080", Service: "svc-a", ReleaseID: "rel-1"}},
					},
				}},
			}},
		}
		idx.hostMap["api.example.test"][0].binding.Version = "v1"
		s.routeIndex.Store(idx)
		s.appliedRouteVersion.Store("v1")
		return s
	}
	probe := func(s *Service, auth string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, "[https://api.example.test](https://api.example.test)"+routeproof.ProofPath, nil)
		req.Host = "api.example.test"
		req.Header.Set(routeproof.NonceHeader, "0123456789abcdef0123")
		if auth != "" {
			req.Header.Set(routeproof.OriginDispatchAuthorizationHeader, auth)
		}
		rec := httptest.NewRecorder()
		s.routeProofHandler(http.NotFoundHandler()).ServeHTTP(rec, req)
		return rec
	}
	key := "0123456789abcdef0123456789abcdef"
	validAuth := routeproof.OriginDispatchAuthorization(key, "0123456789abcdef0123", "api.example.test", routeproof.ProofPath)
	if rec := probe(baseService(edgeOriginBindingShadow, "", ""), ""); rec.Header().Get(routeproof.OriginDispatchCapabilityHeader) != "" {
		t.Fatalf("unauthenticated probe exposed capability header: %q", rec.Header().Get(routeproof.OriginDispatchCapabilityHeader))
	}
	if got := probe(baseService(edgeOriginBindingShadow, "", ""), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityModeShadow {
		t.Fatalf("shadow worker capability = %q, want %q", got, routeproof.OriginDispatchCapabilityModeShadow)
	}
	if got := probe(baseService(edgeOriginBindingDirect, "short", "tenant-a/app-a"), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityMissingProofKey {
		t.Fatalf("missing key capability = %q, want %q", got, routeproof.OriginDispatchCapabilityMissingProofKey)
	}
	if got := probe(baseService(edgeOriginBindingDirect, key, "tenant-a/app-a"), "bad-auth").Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityAuthMismatch {
		t.Fatalf("bad auth capability = %q, want %q", got, routeproof.OriginDispatchCapabilityAuthMismatch)
	}
	if got := probe(baseService(edgeOriginBindingDirect, key, "tenant-a/other"), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityTargetNotEnrolled {
		t.Fatalf("unenrolled capability = %q, want %q", got, routeproof.OriginDispatchCapabilityTargetNotEnrolled)
	}
	if got := probe(baseService(edgeOriginBindingDirect, key, "tenant-a/app-a"), validAuth).Header().Get(routeproof.OriginDispatchCapabilityHeader); got != routeproof.OriginDispatchCapabilityReady {
		t.Fatalf("ready capability = %q, want %q", got, routeproof.OriginDispatchCapabilityReady)
	}
}
