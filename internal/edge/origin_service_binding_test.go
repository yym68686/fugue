package edge

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/model"
	"fugue/internal/originbinding"
	"fugue/internal/routeproof"
)

func vipTestRoute(ip string, port int, now time.Time) model.EdgeRouteBinding {
	upstream := model.EdgeRouteUpstream{
		ReleaseID: "stable", Weight: 100, Role: "stable",
		UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService,
		UpstreamURL: "http://" + net.JoinHostPort("backend.default.svc.cluster.local", fmt.Sprint(port)),
		RuntimeID:   "local-runtime", ServicePort: port,
		OriginBinding: &model.EdgeOriginServiceBinding{
			ClusterID: "fixture-cluster", TenantID: "tenant", AppID: "app", ReleaseID: "stable",
			RuntimeID: "local-runtime", ServiceUID: "verified-service", ClusterIP: ip, Port: port,
			IssuedAt: now.Add(-time.Minute), ValidUntil: now.Add(5 * time.Minute),
		},
	}
	return model.EdgeRouteBinding{Hostname: "app.example.test", AppID: "app", TenantID: "tenant", UpstreamURL: upstream.UpstreamURL,
		UpstreamKind: upstream.UpstreamKind, UpstreamScope: upstream.UpstreamScope, RuntimeID: upstream.RuntimeID,
		Upstreams: []model.EdgeRouteUpstream{upstream}, Status: model.EdgeRouteStatusActive}
}

func vipTestConfig() RouteBundleSourceConfig {
	return RouteBundleSourceConfig{OriginBindingMode: edgeOriginBindingDirect, OriginClusterID: "fixture-cluster", OriginDirectTargets: "tenant/app",
		OriginDispatchProofKey: "disposable origin proof key for tests"}
}

func TestOriginVIPProxyKeepsHostAndDoesNotReplayPOST(t *testing.T) {
	var attempts, dnsAttempts atomic.Int32
	finish := make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		attempts.Add(1)
		if !strings.HasPrefix(r.Host, "backend.default.svc.cluster.local:") || r.Method != http.MethodPost {
			t.Errorf("wrong logical upstream: %s %s", r.Method, r.Host)
		}
		if body, err := io.ReadAll(r.Body); err != nil || string(body) != "one business request" {
			t.Errorf("origin body = %q, %v", body, err)
		}
		_, _ = io.WriteString(w, "first\n")
		w.(http.Flusher).Flush()
		select {
		case <-finish:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "last\n")
	}))
	defer origin.Close()
	addr := origin.Listener.Addr().(*net.TCPAddr)
	route := vipTestRoute(addr.IP.String(), addr.Port, time.Now())
	// The in-process origin listens on loopback, which production bindings
	// reject. Map a synthetic Service's literal IP to that isolated listener.
	route.Upstreams[0].OriginBinding.ClusterIP = "192.0.2.21"
	s := NewServiceWithRouteBundleSource(config.EdgeConfig{}, vipTestConfig(), nil)
	s.originServiceLiteralDial = func(ctx context.Context, network, address string) (net.Conn, error) {
		if address != net.JoinHostPort("192.0.2.21", fmt.Sprint(addr.Port)) {
			return nil, errors.New("unexpected physical destination")
		}
		return (&net.Dialer{}).DialContext(ctx, network, origin.Listener.Addr().String())
	}
	transport := newDefaultEdgeProxyTransport().(*http.Transport)
	transport.DialContext = edgeOriginDialContext((&net.Dialer{}).DialContext, func(context.Context, string, string) (net.Conn, error) {
		dnsAttempts.Add(1)
		return nil, errors.New("DNS UDP and TCP unavailable")
	})
	s.proxyBase = transport
	target, _ := url.Parse(route.UpstreamURL)
	edge := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		obs := &edgeProxyObservation{Route: route, ReleaseID: "stable"}
		s.newEdgeReverseProxy(route.Hostname, target, route, obs, false, nil).ServeHTTP(w, r)
	}))
	defer edge.Close()
	defer close(finish)
	client := &http.Client{Timeout: 2 * time.Second}
	resp, err := client.Post(edge.URL, "text/plain", strings.NewReader("one business request"))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	buf := make([]byte, len("first\n"))
	if _, err := io.ReadFull(resp.Body, buf); err != nil || string(buf) != "first\n" || resp.StatusCode != http.StatusOK {
		t.Fatalf("stream did not arrive before origin completed: status=%d body=%q error=%v", resp.StatusCode, buf, err)
	}
	if attempts.Load() != 1 || dnsAttempts.Load() != 0 {
		t.Fatalf("origin attempts=%d; DNS attempts=%d", attempts.Load(), dnsAttempts.Load())
	}
}

func TestOriginVIPBadOrOldBindingNeverDials(t *testing.T) {
	now := time.Now().UTC()
	route := vipTestRoute("192.0.2.21", 8080, now)
	keys := bundleauth.NewKeyring("synthetic signing key", "fixture", "", "", nil)
	signed := bundleauth.SignEdgeRouteBundleWithKeyring(model.EdgeRouteBundle{GeneratedAt: now, Routes: []model.EdgeRouteBinding{route}}, keys, time.Hour)
	if err := bundleauth.VerifyEdgeRouteBundleWithKeyring(signed, keys, now); err != nil {
		t.Fatal(err)
	}
	changed := vipTestRoute("192.0.2.99", 8080, now)
	tampered := signed
	tampered.Routes = []model.EdgeRouteBinding{changed}
	if err := bundleauth.VerifyEdgeRouteBundleWithKeyring(tampered, keys, now); err == nil {
		t.Fatal("route signature did not cover physical destination")
	}
	s := &Service{RouteBundleSource: vipTestConfig()}
	foreign := vipTestRoute("192.0.2.21", 8080, now)
	foreign.Upstreams[0].OriginBinding.TenantID = "foreign"
	for _, check := range []struct {
		route   model.EdgeRouteBinding
		release string
		at      time.Time
		err     error
	}{
		{route, "other", now, originbinding.ErrMissing},
		{route, "stable", now.Add(5 * time.Minute), originbinding.ErrExpired},
		{foreign, "stable", now, originbinding.ErrInvalid},
	} {
		if _, direct, err := s.originServiceDial(check.route, check.release, check.at); !direct || !errors.Is(err, check.err) {
			t.Fatalf("invalid binding allowed fallback: direct=%t, err=%v", direct, err)
		}
	}
}

func TestOriginVIPActivationRequiresExactTenantAppSelection(t *testing.T) {
	now := time.Now().UTC()
	route := vipTestRoute("192.0.2.21", 8080, now)
	s := &Service{RouteBundleSource: vipTestConfig()}
	for _, target := range []string{"", "*", "tenant/*", "tenant/app,tenant/app", "tenant/app,", "tenant/app," + strings.Repeat("x", 8192)} {
		if err := validateOriginDirectTargets(edgeOriginBindingDirect, target); err == nil {
			t.Fatalf("unsafe direct target declaration admitted: %q", target)
		}
	}
	if err := validateOriginDirectTargets(edgeOriginBindingDirect, "tenant/app,tenant-beta/app"); err != nil {
		t.Fatal(err)
	}
	if err := validateOriginDirectTargets(edgeOriginBindingShadow, "tenant/app"); err == nil {
		t.Fatal("shadow accepted direct target declaration")
	}
	for _, key := range []struct{ tenant, app string }{{"other", "app"}, {"tenant", "other"}} {
		other := route
		other.TenantID, other.AppID = key.tenant, key.app
		if _, direct, err := s.originServiceDial(other, "stable", now); direct || err != nil {
			t.Fatalf("unselected route traffic changed: direct=%t err=%v", direct, err)
		}
	}
	route.Upstreams = nil
	route.UpstreamScope = "" // legacy signed bundle without a declared scope
	if _, direct, err := s.originServiceDial(route, "", now); !direct || !errors.Is(err, originbinding.ErrMissing) {
		t.Fatalf("enrolled legacy route resumed DNS: direct=%t err=%v", direct, err)
	}
}

func TestOriginVIPHonorsSelectedReleaseAndDoesNotReactivateDNS(t *testing.T) {
	now := time.Now().UTC()
	route := vipTestRoute("192.0.2.21", 8080, now)
	stable := route.Upstreams[0]
	stable.Weight = 70
	candidate := stable
	candidate.Role, candidate.ReleaseID, candidate.Weight = "candidate", "candidate", 30
	candidate.UpstreamURL = "http://candidate.default.svc.cluster.local:8080"
	grant := *stable.OriginBinding
	grant.ReleaseID, grant.ClusterIP, grant.ServiceUID = candidate.ReleaseID, "192.0.2.22", "candidate-service"
	candidate.OriginBinding = &grant
	route.Upstreams = []model.EdgeRouteUpstream{stable, candidate}
	s := &Service{RouteBundleSource: vipTestConfig()}
	for _, selected := range route.Upstreams {
		address, direct, err := s.originServiceDial(edgeRouteWithUpstream(route, selected), selected.ReleaseID, now)
		if err != nil || !direct || address.target.Addr().String() != selected.OriginBinding.ClusterIP {
			t.Fatalf("selected %s got %s direct=%t err=%v", selected.ReleaseID, address.target, direct, err)
		}
	}
	selected := edgeRouteWithUpstream(route, candidate)
	selected.Upstreams[1].OriginBinding = nil
	if _, _, err := s.originServiceDial(selected, candidate.ReleaseID, now); !errors.Is(err, originbinding.ErrMissing) {
		t.Fatalf("candidate without its own binding: %v", err)
	}
	selected.Upstreams = nil // restart with a signed legacy snapshot
	if _, _, err := s.originServiceDial(selected, "", now); !errors.Is(err, originbinding.ErrMissing) {
		t.Fatalf("legacy snapshot reenabled DNS: %v", err)
	}
	s.RouteBundleSource.OriginBindingMode = edgeOriginBindingShadow
	if _, direct, err := s.originServiceDial(selected, "", now); direct || err != nil {
		t.Fatal("shadow mode affects business dispatch")
	}
}

func TestOriginVIPRenewalDoesNotChangeLogicalRouteProof(t *testing.T) {
	now := time.Now().UTC()
	route := vipTestRoute("192.0.2.21", 8080, now)
	renewed := vipTestRoute("192.0.2.21", 8080, now.Add(5*time.Minute))
	withoutBinding := vipTestRoute("192.0.2.21", 8080, now)
	withoutBinding.Upstreams[0].OriginBinding = nil
	want, err := routeproof.Digest(withoutBinding)
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []model.EdgeRouteBinding{route, renewed} {
		if got, err := routeproof.Digest(item); err != nil || want != got {
			t.Fatalf("origin lease changed relay proof: %q != %q (%v)", want, got, err)
		}
	}
	renewed.Upstreams[0].ReleaseID = "another-release"
	if got, err := routeproof.Digest(renewed); err != nil || got == want {
		t.Fatalf("route proof stopped distinguishing actual releases: %q (%v)", got, err)
	}
}

// The isolated-cluster harness supplies a real Service VIP and blocks DNS in
// the test process's network namespace. The normal unit suite never dials it.
func TestOriginVIPIsolatedCluster(t *testing.T) {
	physical := os.Getenv("FUGUE_TEST_ISOLATED_ORIGIN_SERVICE")
	if physical == "" {
		t.Skip("requires an isolated Kubernetes Service and DNS-blocked test Pod")
	}
	ip, rawPort, err := net.SplitHostPort(physical)
	if err != nil {
		t.Fatal(err)
	}
	port, err := strconv.Atoi(rawPort)
	if err != nil {
		t.Fatal(err)
	}
	route := vipTestRoute(ip, port, time.Now())
	faultTag := os.Getenv("FUGUE_TEST_ISOLATED_ORIGIN_FAULT")
	if _, err := os.Stat("/.dockerenv"); err != nil || !strings.HasPrefix(faultTag, "vip-handoff-") || port != 8080 || net.ParseIP(ip) == nil {
		t.Fatal("fault test requires the disposable k3s Docker fixture")
	}
	installed := false
	fault := func(add bool) {
		t.Helper()
		if installed == add {
			return
		}
		args := []string{"-t", "raw", "-D", "OUTPUT"}
		if add {
			args = []string{"-t", "raw", "-I", "OUTPUT", "1"}
		}
		args = append(args, "-p", "tcp", "-d", ip, "--dport", rawPort, "-m", "comment", "--comment", faultTag, "-j", "DROP")
		if output, err := exec.CommandContext(t.Context(), "iptables", args...).CombinedOutput(); err != nil {
			t.Fatalf("isolated VIP fault %t: %v (%s)", add, err, output)
		}
		installed = add
	}
	if binary := os.Getenv("FUGUE_TEST_CADDY_BINARY"); binary != "" {
		exerciseSignedVIPThroughCaddy(t, binary, route, os.Getenv("FUGUE_TEST_ISOLATED_ORIGIN_POD"), func() { fault(true) }, func() { fault(false) })
	} else {
		exerciseVIPDispatch(t, route, os.Getenv("FUGUE_TEST_ISOLATED_ORIGIN_POD"), http.StatusGatewayTimeout, func() { fault(true) }, func() { fault(false) })
	}
}
