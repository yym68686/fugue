package edge

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/originbinding"
	"fugue/internal/routeprobe"
	"fugue/internal/routeproof"
)

// Recover a real signed cache without contacting the authority after its
// reserved Service IP has been reassigned to a different tenant.
func TestOriginVIPColdStartRejectsReusedAddress(t *testing.T) {
	ip := os.Getenv("FUGUE_TEST_REUSED_ORIGIN_VIP")
	if ip == "" {
		t.Skip("requires allocator reuse in the disposable K3s fixture")
	}
	until, err := time.Parse(time.RFC3339, os.Getenv("FUGUE_TEST_RETIRED_ORIGIN_EXPIRY"))
	uid, gate := os.Getenv("FUGUE_TEST_RETIRED_ORIGIN_UID"), os.Getenv("FUGUE_TEST_ORIGIN_REUSE_GATE")
	if _, isolated := os.Stat("/.dockerenv"); isolated != nil || err != nil || net.ParseIP(ip) == nil || uid == "" || !strings.HasPrefix(gate, "/tmp/vip-handoff-") || filepath.Clean(gate) != gate {
		t.Fatal("invalid isolated origin lease fixture")
	}
	cachePath := filepath.Join(t.TempDir(), "signed.json")
	now := time.Now()
	route := vipTestRoute(ip, 8080, now)
	lease := route.Upstreams[0].OriginBinding
	lease.ServiceUID, lease.ValidUntil = uid, until
	if _, _, err := originbinding.Target(route, route.Upstreams[0], vipTestConfig().OriginClusterID, now); err != nil {
		t.Fatalf("old grant must be valid when the Worker caches it: %v", err)
	}
	worker, _, _ := bootstrapSignedGroupRoute(t, model.EdgeRouteIntent{
		Hostname: route.Hostname, RouteKind: model.EdgeRouteKindPlatformDomain,
		TenantID: route.TenantID, AppID: route.AppID, RuntimeID: route.RuntimeID,
		UpstreamKind: route.UpstreamKind, UpstreamScope: route.UpstreamScope,
		UpstreamURL: route.UpstreamURL, Upstreams: route.Upstreams, ServicePort: lease.Port,
	}, func(s *Service) {
		direct := vipTestConfig()
		s.RouteBundleSource.OriginBindingMode = direct.OriginBindingMode
		s.RouteBundleSource.OriginClusterID = direct.OriginClusterID
		s.RouteBundleSource.OriginDirectTargets = direct.OriginDirectTargets
		s.RouteBundleSource.OriginDispatchProofKey = direct.OriginDispatchProofKey
		s.Config.CaddyEnabled = false
		s.Config.CachePath = cachePath
	})
	before, ok := worker.Bundle()
	if !ok || len(before.Routes) != 1 || len(before.Routes[0].Upstreams) != 1 || before.Routes[0].Upstreams[0].OriginBinding == nil ||
		!before.Routes[0].Upstreams[0].OriginBinding.ValidUntil.Equal(until) {
		t.Fatal("the signed publication omitted the reserved origin lease")
	}
	if err := os.WriteFile(gate+".cached", nil, 0o600); err != nil {
		t.Fatal(err)
	}
	deadline := time.NewTimer(95 * time.Second)
	defer deadline.Stop()
	poll := time.NewTicker(250 * time.Millisecond)
	defer poll.Stop()
	for {
		if _, err := os.Stat(gate); err == nil {
			break
		} else if !os.IsNotExist(err) {
			t.Fatal(err)
		}
		select {
		case <-deadline.C:
			t.Fatal("Kubernetes did not reassign the old VIP")
		case <-poll.C:
		}
	}
	if time.Now().Before(until.Add(originbinding.ClockMargin)) {
		t.Fatal("fixture reassigned the address before its lease fence expired")
	}
	// New process-local state: no SyncOnce, no in-memory bundle and no
	// dispatch evidence. Only the original signed cache can supply the route.
	restarted := NewServiceWithEdgeSources(worker.Config, worker.RouteBundleSource, InventoryProducerConfig{}, log.New(io.Discard, "", 0))
	if err := restarted.LoadCache(); err != nil {
		t.Fatal(err)
	}
	if loaded, ok := restarted.Bundle(); !ok || loaded.Version != before.Version || !loaded.ValidUntil.Equal(before.ValidUntil) {
		t.Fatal("cold Worker did not recover the original signed publication")
	}
	dials, expired := edgeOriginDirectDials.Load(), edgeOriginDirectExpired.Load()
	response := httptest.NewRecorder()
	restarted.ProxyHandler().ServeHTTP(response, httptest.NewRequest(http.MethodGet, "http://"+route.Hostname+"/", nil))
	if response.Code != http.StatusServiceUnavailable || strings.TrimSpace(response.Body.String()) != originbinding.ErrExpired.Error() ||
		edgeOriginDirectDials.Load() != dials || edgeOriginDirectExpired.Load() != expired+1 {
		t.Fatalf("stale snapshot did not reject the reused origin before dialing: status=%d body=%q", response.Code, response.Body.String())
	}
}

// Exercise the actual signed publication and Caddy apply path before checking
// the retirement proof through the same TLS listener as application traffic.
func exerciseSignedVIPThroughCaddy(t *testing.T, binary string, route model.EdgeRouteBinding, wantPod string, block, unblock func()) {
	t.Helper()
	var client *http.Client
	var observerCA string
	started := time.Now().UTC()
	if os.Getenv("FUGUE_TEST_VIP_OBSERVER_BINARY") != "" {
		observerCA = filepath.Join(t.TempDir(), "rehearsal-ca.pem")
	}
	s, _, _ := bootstrapSignedGroupRoute(t, model.EdgeRouteIntent{
		Hostname: route.Hostname, RouteKind: model.EdgeRouteKindPlatformDomain,
		TenantID: route.TenantID, AppID: route.AppID, RuntimeID: route.RuntimeID,
		UpstreamKind: route.UpstreamKind, UpstreamScope: route.UpstreamScope,
		UpstreamURL: route.UpstreamURL, Upstreams: route.Upstreams, ServicePort: route.Upstreams[0].ServicePort,
	}, func(s *Service) {
		direct := vipTestConfig()
		s.RouteBundleSource.OriginBindingMode = direct.OriginBindingMode
		s.RouteBundleSource.OriginClusterID = direct.OriginClusterID
		s.RouteBundleSource.OriginDirectTargets = direct.OriginDirectTargets
		s.RouteBundleSource.OriginDispatchProofKey = direct.OriginDispatchProofKey
		s.Config.APIURL = "http://127.0.0.1:1" // unavailable Core, without a DNS lookup
		s.Config.CachePath = filepath.Join(t.TempDir(), "verified.json")
		s.originServiceLiteralDial = (&net.Dialer{Timeout: 2 * time.Second}).DialContext
		client = startSignedVIPCaddy(t, s, binary, route.Hostname, observerCA)
	})
	bundle, ok := s.Bundle()
	if !ok || len(bundle.Routes) != 1 || len(bundle.Routes[0].Upstreams) != 1 || s.Status().CaddyAppliedVersion != bundle.Version {
		t.Fatal("signed authority publication was not applied by Caddy", s.Status())
	}
	wantIdentity := routeproof.OriginDispatchIdentity(route, route.Upstreams[0])
	if wantIdentity == "" || routeproof.OriginDispatchIdentity(bundle.Routes[0], bundle.Routes[0].Upstreams[0]) != wantIdentity {
		t.Fatal("signed publication changed the verified physical binding")
	}
	observeRetirement := func(ready bool) {
		t.Helper()
		observer := os.Getenv("FUGUE_TEST_VIP_OBSERVER_BINARY")
		if observer == "" {
			return
		}
		// Inputs come from the signed desired publication, not from the
		// Worker proof endpoint. The observer obtains its own live proof.
		fixture, err := json.Marshal(struct {
			Route                    model.EdgeRouteBinding
			Version, EdgeID, GroupID string
			NotBefore                time.Time
			Ready                    bool
		}{bundle.Routes[0], bundle.Version, s.Config.EdgeID, s.Config.EdgeGroupID, started, ready})
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), observer, "-test.run", "^TestOriginVIPRetirementThroughLiveCaddy$", "-test.v", "-test.timeout=15s")
		cmd.Env = append(os.Environ(), "SSL_CERT_FILE="+observerCA, "FUGUE_TEST_VIP_OBSERVER_CASE="+string(fixture))
		if output, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("live Controller retirement check ready=%t: %v\n%s", ready, err, output)
		} else {
			t.Logf("live Controller retirement check ready=%t: %s", ready, output)
		}
	}
	request := func(method string, proof bool) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, "https://"+route.Hostname+"/", nil)
		if err != nil {
			t.Fatal(err)
		}
		if method == http.MethodHead {
			req.Header.Set(routeproof.RequestHeader, "1")
			req.Header.Set(routeproof.NonceHeader, "0123456789abcdef0123456789abcdef")
			if proof {
				req.Header.Set(routeproof.OriginDispatchAuthorizationHeader, routeproof.OriginDispatchAuthorization(s.RouteBundleSource.OriginDispatchProofKey, req.Header.Get(routeproof.NonceHeader), req.Host, req.URL.Path))
			}
		}
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	probe := func(auth, ready bool) {
		t.Helper()
		res := request(http.MethodHead, auth)
		defer res.Body.Close()
		proof, err := routeprobe.ParseResponse(res, "0123456789abcdef0123456789abcdef", time.Now())
		if err != nil || res.StatusCode != http.StatusNoContent || proof.Version != bundle.Version || proof.AppTrafficDigest == "" {
			t.Fatalf("signed route proof through Caddy: status=%d proof=%+v err=%v", res.StatusCode, proof, err)
		}
		if ready && (proof.OriginDispatch == nil || !proof.OriginDispatch.Valid(time.Now(), started) || proof.OriginDispatch.Identity != wantIdentity) || !ready && proof.OriginDispatch != nil {
			t.Fatalf("unexpected retirement evidence through Caddy: ready=%t proof=%+v", ready, proof.OriginDispatch)
		}
	}
	business := func(wantStatus int) {
		t.Helper()
		res := request(http.MethodGet, false)
		defer res.Body.Close()
		body, err := io.ReadAll(res.Body)
		if err != nil || res.StatusCode != wantStatus || wantStatus == http.StatusOK && strings.TrimSpace(string(body)) != wantPod {
			t.Fatalf("VIP through Caddy: status=%d body=%q err=%v", res.StatusCode, body, err)
		}
	}
	probe(true, false)
	observeRetirement(false)
	business(http.StatusOK)
	probe(false, false)
	probe(true, true)
	observeRetirement(true)
	block()
	business(http.StatusGatewayTimeout)
	probe(true, false)
	observeRetirement(false)
	unblock()
	probe(true, false)
	observeRetirement(false)
	started = time.Now().UTC()
	business(http.StatusOK)
	probe(true, true)
	observeRetirement(true)
	testVIPStreamingPOST(t, client, route.Hostname, os.Getenv("FUGUE_TEST_ISOLATED_ORIGIN_FAULT"), wantPod)
	t.Logf("signed authority -> Worker -> Caddy TLS -> revision VIP: real replacement reply verified; fault cleared dispatch evidence and one new successful request restored it (publication=%s)", bundle.Version)
}

func testVIPStreamingPOST(t *testing.T, client *http.Client, host, namespace, wantPod string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://"+host+"/stream", strings.NewReader("one VIP dispatch"))
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	first := "data: " + wantPod + "\n\n"
	buf := make([]byte, len(first))
	if _, err := io.ReadFull(res.Body, buf); err != nil || string(buf) != first || res.StatusCode != http.StatusOK {
		t.Fatalf("first POST event: status=%d event=%q error=%v", res.StatusCode, buf, err)
	}
	// Signal the origin out of band, after the first event arrives. This
	// does not depend on the fixture listener accepting another connection.
	gate := exec.CommandContext(ctx, "kubectl", "-n", namespace, "exec", "pod/"+wantPod, "--", "touch", "/tmp/stream-release")
	if output, err := gate.CombinedOutput(); err != nil {
		t.Fatalf("release fixture stream: %v\n%s", err, output)
	}
	if tail, err := io.ReadAll(res.Body); err != nil || string(tail) != "data: complete\n\n" {
		t.Fatalf("final POST event: event=%q error=%v", tail, err)
	}
}

func startSignedVIPCaddy(t *testing.T, s *Service, binary, host, observerCA string) *http.Client {
	t.Helper()
	var listeners []net.Listener
	for range 2 {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { l.Close() })
		listeners = append(listeners, l)
	}
	admin, ingress := listeners[0].Addr().String(), listeners[1].Addr().String()
	for _, l := range listeners {
		l.Close()
	}
	worker := httptest.NewServer(s.ProxyHandler())
	t.Cleanup(worker.Close)
	state := t.TempDir()
	cert, key := testCaddyTLSKeyPairAt(t, host, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	if observerCA != "" {
		ingress = "11.0.0.2:443" // bound to loopback in the isolated K3s container
		if err := os.WriteFile(observerCA, []byte(cert+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	for name, content := range map[string]string{
		"tls.crt": cert, "tls.key": key,
		"admin.json": fmt.Sprintf(`{"admin":{"listen":%q,"config":{"persist":false}},"apps":{}}`, admin),
	} {
		if err := os.WriteFile(filepath.Join(state, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	logPath := filepath.Join(state, "caddy.log")
	log, err := os.Create(logPath)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { log.Close() })
	ctx, cancel := context.WithCancel(t.Context())
	t.Cleanup(cancel)
	cmd := exec.CommandContext(ctx, binary, "run", "--config", filepath.Join(state, "admin.json"))
	cmd.Dir, cmd.Stdout, cmd.Stderr = state, log, log
	cmd.Env = append(os.Environ(), "XDG_CONFIG_HOME="+state, "XDG_DATA_HOME="+state)
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	t.Cleanup(func() {
		cancel()
		<-done
		if t.Failed() {
			if output, err := os.ReadFile(logPath); err == nil {
				t.Logf("isolated Caddy log: %s", output)
			}
		}
	})
	for deadline := time.Now().Add(5 * time.Second); ; {
		conn, err := net.DialTimeout("tcp", admin, 50*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("isolated Caddy admin did not start", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	s.Config.CaddyAdminURL = "http://" + admin
	s.Config.CaddyListenAddr, s.Config.CaddyProxyListenAddr = ingress, worker.Listener.Addr().String()
	s.Config.CaddyTLSMode = caddyTLSModeSharedOnly
	s.Config.CaddySharedTLSEnabled = true
	s.Config.CaddyDataDir = filepath.Join(state, "caddy-data")
	s.Config.CaddyStaticTLSCertFile = filepath.Join(state, "tls.crt")
	s.Config.CaddyStaticTLSKeyFile = filepath.Join(state, "tls.key")
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(cert + "\n")) {
		t.Fatal("invalid fixture TLS certificate")
	}
	transport := &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: roots, MinVersion: tls.VersionTLS12},
		DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
			return (&net.Dialer{}).DialContext(ctx, network, ingress)
		},
	}
	t.Cleanup(transport.CloseIdleConnections)
	return &http.Client{Transport: transport, Timeout: 6 * time.Second}
}
