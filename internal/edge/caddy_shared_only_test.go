package edge

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/json"
	"fugue/internal/config"
	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func sharedOnlyTLSFixture(t *testing.T) (*Service, model.EdgeRouteBundle, string) {
	t.Helper()
	host := "customer.example.test"
	bundle := testBundle("shared-cert")
	route := bundle.Routes[0]
	route.Hostname, route.RouteKind, route.TLSPolicy = host, model.EdgeRouteKindCustomDomain, model.EdgeRouteTLSPolicyCustomDomain
	bundle.Routes = []model.EdgeRouteBinding{route}
	bundle.TLSAllowlist = []model.EdgeTLSAllowlistEntry{{Hostname: host, AppID: route.AppID, TenantID: route.TenantID, Status: model.AppDomainStatusVerified, TLSStatus: model.AppDomainTLSStatusReady}}
	s := NewService(config.EdgeConfig{APIURL: "https://api.example.test", EdgeToken: "synthetic-edge", EdgeGroupID: route.EdgeGroupID, CaddyEnabled: true, CaddyListenAddr: "127.0.0.1:18443", CaddyProxyListenAddr: "127.0.0.1:7833", CaddyTLSMode: caddyTLSModeSharedOnly, CaddyDataDir: t.TempDir(), CaddySharedTLSEnabled: true}, nil)
	return s, bundle, host
}

func TestSharedOnlyRenewalRetainsPreviousConfigurationMaterial(t *testing.T) {
	s, _, host := sharedOnlyTLSFixture(t)
	now := time.Now().UTC()
	oldCert, oldKey := testCaddyTLSKeyPairAt(t, host, now.Add(-time.Hour), now.Add(24*time.Hour))
	testkit.NoErr(t, testkit.Err(s.installSharedCaddyTLSCertificate(host, caddyTLSCertificateBundle{CertificatePEM: oldCert, PrivateKeyPEM: oldKey, IssuerStorage: defaultCaddyIssuerStorage})))
	oldCertPath, oldKeyPath, _, ok := s.loadedCaddyTLSFiles(host)
	testkit.Require(t, ok, "old certificate not loadable")
	oldCertificate, _ := os.ReadFile(oldCertPath)
	oldPrivate, _ := os.ReadFile(oldKeyPath)
	newCert, newKey := testCaddyTLSKeyPairAt(t, host, now.Add(-time.Hour), now.Add(60*24*time.Hour))
	testkit.NoErr(t, testkit.Err(s.installSharedCaddyTLSCertificate(host, caddyTLSCertificateBundle{CertificatePEM: newCert, PrivateKeyPEM: newKey, IssuerStorage: defaultCaddyIssuerStorage})))
	newCertPath, newKeyPath, _, ok := s.loadedCaddyTLSFiles(host)
	testkit.Require(t, !(!ok || newCertPath == oldCertPath || newKeyPath == oldKeyPath), "renewal reused mutable configuration paths")
	retainedCert, err := os.ReadFile(oldCertPath)
	testkit.Require(t, !(err != nil || string(retainedCert) != string(oldCertificate)), "previous certificate lost", err)
	retainedKey, err := os.ReadFile(oldKeyPath)
	testkit.Require(t, !(err != nil || string(retainedKey) != string(oldPrivate)), "previous private key lost", err)
	testkit.WantErr(t, testkit.Err(s.installSharedCaddyTLSCertificate(host, caddyTLSCertificateBundle{CertificatePEM: oldCert, PrivateKeyPEM: oldKey, IssuerStorage: defaultCaddyIssuerStorage})), "older certificate replaced renewal")
}

func TestSharedOnlyTLSValidatesAndReloadsSharedCertificate(t *testing.T) {
	s, bundle, host := sharedOnlyTLSFixture(t)
	loads := 0
	admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, !(r.URL.Path != "/load" || r.Header.Get("Cache-Control") != "must-revalidate"), "certificate update requires a real Caddy reload")
		loads++
	}))
	defer admin.Close()
	s.Config.CaddyAdminURL = admin.URL
	mustNoErr(t, s.validateConfig())
	for i := 0; i < 2; i++ {
		cert, key := testCaddyTLSKeyPairAt(t, host, time.Now().Add(-60*24*time.Hour), time.Now().Add(time.Hour))
		testkit.NoErr(t, testkit.Err(s.installSharedCaddyTLSCertificate(host, caddyTLSCertificateBundle{CertificatePEM: cert, PrivateKeyPEM: key, IssuerStorage: defaultCaddyIssuerStorage})))
		if _, _, _, ok := s.loadedCaddyTLSFiles(host); !ok {
			t.Fatal("valid shared certificate was not loaded")
		}
		testkit.NoErr(t, testkit.Err(s.applyCaddyConfigOnly(context.Background(), bundle)))
	}
	testkit.Require(t, loads == 2, "shared certificate replacement did not reload Caddy", loads)
	if _, err := s.applyCaddyConfigOnly(context.Background(), bundle); err != nil || loads != 2 {
		t.Fatal("unchanged shared certificate caused reload", err, loads)
	}
	certPath, _, _, _ := s.loadedCaddyTLSFiles(host)
	mustNoErr(t, os.WriteFile(certPath, []byte("corrupt"), 0600))
	if _, _, _, ok := s.loadedCaddyTLSFiles(host); ok {
		t.Fatal("corrupt shared material accepted")
	}
	raw, _, err := s.buildCaddyConfig(bundle)
	testkit.Require(t, !(err != nil || strings.Contains(string(raw), "load_files") || strings.Contains(string(raw), "on_demand")), "missing shared certificate enabled issuance", err)
	w := httptest.NewRecorder()
	s.handleTLSAsk(w, httptest.NewRequest("GET", "/edge/tls/ask?domain="+host, nil))
	testkit.Require(t, w.Code == http.StatusForbidden, "shared-only worker granted ACME permission")
	s.Config.CaddySharedTLSEnabled = false
	testkit.Require(t, s.validateConfig() != nil, "shared-only mode accepted disabled synchronization")
}

func TestRealCaddySharedOnlyServesAndReloadsWithoutIssuance(t *testing.T) {
	binary := os.Getenv("FUGUE_TEST_CADDY_BINARY")
	if binary == "" {
		t.Skip("set FUGUE_TEST_CADDY_BINARY for isolated real TLS validation")
	}
	s, bundle, host := sharedOnlyTLSFixture(t)
	freeAddress := func() string {
		l := testkit.Must(net.Listen("tcp", "127.0.0.1:0"))(t)
		defer l.Close()
		return l.Addr().String()
	}
	s.Config.CaddyListenAddr = freeAddress()
	s.Config.CaddyAdminURL = "http://" + freeAddress()
	s.Config.CaddyHTTPListenAddr = freeAddress()
	s.Config.CaddyProxyProtocolEnabled = true
	proxy := httptest.NewServer(http.HandlerFunc(s.handleProxy))
	defer proxy.Close()
	s.Config.CaddyProxyListenAddr = proxy.Listener.Addr().String()
	install := func() {
		cert, key := testCaddyTLSKeyPairAt(t, host, time.Now().Add(-60*24*time.Hour), time.Now().Add(time.Hour))
		testkit.NoErr(t, testkit.Err(s.installSharedCaddyTLSCertificate(host, caddyTLSCertificateBundle{CertificatePEM: cert, PrivateKeyPEM: key, IssuerStorage: defaultCaddyIssuerStorage})))
	}
	install()
	raw, _, err := s.buildCaddyConfig(bundle)
	mustNoErr(t, err)
	var document map[string]any
	mustNoErr(t, json.Unmarshal(raw, &document))
	document["storage"] = map[string]any{"module": "file_system", "root": s.Config.CaddyDataDir}
	raw, _ = json.Marshal(document)
	dir := t.TempDir()
	configFile := filepath.Join(dir, "config.json")
	mustNoErr(t, os.WriteFile(configFile, raw, 0600))
	ctx, cancel := context.WithCancel(context.Background())
	logFile, err := os.Create(filepath.Join(dir, "caddy.log"))
	mustNoErr(t, err)
	defer logFile.Close()
	cmd := exec.CommandContext(ctx, binary, "run", "--config", configFile)
	cmd.Env = append(os.Environ(), "XDG_CONFIG_HOME="+dir, "XDG_DATA_HOME="+dir)
	cmd.Stdout, cmd.Stderr = logFile, logFile
	if err := cmd.Start(); err != nil {
		cancel()
		t.Fatal(err)
	}
	defer func() { cancel(); _ = cmd.Wait() }()
	deadline := time.Now().Add(10 * time.Second)
	for {
		// The admin endpoint starts before the TLS application.
		conn, err := net.DialTimeout("tcp", s.Config.CaddyListenAddr, 200*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			logs, _ := os.ReadFile(logFile.Name())
			t.Fatal("Caddy did not start", string(logs))
		}
		time.Sleep(50 * time.Millisecond)
	}
	testFrontHTTP01(t, s, freeAddress())
	certificate := func(name string) ([32]byte, error) {
		// This isolated fixture deliberately uses self-signed certificates.
		conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", s.Config.CaddyListenAddr, &tls.Config{ServerName: name, InsecureSkipVerify: true})
		if err != nil {
			return [32]byte{}, err
		}
		defer conn.Close()
		return sha256.Sum256(conn.ConnectionState().PeerCertificates[0].Raw), nil
	}
	before, err := certificate(host)
	mustNoErr(t, err)
	testkit.WantErr(t, testkit.Err(certificate("unconfigured.example.test")), "unconfigured hostname acquired certificate")
	install()
	testkit.NoErr(t, testkit.Err(s.applyCaddyConfigOnly(ctx, bundle)))
	after, err := certificate(host)
	testkit.Require(t, !(err != nil || after == before), "real Caddy failed to reload shared certificate", err)
	logs, _ := os.ReadFile(logFile.Name())
	testkit.NotContainsAny(t, string(logs), "obtaining certificate", "renewing certificate", "renewal info", "registering account")
}

// An alias without a route or a certificate needs its first proof over plain HTTP.
func testFrontHTTP01(t *testing.T, s *Service, address string) {
	t.Helper()
	const host = "before-enrollment.example.test"
	const token = "test_HTTP01_proof_123456"
	const proof = token + ".test-public-authorization"
	authority := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/acme/http-01/"+host+"/"+token {
			http.NotFound(w, r)
			return
		}
		io.WriteString(w, proof)
	}))
	defer authority.Close()
	s.Config.ACMEChallengeAPIURL = authority.URL
	s.HTTPClient = authority.Client()
	target := edgegroupfront.SlotTargets{HTTPAddress: s.Config.CaddyHTTPListenAddr}
	front := edgegroupfront.NewService(edgegroupfront.Config{
		HTTPMode: edgegroupfront.HTTPModeTCP, HTTPListenAddr: address, ProxyProtocol: true,
		Slots: map[string]edgegroupfront.SlotTargets{"a": target, "b": target},
	}, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- front.Run(ctx) }()
	client := http.Client{Timeout: 4 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(3 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", address, 200*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		select {
		case err := <-done:
			t.Fatal(err)
		case <-time.After(20 * time.Millisecond):
			if time.Now().After(deadline) {
				t.Fatal("Front failed to listen", err)
			}
		}
	}
	for _, check := range []struct {
		path     string
		status   int
		location string
	}{
		{"/.well-known/acme-challenge/" + token, 200, ""},
		{"/.well-known/acme-challenge/" + token + "x", 404, ""},
		{"/ordinary?keep=query", 308, "https://" + host + "/ordinary?keep=query"},
	} {
		req := testkit.Must(http.NewRequest(http.MethodGet, "http://"+address+check.path, nil))(t)
		req.Host = host
		resp := testkit.Must(client.Do(req))(t)
		body := testkit.Must(io.ReadAll(resp.Body))(t)
		resp.Body.Close()
		if resp.StatusCode != check.status || resp.Header.Get("Location") != check.location ||
			(check.status == 200 && (string(body) != proof || resp.Header.Get("Cache-Control") != "no-store")) {
			t.Fatalf("HTTP bootstrap %s returned %d, location %q, body %q", check.path, resp.StatusCode, resp.Header.Get("Location"), body)
		}
	}
	client.CloseIdleConnections()
	cancel()
	if err := <-done; err != context.Canceled {
		t.Fatal(err)
	}
}
