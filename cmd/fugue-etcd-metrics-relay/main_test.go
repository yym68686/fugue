package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPrivateListenerAddress(t *testing.T) {
	for _, addr := range []string{"127.0.0.1:9443", "10.3.2.1:9443", "[fd00::1]:9443", "100.64.0.10:9443"} {
		if err := privateListenerAddress(addr); err != nil {
			t.Errorf("rejected %s: %v", addr, err)
		}
	}
	for _, addr := range []string{"", ":9443", "0.0.0.0:9443", "[::]:9443", "192.0.2.4:9443", "localhost:9443", "10.3.2.1:0"} {
		if err := privateListenerAddress(addr); err == nil {
			t.Errorf("allowed %s", addr)
		}
	}
}

func TestKubeletOnlyDoesNotServeEtcdOrHostMetrics(t *testing.T) {
	if _, err := metricsEndpointHandler("", true); err == nil {
		t.Fatal("kubelet-only mode accepted missing credentials")
	}
	dir := t.TempDir()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), IsCA: true,
		BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, root, root, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "ca.crt"), pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0600); err != nil {
		t.Fatal(err)
	}
	handler, err := metricsEndpointHandler(dir, true)
	if err != nil {
		t.Fatal(err)
	}
	for _, target := range []string{"/metrics", "/host-metrics", "/pods", "/kubelet-cadvisor?extra=1"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
		if w.Code != http.StatusNotFound {
			t.Errorf("%s returned %d", target, w.Code)
		}
	}
	for _, target := range []string{"/kubelet-metrics", "/kubelet-cadvisor"} {
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, httptest.NewRequest("GET", target, nil))
		if w.Code != http.StatusBadGateway || !strings.Contains(w.Body.String(), "credentials unavailable") {
			t.Errorf("%s did not require its projected credential: %d", target, w.Code)
		}
	}
}

func TestRelayUsesOneFixedReadOnlyRequest(t *testing.T) {
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodGet || r.RequestURI != "/metrics" || r.Header.Get("Authorization") != "" {
			t.Errorf("unexpected upstream request: %s %s", r.Method, r.RequestURI)
		}
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, "etcd_server_has_leader 1\n")
	}))
	defer upstream.Close()
	relay := relayHandler(upstream.URL + "/metrics")
	for _, tc := range []struct {
		method, path string
		status       int
	}{
		{"GET", "/health", 404}, {"POST", "/metrics", 405}, {"GET", "/metrics?debug=1", 404},
		{"GET", "/%6detrics", 404}, {"CONNECT", "127.0.0.1:2381", 404}, {"GET", "/metrics", 200},
	} {
		r := httptest.NewRequest(tc.method, tc.path, nil)
		r.Header.Set("Authorization", "Bearer synthetic-no-forward")
		w := httptest.NewRecorder()
		relay.ServeHTTP(w, r)
		if w.Code != tc.status || (w.Code == 200 && w.Body.String() != "etcd_server_has_leader 1\n") {
			t.Errorf("%s %s returned %d", tc.method, tc.path, w.Code)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("invalid requests reached loopback: total=%d", calls.Load())
	}
}

func TestRelayRejectsRedirectAndOversizedBodyWithoutLeakingBytes(t *testing.T) {
	var redirected atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/oversized":
			w.Header().Set("Content-Type", "text/plain; version=0.0.4")
			w.WriteHeader(http.StatusOK)
			w.(http.Flusher).Flush() // No Content-Length; enforce bound while reading.
			_, _ = io.Copy(w, strings.NewReader(strings.Repeat("m", maxBody+1)))
		case "/redirect":
			http.Redirect(w, r, "/never", http.StatusTemporaryRedirect)
		case "/never":
			redirected.Add(1)
		case "/unexpected":
			_, _ = io.WriteString(w, "not a Prometheus exposition")
		}
	}))
	defer upstream.Close()
	for _, path := range []string{"/oversized", "/redirect", "/unexpected"} {
		w := httptest.NewRecorder()
		relayHandler(upstream.URL+path).ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if w.Code != http.StatusBadGateway || w.Body.Len() > 120 {
			t.Errorf("%s leaked its upstream response", path)
		}
	}
	if redirected.Load() != 0 {
		t.Fatal("upstream followed a redirect")
	}
}

func TestRelayTLSRequiresTrustedExactScraperIdentity(t *testing.T) {
	now := time.Now()
	makeCert := func(template, parent *x509.Certificate, parentKey *ecdsa.PrivateKey) (tls.Certificate, *x509.Certificate, *ecdsa.PrivateKey) {
		t.Helper()
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		if parent == nil {
			parent, parentKey = template, key
		}
		der, err := x509.CreateCertificate(rand.Reader, template, parent, key.Public(), parentKey)
		if err != nil {
			t.Fatal(err)
		}
		cert, err := x509.ParseCertificate(der)
		if err != nil {
			t.Fatal(err)
		}
		return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: cert}, cert, key
	}
	newCA := func(serial int64) (*x509.Certificate, *ecdsa.PrivateKey) {
		_, cert, key := makeCert(&x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}, nil, nil)
		return cert, key
	}
	trusted, trustedKey := newCA(1)
	foreign, foreignKey := newCA(2)
	leaf := func(serial int64, name string, kind x509.ExtKeyUsage, ca *x509.Certificate, key *ecdsa.PrivateKey) tls.Certificate {
		pair, _, _ := makeCert(&x509.Certificate{SerialNumber: big.NewInt(serial), NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour), DNSNames: []string{name}, KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{kind}}, ca, key)
		return pair
	}
	roots := x509.NewCertPool()
	roots.AddCert(trusted)
	listener := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }))
	listener.TLS = relayTLS(leaf(3, "relay.example", x509.ExtKeyUsageServerAuth, trusted, trustedKey), roots, "scraper.example")
	listener.StartTLS()
	defer listener.Close()
	for _, tc := range []struct {
		name string
		cert []tls.Certificate
		ok   bool
	}{
		{"valid", []tls.Certificate{leaf(4, "scraper.example", x509.ExtKeyUsageClientAuth, trusted, trustedKey)}, true},
		{"wrong name", []tls.Certificate{leaf(5, "other.example", x509.ExtKeyUsageClientAuth, trusted, trustedKey)}, false},
		{"foreign CA", []tls.Certificate{leaf(6, "scraper.example", x509.ExtKeyUsageClientAuth, foreign, foreignKey)}, false},
		{"no certificate", nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			transport := &http.Transport{TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, ServerName: "relay.example", RootCAs: roots,
				GetClientCertificate: func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
					if len(tc.cert) == 1 {
						return &tc.cert[0], nil
					}
					return &tls.Certificate{}, nil
				}}}
			defer transport.CloseIdleConnections()
			client := &http.Client{Transport: transport, Timeout: 3 * time.Second}
			resp, err := client.Get(listener.URL + "/metrics")
			if err == nil {
				_ = resp.Body.Close()
				if resp.StatusCode != 200 {
					err = errors.New("unexpected authenticated response")
				}
			}
			if (err == nil) != tc.ok {
				t.Fatalf("TLS result %v, expected success=%v", err, tc.ok)
			}
		})
	}
	t.Run("replace trust without restarting the listener", func(t *testing.T) {
		dir := t.TempDir()
		pair := leaf(7, "relay.example", x509.ExtKeyUsageServerAuth, trusted, trustedKey)
		key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
		if err != nil {
			t.Fatal(err)
		}
		publish := func(generation string, ca *x509.Certificate) {
			t.Helper()
			path := filepath.Join(dir, generation)
			if err := os.Mkdir(path, 0700); err != nil {
				t.Fatal(err)
			}
			for name, block := range map[string]*pem.Block{
				"tls.crt":       {Type: "CERTIFICATE", Bytes: pair.Certificate[0]},
				"tls.key":       {Type: "PRIVATE KEY", Bytes: key},
				"client-ca.crt": {Type: "CERTIFICATE", Bytes: ca.Raw},
			} {
				if err := os.WriteFile(filepath.Join(path, name), pem.EncodeToMemory(block), 0600); err != nil {
					t.Fatal(err)
				}
			}
			next := filepath.Join(dir, "..data-next")
			if err := os.Symlink(generation, next); err != nil {
				t.Fatal(err)
			}
			if err := os.Rename(next, filepath.Join(dir, "..data")); err != nil {
				t.Fatal(err)
			}
		}
		publish("..2026_01_02_00_00_01.1001", trusted)
		cfg, err := projectedRelayTLS(dir, "scraper.example")
		if err != nil {
			t.Fatal(err)
		}
		server := httptest.NewUnstartedServer(nil)
		server.Config = relayServer(cfg, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.ProtoMajor != 1 {
				t.Error("expected one authenticated HTTP/1.1 scrape per TLS connection")
			}
			_, _ = io.WriteString(w, "ok")
		}))
		server.TLS = cfg
		server.StartTLS()
		defer server.Close()
		makeClient := func(pair tls.Certificate) *http.Client {
			transport := &http.Transport{TLSClientConfig: &tls.Config{
				MinVersion: tls.VersionTLS13, ServerName: "relay.example", RootCAs: roots,
				Certificates: []tls.Certificate{pair}, ClientSessionCache: tls.NewLRUClientSessionCache(2),
			}}
			t.Cleanup(transport.CloseIdleConnections)
			return &http.Client{Transport: transport, Timeout: 3 * time.Second}
		}
		expect := func(client *http.Client, ok bool) {
			t.Helper()
			resp, err := client.Get(server.URL + "/metrics")
			if err == nil {
				_, readErr := io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if readErr != nil || resp.StatusCode != 200 || !resp.Close {
					t.Fatalf("invalid authenticated scrape: status=%d close=%v read=%v", resp.StatusCode, resp.Close, readErr)
				}
			}
			if (err == nil) != ok {
				t.Fatalf("expected authenticated=%v: %v", ok, err)
			}
		}
		oldClient := makeClient(leaf(8, "scraper.example", x509.ExtKeyUsageClientAuth, trusted, trustedKey))
		newClient := makeClient(leaf(9, "scraper.example", x509.ExtKeyUsageClientAuth, foreign, foreignKey))
		expect(oldClient, true)
		expect(newClient, false)
		publish("..2026_01_02_00_00_02.1002", foreign)
		expect(oldClient, false)
		expect(newClient, true)
		if err := os.Remove(filepath.Join(dir, "..data")); err != nil {
			t.Fatal(err)
		}
		expect(newClient, false)
	})
}
