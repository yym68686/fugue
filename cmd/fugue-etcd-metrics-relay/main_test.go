package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net/http"
	"net/http/httptest"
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
}
