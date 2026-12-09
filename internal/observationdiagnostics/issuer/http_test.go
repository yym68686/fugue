package issuer

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"fugue/internal/observationdiagnostics"
	"fugue/internal/testkit"
)

func TestDenyAllHasTLSReadinessButNoSigningCapability(t *testing.T) {
	i := NewDenyAll()
	testkit.Require(t, !(i.cluster != nil || i.ca != nil || i.key != nil), "standby has a signing capability")
	cfg := i.Server("")
	server := httptest.NewUnstartedServer(cfg.Handler)
	server.TLS = cfg.TLSConfig.Clone()
	server.StartTLS()
	defer server.Close()
	body := csrFor(t, newKey(t), &x509.CertificateRequest{})
	for _, tc := range []struct {
		method, path string
		status       int
		response     string
	}{
		{http.MethodGet, "/readyz", 200, "deny-all\n"},
		{http.MethodGet, "/readyz?mode=writer", 404, "404 page not found\n"},
		{http.MethodPost, observationdiagnostics.EnrollmentPath, 403, "credential request denied\n"},
	} {
		req, err := http.NewRequestWithContext(t.Context(), tc.method, server.URL+tc.path, bytes.NewReader(body))
		testkit.NoErr(t, err)
		req.Header.Set("Content-Type", observationdiagnostics.EnrollmentCSRType)
		req.Header.Set("Authorization", "Bearer "+token(`["`+Audience+`"]`))
		response, err := server.Client().Do(req)
		testkit.NoErr(t, err)
		data, readErr := io.ReadAll(response.Body)
		_ = response.Body.Close()
		testkit.Requiref(t, !(readErr != nil || response.StatusCode != tc.status || string(data) != tc.response), "%s %s: unexpected response %d %q (%v)", tc.method, tc.path, response.StatusCode, data, readErr)
	}
}

func TestEnrollmentOverTLSBootstrapsAndReusesCredential(t *testing.T) {
	i, cluster, _ := fixture(t, "Deployment", Worker)
	serverConfig := i.Server("")
	server := httptest.NewUnstartedServer(serverConfig.Handler)
	server.TLS = serverConfig.TLSConfig.Clone()
	server.StartTLS()
	defer server.Close()

	tlsCA := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	dir := t.TempDir()
	leafCA := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: i.ca.Raw})
	testkit.NoErr(t, os.WriteFile(filepath.Join(dir, "ca.crt"), leafCA, 0600))
	var tokenReads atomic.Int32
	fetch, err := observationdiagnostics.HTTPSCertificateFetcher(server.URL, tlsCA, func() ([]byte, error) {
		tokenReads.Add(1)
		return []byte(token(`["`+Audience+`"]`) + "\n"), nil
	})
	testkit.NoErr(t, err)
	renewal, err := observationdiagnostics.NewWorkerRenewal(dir, fetch)
	testkit.NoErr(t, err)
	expires, err := renewal.Refresh(t.Context())
	testkit.Requiref(t, !(err != nil || expires.IsZero()), "first enrollment failed: %v", err)
	if _, err := observationdiagnostics.NewClient(dir); err != nil {
		t.Fatalf("enrolled keypair is unusable: %v", err)
	}
	if renewed, err := renewal.Refresh(t.Context()); err != nil || !expires.Equal(renewed) ||
		tokenReads.Load() != 1 || cluster.reviews != 1 {
		t.Fatal("valid credential must be reused without re-enrolling")
	}

	// The diagnostic CA does not automatically authorize an enrollment
	// server. The token must not reach a server outside the TLS trust root.
	untrustedFetch, err := observationdiagnostics.HTTPSCertificateFetcher(server.URL, leafCA, func() ([]byte, error) {
		return []byte(token(`["` + Audience + `"]`)), nil
	})
	testkit.NoErr(t, err)
	if out, err := untrustedFetch(t.Context(), csrFor(t, newKey(t), &x509.CertificateRequest{})); err == nil || len(out) != 0 || cluster.reviews != 1 {
		t.Fatal("untrusted enrollment TLS must fail before token review")
	}
}

func TestEnrollmentRejectsOutOfScopeRequestsBeforeReview(t *testing.T) {
	i, cluster, _ := fixture(t, "Deployment", Worker)
	handler := i.Server("").Handler
	body := csrFor(t, newKey(t), &x509.CertificateRequest{})
	path := observationdiagnostics.EnrollmentPath
	for _, tc := range []struct {
		name, method, path, contentType string
		auth                            []string
		tls                             bool
		want                            int
	}{
		{"plain HTTP", "POST", path, observationdiagnostics.EnrollmentCSRType, []string{"Bearer test"}, false, 404},
		{"GET", "GET", path, observationdiagnostics.EnrollmentCSRType, []string{"Bearer test"}, true, 404},
		{"query", "POST", path + "?test=1", observationdiagnostics.EnrollmentCSRType, []string{"Bearer test"}, true, 404},
		{"encoded path", "POST", "/v1/diagnostic-certificat%65", observationdiagnostics.EnrollmentCSRType, []string{"Bearer test"}, true, 404},
		{"other content", "POST", path, "application/json", []string{"Bearer test"}, true, 400},
		{"duplicate token", "POST", path, observationdiagnostics.EnrollmentCSRType, []string{"Bearer one", "Bearer two"}, true, 403},
		{"missing token", "POST", path, observationdiagnostics.EnrollmentCSRType, nil, true, 403},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := httptest.NewRequest(tc.method, tc.path, bytes.NewReader(body))
			if tc.tls {
				request.TLS = &tls.ConnectionState{}
			}
			request.Header.Set("Content-Type", tc.contentType)
			request.Header["Authorization"] = tc.auth
			out := httptest.NewRecorder()
			handler.ServeHTTP(out, request)
			testkit.Requiref(t, !(out.Code != tc.want || out.Header().Get("Cache-Control") != "no-store"), "got status %d, want %d", out.Code, tc.want)
		})
	}
	testkit.Require(t, cluster.reviews == 0, "invalid enrollment traffic reached Kubernetes")
}
