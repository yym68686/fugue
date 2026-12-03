package main

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"

	"fugue/internal/observationdiagnostics"
)

var errProbe = errors.New("the exact diagnostic issuer did not prove scoped worker enrollment")

type enrollmentProbeTokens struct {
	Bound         string `json:"bound"`
	WrongAudience string `json:"wrongAudience"`
	Unbound       string `json:"unbound"`
}

func verifyEnrollment(ctx context.Context, port int, httpsPath, diagnosticPath string, input io.Reader) error {
	if port <= 0 || port > 65535 {
		return errProbe
	}
	root := func(path string) *x509.CertPool {
		pem, err := readFile(path, 8192)
		pool := x509.NewCertPool()
		if err != nil || !pool.AppendCertsFromPEM(pem) {
			return nil
		}
		return pool
	}
	httpsRoots, leafRoots := root(httpsPath), root(diagnosticPath)
	if httpsRoots == nil || leafRoots == nil || httpsRoots.Equal(leafRoots) {
		return errProbe
	}
	const limit = 3*observationdiagnostics.EnrollmentTokenLimit + 256
	body, err := io.ReadAll(io.LimitReader(input, limit+1))
	if err != nil || len(body) > limit {
		return errProbe
	}
	defer clear(body)
	var tokens enrollmentProbeTokens
	d := json.NewDecoder(bytes.NewReader(body))
	d.DisallowUnknownFields()
	if d.Decode(&tokens) != nil || d.Decode(&struct{}{}) != io.EOF || !tokens.valid() {
		return errProbe
	}
	const origin = "https://" + materialHost
	loopback := net.JoinHostPort("127.0.0.1", strconv.Itoa(port))
	transport := &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			if network != "tcp" || addr != materialHost+":443" {
				return nil, errProbe
			}
			return (&net.Dialer{Timeout: 2 * time.Second}).DialContext(ctx, "tcp4", loopback)
		},
		TLSClientConfig:     &tls.Config{MinVersion: tls.VersionTLS13, ServerName: materialHost, RootCAs: httpsRoots},
		TLSHandshakeTimeout: 3 * time.Second, DisableKeepAlives: true, MaxResponseHeaderBytes: 8192,
	}
	defer transport.CloseIdleConnections()
	client := &http.Client{Transport: transport, Timeout: 6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return proveEnrollment(ctx, client, origin, leafRoots, tokens)
}

func (t enrollmentProbeTokens) valid() bool {
	if t.Bound == t.Unbound || t.Bound == t.WrongAudience || t.Unbound == t.WrongAudience {
		return false
	}
	for _, token := range []string{t.Bound, t.Unbound, t.WrongAudience} {
		if token == "" || len(token) > observationdiagnostics.EnrollmentTokenLimit || strings.ContainsAny(token, " \t\r\n") {
			return false
		}
	}
	return true
}

func proveEnrollment(ctx context.Context, client *http.Client, origin string, roots *x509.CertPool, tokens enrollmentProbeTokens) error {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return errProbe
	}
	csr, err := x509.CreateCertificateRequest(rand.Reader, &x509.CertificateRequest{}, key)
	if err != nil {
		return errProbe
	}
	path := observationdiagnostics.EnrollmentPath
	for _, tc := range []struct {
		method, path, token, contentType string
		status                           int
		expectedBody                     string
	}{
		{http.MethodGet, "/readyz", "", "text/plain; charset=utf-8", http.StatusOK, "issuer\n"},
		{http.MethodGet, path, "", "text/plain; charset=utf-8", http.StatusNotFound, "404 page not found\n"},
		{http.MethodPost, path, "", "text/plain; charset=utf-8", http.StatusForbidden, "credential request denied\n"},
		{http.MethodPost, path, tokens.WrongAudience, "text/plain; charset=utf-8", http.StatusForbidden, "credential request denied\n"},
		{http.MethodPost, path, tokens.Unbound, "text/plain; charset=utf-8", http.StatusForbidden, "credential request denied\n"},
		{http.MethodPost, path, tokens.Bound, observationdiagnostics.EnrollmentLeafType, http.StatusOK, ""},
	} {
		var body io.Reader
		if tc.method == http.MethodPost {
			body = bytes.NewReader(csr)
		}
		request, err := http.NewRequestWithContext(ctx, tc.method, origin+tc.path, body)
		if err != nil {
			return errProbe
		}
		if body != nil {
			request.Header.Set("Content-Type", observationdiagnostics.EnrollmentCSRType)
		}
		if tc.token != "" {
			request.Header.Set("Authorization", "Bearer "+tc.token)
		}
		response, err := client.Do(request)
		if err != nil {
			return errProbe
		}
		data, readErr := io.ReadAll(io.LimitReader(response.Body, observationdiagnostics.EnrollmentLeafLimit+1))
		closeErr := response.Body.Close()
		if readErr != nil || closeErr != nil || response.StatusCode != tc.status || len(data) > observationdiagnostics.EnrollmentLeafLimit ||
			response.Header.Get("Content-Type") != tc.contentType || response.Header.Get("Cache-Control") != "no-store" {
			return errProbe
		}
		if tc.expectedBody != "" {
			if string(data) != tc.expectedBody {
				return errProbe
			}
			continue
		}
		if !validObserverLeaf(data, &key.PublicKey, roots, time.Now()) {
			return errProbe
		}
	}
	return nil
}

func validObserverLeaf(der []byte, expected *ecdsa.PublicKey, roots *x509.CertPool, now time.Time) bool {
	const name = observationdiagnostics.WorkerName
	leaf, err := x509.ParseCertificate(der)
	if err != nil || leaf.IsCA || !leaf.BasicConstraintsValid || leaf.KeyUsage != x509.KeyUsageDigitalSignature ||
		len(leaf.DNSNames) != 1 || leaf.DNSNames[0] != name || len(leaf.URIs)+len(leaf.EmailAddresses)+len(leaf.IPAddresses) != 0 ||
		len(leaf.ExtKeyUsage) != 1 || leaf.ExtKeyUsage[0] != x509.ExtKeyUsageClientAuth || len(leaf.UnknownExtKeyUsage) != 0 ||
		!expected.Equal(leaf.PublicKey) || leaf.NotAfter.Sub(now) < 4*time.Minute || leaf.NotAfter.Sub(leaf.NotBefore) != 10*time.Minute {
		return false
	}
	_, err = leaf.Verify(x509.VerifyOptions{Roots: roots, DNSName: name, KeyUsages: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}, CurrentTime: now})
	return err == nil
}
