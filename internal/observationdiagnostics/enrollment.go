package observationdiagnostics

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const (
	EnrollmentPath       = "/v1/diagnostic-certificate"
	EnrollmentCSRType    = "application/pkcs10"
	EnrollmentLeafType   = "application/pkix-cert"
	EnrollmentCSRLimit   = 1024
	EnrollmentLeafLimit  = 4096
	EnrollmentTokenLimit = 32768
)

// HTTPSCertificateFetcher trusts only the separately provisioned issuer TLS
// CA. The bearer token is reloaded for each request, never sent to a proxy
// or forwarded across a redirect, and never included in errors.
func HTTPSCertificateFetcher(origin string, caPEM []byte, readToken func() ([]byte, error)) (FetchCertificate, error) {
	u, err := url.Parse(origin)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil ||
		u.Path != "" || u.RawPath != "" || u.RawQuery != "" || u.ForceQuery ||
		u.Fragment != "" || strings.Contains(origin, "#") || readToken == nil {
		return nil, errors.New("invalid diagnostic issuer endpoint")
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caPEM) {
		return nil, errors.New("invalid diagnostic issuer TLS trust")
	}
	u.Path = EnrollmentPath
	client := &http.Client{
		Timeout:       6 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		Transport: &http.Transport{
			DialContext:         (&net.Dialer{Timeout: 3 * time.Second}).DialContext,
			TLSHandshakeTimeout: 3 * time.Second, DisableKeepAlives: true,
			MaxResponseHeaderBytes: 8192,
			TLSClientConfig:        &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots},
		},
	}
	return func(ctx context.Context, csr []byte) ([]byte, error) {
		if len(csr) == 0 || len(csr) > EnrollmentCSRLimit {
			return nil, errors.New("invalid diagnostic certificate request")
		}
		raw, err := readToken()
		token := strings.TrimSpace(string(raw))
		if err != nil || len(token) == 0 || len(raw) > EnrollmentTokenLimit || strings.ContainsAny(token, " \t\r\n") {
			return nil, errors.New("diagnostic enrollment token unavailable")
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), bytes.NewReader(csr))
		if err != nil {
			return nil, errors.New("invalid diagnostic certificate request")
		}
		req.Header.Set("Authorization", "Bearer "+token)
		req.Header.Set("Content-Type", EnrollmentCSRType)
		req.Header.Set("Accept", EnrollmentLeafType)
		resp, err := client.Do(req)
		if err != nil {
			return nil, errors.New("diagnostic issuer connection failed")
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK || resp.Header.Get("Content-Type") != EnrollmentLeafType {
			return nil, errors.New("diagnostic issuer did not return a certificate")
		}
		der, err := io.ReadAll(io.LimitReader(resp.Body, EnrollmentLeafLimit+1))
		if err != nil || len(der) == 0 || len(der) > EnrollmentLeafLimit {
			return nil, errors.New("diagnostic issuer response is invalid")
		}
		return der, nil
	}, nil
}
