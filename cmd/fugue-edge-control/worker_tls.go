package main

import (
	"errors"
	"net"
	"net/http"
	"path/filepath"
	"regexp"
	"time"

	"fugue/internal/edgecontrol"
	"fugue/internal/edgecontrolsupport"
)

// Only the signed-bundle read endpoints are exposed through this independently
// authenticated listener. Inventory and candidate mutation remain on the
// existing authority listener and retain their existing contracts.
type workerTLSConfig struct {
	addr, directory, name string
}

var workerTLSServiceName = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.svc$`)

func (c workerTLSConfig) validate() error {
	if c == (workerTLSConfig{}) {
		return nil
	}
	if _, port, err := net.SplitHostPort(c.addr); err != nil || port == "" ||
		!filepath.IsAbs(c.directory) || filepath.Clean(c.directory) != c.directory ||
		!workerTLSServiceName.MatchString(c.name) {
		return errors.New("edge-control Worker TLS requires a listen address, private projection and exact Service identity")
	}
	return nil
}

func workerTLSHandler(name string, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		host := r.Host
		if parsed, _, err := net.SplitHostPort(host); err == nil {
			host = parsed
		}
		path := r.URL.EscapedPath()
		if r.TLS == nil || r.TLS.ServerName != name || host != name || r.Method != http.MethodGet ||
			(path != edgecontrol.GroupBundleReadPathV1 && path != edgecontrol.GroupCandidateBundleReadPathV1 &&
				path != edgecontrol.GroupCandidateEnvelopeReadPathV1) {
			http.NotFound(w, r)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func newWorkerTLSServer(c workerTLSConfig, next http.Handler) (*http.Server, net.Listener, error) {
	if c == (workerTLSConfig{}) {
		return nil, nil, nil
	}
	source := edgecontrolsupport.ProjectedServerCertificate{
		Directory: c.directory, CertificateFile: "tls.crt", PrivateKeyFile: "tls.key", CAFile: "ca.crt", ServerName: c.name,
	}
	tlsConfig, err := source.TLSConfig()
	if err != nil {
		return nil, nil, err
	}
	listener, err := net.Listen("tcp", c.addr)
	if err != nil {
		return nil, nil, err
	}
	return &http.Server{
		Addr: c.addr, Handler: workerTLSHandler(c.name, next), TLSConfig: tlsConfig,
		ReadHeaderTimeout: 3 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 20 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 16 << 10,
	}, listener, nil
}
