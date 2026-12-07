// fugue-etcd-metrics-relay exposes allowlisted local metrics.
package main

import (
	"compress/gzip"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"mime"
	"net"
	"net/http"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"time"

	"golang.org/x/net/netutil"
)

const (
	metricsURL = "http://127.0.0.1:2381/metrics"
	maxBody    = 2 << 20
)

var sharedPrivateIPv4 = netip.MustParsePrefix("100.64.0.0/10")

func privateListenerAddress(addr string) error {
	ap, err := netip.ParseAddrPort(addr)
	if err != nil || ap.Port() == 0 || ap.Addr().Zone() != "" {
		return errors.New("use an explicit private IP address and nonzero port")
	}
	ip := ap.Addr().Unmap()
	if !ip.IsPrivate() && !ip.IsLoopback() && !sharedPrivateIPv4.Contains(ip) {
		return errors.New("refusing a public or wildcard bind address")
	}
	return nil
}

func relayTLS(server tls.Certificate, clientRoots *x509.CertPool, clientName string) *tls.Config {
	return &tls.Config{
		MinVersion: tls.VersionTLS13, Certificates: []tls.Certificate{server},
		ClientCAs: clientRoots, ClientAuth: tls.RequireAndVerifyClientCert, SessionTicketsDisabled: true,
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.VerifiedChains) == 0 || len(state.PeerCertificates) == 0 {
				return errors.New("metrics client did not authenticate")
			}
			for _, name := range state.PeerCertificates[0].DNSNames {
				if strings.EqualFold(name, clientName) { // Exact SAN, never a wildcard or CommonName.
					return nil
				}
			}
			return errors.New("metrics client identity not authorized")
		},
	}
}

func relayHandler(localURL string) http.Handler {
	return relayHandlerWithHostMetrics(localURL, readLinuxPressure)
}

func relayHandlerWithHostMetrics(localURL string, hostMetrics func() ([]byte, error)) http.Handler {
	transport := &http.Transport{
		DialContext:           (&net.Dialer{Timeout: time.Second}).DialContext,
		ResponseHeaderTimeout: 2 * time.Second, DisableCompression: true,
		MaxConnsPerHost: 2, MaxIdleConns: 2, IdleConnTimeout: time.Minute,
	}
	client := &http.Client{Transport: transport, Timeout: 4 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	etcdSlots := make(chan struct{}, 2)
	hostSlots := make(chan struct{}, 1)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.RequestURI != "/metrics" && r.RequestURI != "/host-metrics" {
			http.NotFound(w, r)
			return
		}
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		if r.RequestURI == "/host-metrics" {
			select {
			case hostSlots <- struct{}{}:
				defer func() { <-hostSlots }()
			default:
				http.Error(w, "host metrics busy", http.StatusServiceUnavailable)
				return
			}
			body, err := hostMetrics()
			if err != nil {
				http.Error(w, "host pressure metrics unavailable", http.StatusBadGateway)
				return
			}
			w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
			w.Header().Set("Cache-Control", "no-store")
			_, _ = w.Write(body)
			return
		}
		select {
		case etcdSlots <- struct{}{}:
			defer func() { <-etcdSlots }()
		default:
			http.Error(w, "metrics relay busy", http.StatusServiceUnavailable)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), http.MethodGet, localURL, nil)
		if err != nil {
			http.Error(w, "invalid metrics source", http.StatusInternalServerError)
			return
		}
		req.Header.Set("Accept", "text/plain;version=0.0.4")
		resp, err := client.Do(req)
		if err != nil {
			http.Error(w, "local etcd metrics unavailable", http.StatusBadGateway)
			return
		}
		defer resp.Body.Close()
		writeMetrics(w, resp, maxBody)
	})
}

func writeMetrics(w http.ResponseWriter, resp *http.Response, limit int64) {
	writeNegotiatedMetrics(w, resp, limit, false, false)
}

func writeNegotiatedMetrics(w http.ResponseWriter, resp *http.Response, limit int64, negotiate, compress bool) {
	contentType, params, typeErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	if resp.StatusCode != http.StatusOK || typeErr != nil || contentType != "text/plain" || params["version"] != "0.0.4" || resp.ContentLength > limit || resp.Header.Get("Content-Encoding") != "" {
		http.Error(w, "invalid local metrics response", http.StatusBadGateway)
		return
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, limit+1))
	if err != nil || len(body) == 0 || int64(len(body)) > limit {
		http.Error(w, "invalid local metrics body", http.StatusBadGateway)
		return
	}
	w.Header().Set("Content-Type", mime.FormatMediaType(contentType, params))
	w.Header().Set("Cache-Control", "no-store")
	if negotiate {
		w.Header().Add("Vary", "Accept-Encoding")
	}
	if compress {
		// The uncompressed upstream response was validated first: compression
		// must not hide oversized, truncated, or encoded upstream responses.
		zip, err := gzip.NewWriterLevel(w, gzip.BestSpeed)
		if err != nil {
			http.Error(w, "metrics compression unavailable", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Encoding", "gzip")
		if _, err := zip.Write(body); err == nil {
			_ = zip.Close()
		}
		return
	}
	_, _ = w.Write(body)
}

func metricsEndpointHandler(kubeletDir string, kubeletOnly bool) (http.Handler, error) {
	if kubeletOnly && kubeletDir == "" {
		return nil, errors.New("kubelet-only mode requires named-node credentials")
	}
	if kubeletDir == "" {
		return relayHandler(metricsURL), nil
	}
	kubelet, err := localKubeletMetrics(kubeletDir, kubeletOnly)
	if err != nil {
		return nil, err
	}
	if kubeletOnly {
		return kubelet, nil
	}
	base := relayHandler(metricsURL)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.RequestURI {
		case "/kubelet-metrics", "/kubelet-cadvisor":
			kubelet.ServeHTTP(w, r)
		default:
			base.ServeHTTP(w, r)
		}
	}), nil
}

func run(listen, certFile, keyFile, caFile, projectedDir, clientName, kubeletDir string, kubeletOnly bool) error {
	if err := privateListenerAddress(listen); err != nil {
		return err
	}
	if clientName == "" || strings.ContainsAny(clientName, "* \t\r\n") {
		return errors.New("require a TLS key pair, dedicated client CA and exact client DNS name")
	}
	var tlsConfig *tls.Config
	var err error
	if projectedDir != "" {
		if certFile != "" || keyFile != "" || caFile != "" || !filepath.IsAbs(projectedDir) ||
			filepath.Clean(projectedDir) != projectedDir || filepath.Dir(projectedDir) == projectedDir {
			return errors.New("use a dedicated absolute TLS projection directory or fixed PEM files, not both")
		}
		tlsConfig, err = projectedRelayTLS(projectedDir, clientName)
	} else {
		tlsConfig, err = loadRelayTLS(certFile, keyFile, caFile, clientName)
	}
	if err != nil {
		return err
	}
	handler, err := metricsEndpointHandler(kubeletDir, kubeletOnly)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	return relayServer(tlsConfig, handler).ServeTLS(netutil.LimitListener(ln, 16), "", "")
}

func loadRelayTLS(certFile, keyFile, caFile, clientName string) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, fmt.Errorf("read TLS key pair: %w", err)
	}
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read client CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return nil, errors.New("no certificates in the configured client CA")
	}
	cfg := relayTLS(cert, roots, clientName)
	cfg.NextProtos = []string{"http/1.1"}
	return cfg, nil
}

// The kubelet's atomic writer updates the ..data symlink as one unit.
// Read its generation once so a cert, key and CA from different generations
// are never used together. If an old generation vanishes mid-load, reject
// the scrape; never fall back to a previously revoked client CA.
func projectedRelayTLS(dir, clientName string) (*tls.Config, error) {
	load := func() (*tls.Config, error) {
		generation, err := os.Readlink(filepath.Join(dir, "..data"))
		if err != nil || len(generation) < len("..2006_01_02_15_04_05.1") || !strings.HasPrefix(generation, "..") ||
			strings.Trim(generation[2:], "_0123456789.") != "" {
			return nil, errors.New("metrics TLS projection has no valid active generation")
		}
		path := filepath.Join(dir, generation)
		return loadRelayTLS(filepath.Join(path, "tls.crt"), filepath.Join(path, "tls.key"), filepath.Join(path, "client-ca.crt"), clientName)
	}
	first, err := load()
	if err != nil {
		return nil, err
	}
	first.GetConfigForClient = func(*tls.ClientHelloInfo) (*tls.Config, error) { return load() }
	return first, nil
}

func relayServer(tlsConfig *tls.Config, handler http.Handler) *http.Server {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	srv := &http.Server{
		Handler: handler, TLSConfig: tlsConfig, Protocols: protocols,
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 8 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 8 << 10,
	}
	// Each scrape authenticates against the current certificate generation.
	// Do not let a pooled TLS connection outlive its authority indefinitely.
	srv.SetKeepAlivesEnabled(false)
	return srv
}

func main() {
	listen := flag.String("listen", "", "explicit private listen IP:port")
	cert := flag.String("tls-cert", "", "serving certificate file")
	key := flag.String("tls-key", "", "serving private key file")
	ca := flag.String("client-ca", "", "dedicated scraper CA file")
	projection := flag.String("projected-tls-dir", "", "dedicated atomic Secret projection, with tls.crt, tls.key, client-ca.crt")
	name := flag.String("client-name", "", "authorized scraper's exact DNS SAN")
	kubelet := flag.String("kubelet-credentials-dir", "", "enable fixed loopback kubelet scrapes with a named-node metrics-only token projection")
	kubeletOnly := flag.Bool("kubelet-only", false, "serve only kubelet metrics and cAdvisor, not etcd or host pressure")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected relay arguments")
	}
	if err := run(*listen, *cert, *key, *ca, *projection, *name, *kubelet, *kubeletOnly); err != nil {
		log.Fatal(err)
	}
}
