// fugue-etcd-metrics-relay exposes only the local etcd metrics endpoint.
package main

import (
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
		contentType, params, typeErr := mime.ParseMediaType(resp.Header.Get("Content-Type"))
		if resp.StatusCode != http.StatusOK || typeErr != nil || contentType != "text/plain" || params["version"] != "0.0.4" || resp.ContentLength > maxBody || resp.Header.Get("Content-Encoding") != "" {
			http.Error(w, "invalid local etcd metrics response", http.StatusBadGateway)
			return
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
		if err != nil || len(body) == 0 || len(body) > maxBody {
			http.Error(w, "invalid local etcd metrics body", http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", mime.FormatMediaType(contentType, params))
		w.Header().Set("Cache-Control", "no-store")
		_, _ = w.Write(body)
	})
}

func run(listen, certFile, keyFile, caFile, clientName string) error {
	if err := privateListenerAddress(listen); err != nil {
		return err
	}
	if certFile == "" || keyFile == "" || caFile == "" || clientName == "" || strings.ContainsAny(clientName, "* \t\r\n") {
		return errors.New("require a TLS key pair, dedicated client CA and exact client DNS name")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return fmt.Errorf("read TLS key pair: %w", err)
	}
	ca, err := os.ReadFile(caFile)
	if err != nil {
		return fmt.Errorf("read client CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(ca) {
		return errors.New("no certificates in the configured client CA")
	}
	ln, err := net.Listen("tcp", listen)
	if err != nil {
		return err
	}
	defer ln.Close()
	srv := &http.Server{
		Handler: relayHandler(metricsURL), TLSConfig: relayTLS(cert, roots, clientName),
		ReadHeaderTimeout: 2 * time.Second, ReadTimeout: 5 * time.Second,
		WriteTimeout: 8 * time.Second, IdleTimeout: 15 * time.Second, MaxHeaderBytes: 8 << 10,
	}
	return srv.ServeTLS(netutil.LimitListener(ln, 16), "", "")
}

func main() {
	listen := flag.String("listen", "", "explicit private listen IP:port")
	cert := flag.String("tls-cert", "", "serving certificate file")
	key := flag.String("tls-key", "", "serving private key file")
	ca := flag.String("client-ca", "", "dedicated scraper CA file")
	name := flag.String("client-name", "", "authorized scraper's exact DNS SAN")
	flag.Parse()
	if flag.NArg() != 0 {
		log.Fatal("unexpected relay arguments")
	}
	if err := run(*listen, *cert, *key, *ca, *name); err != nil {
		log.Fatal(err)
	}
}
