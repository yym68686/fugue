// Package controlbootstrap dials a fixed IP without depending on a service
// that the local Edge or DNS process itself must first bring online.
package controlbootstrap

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"os"
	"path/filepath"
	"time"
)

// Transport retains the configured TLS identity. It never uses the host
// proxy, resolves DNS, or permits dialing a different authority.
func Transport(authority, ip, caFile string, timeout time.Duration) (*http.Transport, error) {
	addr, err := netip.ParseAddr(ip)
	u, urlErr := url.Parse(authority)
	if err != nil || addr.Is4In6() || addr.Zone() != "" || (!addr.IsGlobalUnicast() && !addr.IsLoopback()) ||
		urlErr != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" ||
		!filepath.IsAbs(caFile) || filepath.Clean(caFile) != caFile {
		return nil, errors.New("route authority bootstrap requires a literal IP and a CA file for the HTTPS authority")
	}
	if _, err := netip.ParseAddr(u.Hostname()); err == nil {
		return nil, errors.New("route authority bootstrap requires a named TLS identity")
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, fmt.Errorf("read route authority bootstrap CA: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(pem) {
		return nil, errors.New("invalid route authority bootstrap CA")
	}
	port := u.Port()
	if port == "" {
		port = "443"
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	transport.ForceAttemptHTTP2 = false
	if timeout <= 0 {
		timeout = 10 * time.Second
	}
	transport.DialContext = (&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}).DialContext
	transport.TLSClientConfig = &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: u.Hostname()}
	dial := transport.DialContext
	logical := net.JoinHostPort(u.Hostname(), port)
	physical := net.JoinHostPort(addr.String(), port)
	transport.DialContext = func(ctx context.Context, network, address string) (net.Conn, error) {
		if network != "tcp" || address != logical {
			return nil, errors.New("route authority bootstrap dial target differs from configured identity")
		}
		return dial(ctx, network, physical)
	}
	return transport, nil
}
