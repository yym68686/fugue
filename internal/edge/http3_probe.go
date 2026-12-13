package edge

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"net/http"
	"time"

	"fugue/internal/config"
	"fugue/internal/routeproof"
	"fugue/internal/tlsissuance"

	"github.com/quic-go/quic-go/http3"
)

// HTTP3LoopbackResult measures the local transport only. In particular an
// isolated Worker must still be free to withhold a serving route proof.
type HTTP3LoopbackResult struct {
	Protocol         string `json:"protocol"`
	ALPN             string `json:"alpn"`
	RouteProbeStatus int    `json:"route_probe_status"`
	ElapsedMS        int64  `json:"elapsed_ms"`
}

// CheckLoopbackHTTP3 uses only the configured UDP socket, without starting
// another Worker, reading a tenant key, dispatching to an origin or accepting
// any alternative service. Only a certificate consumer may run this check.
func CheckLoopbackHTTP3(ctx context.Context, cfg config.EdgeConfig, host string) (HTTP3LoopbackResult, error) {
	return checkLoopbackHTTP3(ctx, cfg, host, nil)
}

func checkLoopbackHTTP3(ctx context.Context, cfg config.EdgeConfig, host string, roots *x509.CertPool) (HTTP3LoopbackResult, error) {
	var result HTTP3LoopbackResult
	s := &Service{Config: cfg}
	if err := s.validateHTTP3(); err != nil {
		return result, err
	}
	addr := caddyProxyDialAddress(cfg.CaddyHTTP3ListenAddr)
	ip, _, err := net.SplitHostPort(addr)
	if err != nil || !net.ParseIP(ip).IsLoopback() || s.normalizedCaddyTLSMode() != caddyTLSModeSharedOnly || !tlsissuance.ValidHostname(host) || net.ParseIP(host) != nil {
		return result, errors.New("HTTP/3 transport check requires loopback, shared-only TLS and a DNS hostname")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "https://"+addr+"/", nil)
	if err != nil {
		return result, err
	}
	req.Host = host
	var challenge [16]byte
	rand.Read(challenge[:])
	nonce := hex.EncodeToString(challenge[:])
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, nonce)
	tr := &http3.Transport{TLSClientConfig: &tls.Config{ServerName: host, RootCAs: roots}}
	defer tr.Close()
	start := time.Now()
	resp, err := tr.RoundTrip(req)
	if err != nil {
		return result, err
	}
	defer resp.Body.Close()
	if resp.ProtoMajor != 3 || resp.TLS == nil || resp.TLS.NegotiatedProtocol != "h3" || len(resp.TLS.VerifiedChains) == 0 {
		return result, errors.New("expected certificate-verified HTTP/3")
	}
	result = HTTP3LoopbackResult{Protocol: resp.Proto, ALPN: resp.TLS.NegotiatedProtocol, RouteProbeStatus: resp.StatusCode, ElapsedMS: time.Since(start).Milliseconds()}
	switch resp.StatusCode {
	case http.StatusNoContent:
		if resp.Header.Get(routeproof.NonceHeader) != nonce {
			return result, errors.New("HTTP/3 route probe nonce mismatch")
		}
	case http.StatusServiceUnavailable:
		if resp.Header.Get("Cache-Control") != "no-store" {
			return result, errors.New("unexpected HTTP/3 refusal")
		}
	default:
		return result, fmt.Errorf("unexpected HTTP/3 route probe status %d", resp.StatusCode)
	}
	return result, nil
}
