package routeprobe

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/proxyproto"
	"fugue/internal/routeproof"
)

// HeldTLS is a single, authenticated HTTP/1.1 session to a pinned listener.
// It cannot reconnect even if net/http retries an idempotent request.
// A caller must not perform concurrent requests on a HeldTLS.
type HeldTLS struct {
	conn      *tls.Conn
	transport *http.Transport
	host      string
	source    netip.AddrPort
}

const heldTLSTimeout = 5 * time.Second

func OpenHeldTLS(ctx context.Context, address netip.AddrPort, host string, roots *x509.CertPool) (*HeldTLS, error) {
	return openHeldTLS(ctx, address, host, roots, false)
}

// OpenWorkerTLS connects to the node-local Worker listener that expects the
// Front's PROXY header. Public ingress probes must use OpenHeldTLS instead.
func OpenWorkerTLS(ctx context.Context, address netip.AddrPort, host string, roots *x509.CertPool) (*HeldTLS, error) {
	return openHeldTLS(ctx, address, host, roots, true)
}

func openHeldTLS(ctx context.Context, address netip.AddrPort, host string, roots *x509.CertPool, worker bool) (*HeldTLS, error) {
	if !address.IsValid() || address.Port() == 0 || address.Addr().Zone() != "" || address.Addr().IsUnspecified() ||
		address.Addr().IsMulticast() || host == "" || strings.ContainsAny(host, " /:@?#\\%\r\n\t") {
		return nil, errors.New("invalid held TLS endpoint")
	}
	ctx, cancel := context.WithTimeout(ctx, heldTLSTimeout)
	defer cancel()
	raw, err := (&net.Dialer{}).DialContext(ctx, "tcp", address.String())
	if err != nil {
		return nil, err
	}
	if worker {
		deadline, _ := ctx.Deadline()
		if err := raw.SetWriteDeadline(deadline); err != nil {
			raw.Close()
			return nil, err
		}
		if _, err := io.WriteString(raw, proxyproto.HeaderV1(raw.LocalAddr(), raw.RemoteAddr())); err != nil {
			raw.Close()
			return nil, err
		}
		if err := raw.SetWriteDeadline(time.Time{}); err != nil {
			raw.Close()
			return nil, err
		}
	}
	conn := tls.Client(raw, &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12, RootCAs: roots, NextProtos: []string{"http/1.1"}})
	if err := conn.HandshakeContext(ctx); err != nil {
		raw.Close()
		return nil, err
	}
	src, ok := raw.LocalAddr().(*net.TCPAddr)
	if !ok || !src.AddrPort().IsValid() {
		raw.Close()
		return nil, errors.New("held TLS source is not a TCP endpoint")
	}
	addressSource := src.AddrPort()
	var handedOut atomic.Bool
	tr := &http.Transport{
		DisableCompression: true, MaxConnsPerHost: 1, MaxResponseHeaderBytes: 16 << 10,
		TLSNextProto: map[string]func(string, *tls.Conn) http.RoundTripper{},
		DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			if ctx.Err() != nil || !handedOut.CompareAndSwap(false, true) {
				return nil, errors.New("held TLS socket cannot be replaced")
			}
			return conn, nil
		},
	}
	return &HeldTLS{conn: conn, transport: tr, host: host, source: netip.AddrPortFrom(addressSource.Addr().Unmap(), addressSource.Port())}, nil
}

func (s *HeldTLS) Source() netip.AddrPort { return s.source }

func (s *HeldTLS) Close() error {
	err := s.conn.Close()
	s.transport.CloseIdleConnections()
	return err
}

func (s *HeldTLS) request(ctx context.Context, method, path, nonce string, read func(*http.Response) error) error {
	if !strings.HasPrefix(path, "/") || strings.ContainsAny(path, "?#\r\n") {
		return errors.New("invalid held TLS probe path")
	}
	ctx, cancel := context.WithTimeout(ctx, heldTLSTimeout)
	defer cancel()
	u := url.URL{Scheme: "https", Host: s.host, Path: path}
	req, err := http.NewRequestWithContext(ctx, method, u.String(), nil)
	if err != nil {
		return err
	}
	if nonce != "" {
		req.Header.Set(routeproof.RequestHeader, "1")
		req.Header.Set(routeproof.NonceHeader, nonce)
	} else {
		req.Header.Set("Accept-Encoding", "identity")
	}
	res, err := s.transport.RoundTrip(req) // do not follow redirects
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.Close || res.ProtoMajor != 1 || res.ProtoMinor != 1 {
		return errors.New("listener did not keep the original HTTP/1.1 TLS connection")
	}
	return read(res)
}

func (s *HeldTLS) Serving(ctx context.Context, path, digest string) error {
	return s.request(ctx, http.MethodGet, path, "", func(res *http.Response) error {
		const limit = 64 << 10
		body, err := io.ReadAll(io.LimitReader(res.Body, limit+1))
		if err != nil || res.StatusCode != http.StatusOK || len(body) == 0 || len(body) > limit ||
			fmt.Sprintf("sha256:%x", sha256.Sum256(body)) != digest {
			return errors.New("held TLS socket did not serve the exact canary body")
		}
		return nil
	})
}

// ActiveProof does not accept a health-only or retained-LKG response.
func (s *HeldTLS) ActiveProof(ctx context.Context, path, edgeID, groupID string) (Proof, error) {
	var proof Proof
	nonceBytes := make([]byte, 16)
	if _, err := rand.Read(nonceBytes); err != nil {
		return proof, err
	}
	nonce := hex.EncodeToString(nonceBytes)
	err := s.request(ctx, http.MethodHead, path, nonce, func(res *http.Response) error {
		now := time.Now().UTC()
		p, err := ParseResponse(res, nonce, now)
		if err != nil || p.State != "" || p.TrafficRelease == nil || p.EdgeID != edgeID || p.GroupID != groupID {
			return errors.New("held TLS socket lacks the exact active route proof")
		}
		chains := s.conn.ConnectionState().VerifiedChains
		if len(chains) == 0 || len(chains[0]) == 0 {
			return errors.New("held TLS socket has no verified certificate chain")
		}
		for _, cert := range chains[0] {
			if cert.NotAfter.Before(p.ValidUntil) {
				p.ValidUntil = cert.NotAfter
			}
		}
		if !p.ValidUntil.After(now.Add(15 * time.Second)) {
			return errors.New("held TLS route proof does not cover the observation window")
		}
		p.CheckedAt = now
		proof = p
		return nil
	})
	return proof, err
}
