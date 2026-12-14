package api

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"net/http"
	"net/netip"
	"strings"
	"time"

	"fugue/internal/routeproof"
	"fugue/internal/tcpdiag"
	"github.com/quic-go/quic-go"
	"golang.org/x/net/http2"
)

// Probe only the selected public Service address using the platform's SNI.
// No business request, redirects, credentials, DNS lookup or admission write.
type networkHandshake struct {
	host    string
	altSvc  *bool
	success bool
	rtt     float64
}

func networkProbe(ctx context.Context, ip, host, protocol, node string) *networkHandshake {
	addr, err := netip.ParseAddr(ip)
	if err != nil || !addr.Is4() || !addr.IsGlobalUnicast() || addr.IsPrivate() || host == "" {
		return nil
	}
	target := netip.AddrPortFrom(addr, 443).String()
	cfg := &tls.Config{ServerName: host, MinVersion: tls.VersionTLS12, NextProtos: []string{protocol}}
	parent := ctx
	ctx, cancel := context.WithTimeout(parent, 2500*time.Millisecond)
	defer cancel()
	out := &networkHandshake{host: host}
	if protocol == "h3" {
		conn, err := quic.DialAddr(ctx, target, cfg, &quic.Config{HandshakeIdleTimeout: 2 * time.Second})
		if err != nil {
			if parent.Err() != nil {
				return nil
			}
			return out
		}
		defer conn.CloseWithError(0, "")
		out.success = conn.ConnectionState().TLS.NegotiatedProtocol == "h3"
		out.rtt = float64(conn.ConnectionStats().SmoothedRTT) / float64(time.Millisecond)
		return out
	}
	dialer := tls.Dialer{Config: cfg}
	conn, err := dialer.DialContext(ctx, "tcp", target)
	if err != nil {
		if parent.Err() != nil {
			return nil
		}
		return out
	}
	defer conn.Close()
	secure := conn.(*tls.Conn)
	out.success = secure.ConnectionState().NegotiatedProtocol == "h2"
	out.rtt = float64(tcpdiag.SnapshotFromConn(secure.NetConn()).RTTUsec) / 1000
	if out.success {
		out.altSvc = readAnnouncement(ctx, secure, host, node)
	}
	return out
}

func readAnnouncement(ctx context.Context, conn *tls.Conn, host, node string) *bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "https://"+host+"/", nil)
	if err != nil {
		return nil
	}
	var challenge [16]byte
	rand.Read(challenge[:])
	nonce := hex.EncodeToString(challenge[:])
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, nonce)
	deadline, _ := ctx.Deadline()
	if conn.SetDeadline(deadline) != nil {
		return nil
	}
	h2, err := new(http2.Transport).NewClientConn(conn)
	if err != nil {
		return nil
	}
	defer h2.Close()
	response, err := h2.RoundTrip(req)
	if err != nil {
		return nil
	}
	defer response.Body.Close()
	h := response.Header
	until, err := time.Parse(time.RFC3339Nano, h.Get(routeproof.ExpiryHeader))
	if err != nil || !until.After(time.Now()) || response.StatusCode != 204 || h.Get(routeproof.NonceHeader) != nonce || h.Get(routeproof.EdgeHeader) != node || h.Get(routeproof.ModeHeader) != "" {
		return nil
	}
	advertised := false
	for _, line := range h.Values("Alt-Svc") {
		for _, entry := range strings.Split(line, ",") {
			protocol, params, _ := strings.Cut(strings.TrimSpace(entry), ";")
			if strings.TrimSpace(protocol) == `h3=":443"` && strings.TrimSpace(params) != "ma=0" {
				advertised = true
			}
		}
	}
	return &advertised
}
