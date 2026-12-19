package edge

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/netip"
	"path/filepath"
	"time"

	"fugue/internal/lkgcache"
	"github.com/quic-go/quic-go"
	"k8s.io/apimachinery/pkg/util/validation"
)

func probeAddress(addr netip.AddrPort) netip.AddrPort {
	if !addr.Addr().IsUnspecified() {
		return addr
	}
	ip := netip.IPv6Loopback()
	if addr.Addr().Is4() {
		ip = netip.MustParseAddr("127.0.0.1")
	}
	return netip.AddrPortFrom(ip, addr.Port())
}

func probeTCP(ctx context.Context, addr netip.AddrPort, host string, leaf *x509.Certificate) error {
	roots := x509.NewCertPool()
	roots.AddCert(leaf)
	d := tls.Dialer{Config: &tls.Config{ServerName: host, RootCAs: roots, NextProtos: []string{"h2"}}, NetDialer: &net.Dialer{Timeout: time.Second}}
	c, err := d.DialContext(ctx, "tcp", probeAddress(addr).String())
	if err != nil {
		return err
	}
	state := c.(*tls.Conn).ConnectionState()
	_ = c.Close()
	if state.NegotiatedProtocol != "h2" || len(state.PeerCertificates) == 0 || !state.PeerCertificates[0].Equal(leaf) {
		return errors.New("unexpected TCP certificate")
	}
	return nil
}

// Read the actual certificate from both listeners. A successful write to
// the private runtime socket alone cannot confirm a replacement.
func probePair(ctx context.Context, addr netip.AddrPort, host string, pair *tls.Certificate) error {
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	roots := x509.NewCertPool()
	roots.AddCert(pair.Leaf)
	if err := probeTCP(ctx, addr, host, pair.Leaf); err != nil {
		return err
	}
	target := probeAddress(addr).String()
	qc := &tls.Config{ServerName: host, RootCAs: roots, NextProtos: []string{"h3"}}
	conn, err := quic.DialAddr(ctx, target, qc, nil)
	if err != nil {
		return err
	}
	defer conn.CloseWithError(0, "")
	state := conn.ConnectionState().TLS
	if state.NegotiatedProtocol != "h3" || len(state.PeerCertificates) == 0 || !state.PeerCertificates[0].Equal(pair.Leaf) {
		return errors.New("unexpected QUIC certificate")
	}
	return nil
}

// Canonical DER to PEM avoids injecting a second command through the
// runtime API's empty-line payload delimiter or extra PEM sections.
func certPayload(pair *tls.Certificate) ([]byte, error) {
	key, err := x509.MarshalPKCS8PrivateKey(pair.PrivateKey)
	if err != nil {
		return nil, err
	}
	defer zeroBytes(key)
	var b bytes.Buffer
	for _, der := range pair.Certificate {
		if err = pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: der}); err != nil {
			return nil, err
		}
	}
	if err = pem.Encode(&b, &pem.Block{Type: "PRIVATE KEY", Bytes: key}); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

func openHostAdmin(ctx context.Context, dir, command string, payload []byte) (net.Conn, error) {
	d := net.Dialer{Timeout: time.Second}
	c, err := d.DialContext(ctx, "unix", filepath.Join(dir, "admin.sock"))
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			c.Close()
		}
	}()
	if err = c.SetDeadline(time.Now().Add(3 * time.Second)); err != nil {
		return nil, err
	}
	if _, err = io.WriteString(c, command+"\n"); err != nil {
		return nil, err
	}
	if len(payload) > 0 {
		if _, err = c.Write(payload); err != nil {
			return nil, err
		}
		if _, err = io.WriteString(c, "\n"); err != nil {
			return nil, err
		}
	}
	if err = c.(*net.UnixConn).CloseWrite(); err != nil {
		return nil, err
	}
	return c, nil
}

func runCertCommand(ctx context.Context, dir, command string, payload []byte) error {
	c, err := openHostAdmin(ctx, dir, command, payload)
	if err != nil {
		return err
	}
	defer c.Close()
	// CLI diagnostics are not transaction state. The read-back probe below
	// decides whether both protocols actually switched.
	_, err = io.Copy(io.Discard, io.LimitReader(c, 64<<10))
	return err
}

func (p *eventPlane) rotateHostCertificates(ctx context.Context, dir string, old, next map[string][]byte) error {
	if len(old) != len(next) {
		return errors.New("new certificate set needs listener handoff")
	}
	for host := range next {
		if len(validation.IsDNS1123Subdomain(host)) != 0 || old[host] == nil {
			return errors.New("unrecognized certificate selection")
		}
	}
	for host, raw := range next {
		if bytes.Equal(old[host], raw) {
			continue
		}
		pair, err := validHostPair(raw, host, time.Now())
		if err != nil {
			return err
		}
		name := host + ".pem"
		data, err := certPayload(pair)
		if err != nil {
			return err
		}
		err = runCertCommand(ctx, dir, "set ssl cert "+name+" <<", data)
		zeroBytes(data)
		if err == nil {
			err = runCertCommand(ctx, dir, "commit ssl cert "+name, nil)
		}
		if observed := probePair(ctx, p.listener, host, pair); observed != nil {
			_ = runCertCommand(ctx, dir, "abort ssl cert "+name, nil)
			return fmt.Errorf("listener did not confirm %s renewal: %w", host, errors.Join(err, observed))
		}
		if err = lkgcache.AtomicWriteFile(filepath.Join(dir, name), raw, 0600); err != nil {
			return err
		}
	}
	return nil
}
