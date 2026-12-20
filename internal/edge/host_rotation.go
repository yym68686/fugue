package edge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"fugue/internal/lkgcache"
	"github.com/quic-go/quic-go"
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

// A crt-list line shares the cost of loading one TLS context across
// exact SNI filters. An immutable filter set gives cold boot, updates
// and read-back the same unit of ownership. Never install a bare SAN.
type hostCertEntry struct {
	file  string
	hosts []string
	pem   []byte
}

func (e hostCertEntry) line() string {
	return e.file + " " + strings.Join(e.hosts, " ") + "\n"
}

type hostCertList map[string]hostCertEntry

func hostCertEntries(certs map[string][]byte) hostCertList {
	// Only group byte-identical validated pairs. The material digest
	// stays in memory. Public paths depend solely on authorized names.
	groups := make(map[[sha256.Size]byte][]string)
	for host, raw := range certs {
		digest := sha256.Sum256(raw)
		groups[digest] = append(groups[digest], host)
	}
	list := make(hostCertList)
	for _, names := range groups {
		slices.Sort(names)
		for len(names) > 0 {
			// Keep both startup and runtime commands below MAX_CRT_ARGS
			// (including the path) and leave room for CLI framing.
			end, size := 1, len(names[0])+1
			for end < len(names) && end < 2047 {
				size += len(names[end]) + 1
				if size > eventBufferBytes/2 {
					break
				}
				end++
			}
			chunk := names[:end]
			file := "sni-" + eventHash([]byte(strings.Join(chunk, " "))) + ".pem"
			list[file] = hostCertEntry{file, chunk, certs[chunk[0]]}
			names = names[end:]
		}
	}
	return list
}

func (list hostCertList) list() string {
	var rows strings.Builder
	for _, name := range slices.Sorted(maps.Keys(list)) {
		rows.WriteString(list[name].line())
	}
	return rows.String()
}

// The administrative socket reports structured crt-list data. Do not
// infer success from command diagnostics. Reject truncation or extras.
func verifyHostList(r io.Reader, want hostCertList) error {
	scanner := bufio.NewScanner(r)
	if !scanner.Scan() || scanner.Text() != "# certificates.list" {
		return errors.New("missing certificate inventory")
	}
	seen := make(map[string]bool, len(want))
	for scanner.Scan() {
		line := scanner.Text()
		if line == "" {
			if len(seen) == len(want) && !scanner.Scan() && scanner.Err() == nil {
				return nil
			}
			break
		}
		file, _, _ := strings.Cut(line, " ")
		entry, ok := want[file]
		if !ok || seen[file] || line+"\n" != entry.line() {
			return errors.New("unexpected certificate binding")
		}
		seen[file] = true
	}
	return errors.New("incomplete certificate inventory")
}

// The listener is private to this generation. Stage replacements before
// withdrawing overlapping filters. A regular renewal keeps the binding.
func (e hostCertEntry) install(ctx context.Context, dir string, add bool, pair *tls.Certificate) error {
	data, err := certPayload(pair)
	if err != nil {
		return err
	}
	defer zeroBytes(data)
	if add {
		if err := runCertCommand(ctx, dir, "new ssl cert "+e.file, nil); err != nil {
			return err
		}
	}
	if err := runCertCommand(ctx, dir, "set ssl cert "+e.file+" <<", data); err != nil {
		return err
	}
	if err := runCertCommand(ctx, dir, "commit ssl cert "+e.file, nil); err != nil {
		return err
	}
	if add {
		return runCertCommand(ctx, dir, "add ssl crt-list certificates.list <<", []byte(e.line()))
	}
	return nil
}

func (p *eventPlane) rotateHostCertificates(ctx context.Context, dir string, old, next map[string][]byte) error {
	parsed, err := parseWorkerCertificates(next)
	if err != nil {
		return err
	}
	// Keep unchanged names available throughout the update. Withhold
	// removals and replacements from dispatch and discovery before the
	// first change, including on existing H2 and QUIC connections.
	continuous := make(workerCertificates)
	for host, pair := range parsed {
		if bytes.Equal(old[host], next[host]) {
			continuous[host] = pair
		}
	}
	p.listenerTLS.Store(continuous.leaves())
	before, after := hostCertEntries(old), hostCertEntries(next)
	changed := make(hostCertList)
	for name, entry := range after {
		prior, exists := before[name]
		if exists && bytes.Equal(prior.pem, entry.pem) {
			continue
		}
		if err := entry.install(ctx, dir, !exists, parsed[entry.hosts[0]]); err != nil {
			_ = runCertCommand(ctx, dir, "abort ssl cert "+name, nil)
			return err
		}
		changed[name] = entry
	}
	for file := range before {
		if _, ok := after[file]; ok {
			continue
		}
		if err := runCertCommand(ctx, dir, "del ssl crt-list certificates.list "+file, nil); err != nil {
			return err
		}
		if err := runCertCommand(ctx, dir, "del ssl cert "+file, nil); err != nil {
			return err
		}
		if err := os.Remove(filepath.Join(dir, file)); err != nil {
			return err
		}
	}
	c, err := openHostAdmin(ctx, dir, "show ssl crt-list certificates.list", nil)
	if err != nil {
		return err
	}
	defer c.Close()
	if err := verifyHostList(c, after); err != nil {
		return err
	}
	for file, entry := range changed {
		// Check both actual TLS transports for new and renewed names.
		// A regrouped but unchanged set still needs a live witness.
		for i, host := range entry.hosts {
			if i > 0 && bytes.Equal(old[host], next[host]) {
				continue
			}
			if err := probePair(ctx, p.listener, host, parsed[host]); err != nil {
				_ = runCertCommand(ctx, dir, "abort ssl cert "+file, nil)
				return fmt.Errorf("listener did not confirm %s certificate: %w", host, err)
			}
		}
		if err := lkgcache.AtomicWriteFile(filepath.Join(dir, file), entry.pem, 0600); err != nil {
			return err
		}
	}
	if err := lkgcache.AtomicWriteFile(filepath.Join(dir, "certificates.list"), []byte(after.list()), 0600); err != nil {
		return err
	}
	p.listenerTLS.Store(parsed.leaves())
	return nil
}
