// A single-use, non-redirecting, public data-plane witness for fleet convergence.
package main

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"os"
	"strings"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

type witness struct {
	Protocol string `json:"protocol"`
	Node     string `json:"node"`
	Group    string `json:"group"`
	Proof    string `json:"proof"`
	Body     string `json:"body"`
	AltSvc   string `json:"altSvc"`
	Status   int    `json:"status"`
	Listener string `json:"listener,omitempty"`
}

// The optional host observation binds the directed public request to one service
// invocation. Credentials and launch identities are never sent to the peer.
type launch struct {
	instance, epoch, invocation string
}

func (l launch) proof(node, group, nonce string) string {
	input := strings.Join([]string{"fugue.edge-listener/v1", node, group, l.instance, l.epoch, l.invocation, nonce}, "\n")
	return fmt.Sprintf("%x", sha256.Sum256([]byte(input)))
}

func observe(ctx context.Context, rt http.RoundTripper, protocol, host, path, node, group string, expected *launch) (witness, error) {
	if expected != nil && (protocol != "h3" && protocol != "h2" || expected.instance == "" || expected.epoch == "" || expected.invocation == "") {
		return witness{}, errors.New("expected a complete host listener identity")
	}
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return witness{}, err
	}
	token := hex.EncodeToString(nonce[:])
	w := witness{Protocol: protocol, Node: node, Group: group}
	for _, method := range []string{"HEAD", "GET"} {
		route := path
		if method == "HEAD" {
			route = "/"
		}
		req, err := http.NewRequestWithContext(ctx, method, "https://"+host+route, nil)
		if err != nil || req.Host != host || req.URL.User != nil || req.URL.RawQuery != "" || req.URL.Fragment != "" {
			return w, errors.New("invalid probe host or path")
		}
		if method == "HEAD" {
			req.Header.Set("X-Fugue-Route-Probe", "1")
			req.Header.Set("X-Fugue-Route-Probe-Nonce", token)
		}
		req.Header.Set("Cache-Control", "no-cache")
		response, err := rt.RoundTrip(req)
		if err != nil {
			return w, fmt.Errorf("%s %s response headers: %w", protocol, method, err)
		}
		body, err := io.ReadAll(io.LimitReader(response.Body, 65537))
		response.Body.Close()
		if err != nil {
			return w, fmt.Errorf("%s %s response body: %w", protocol, method, err)
		}
		if response.TLS == nil || len(response.TLS.VerifiedChains) == 0 || response.TLS.NegotiatedProtocol != protocol ||
			fmt.Sprintf("h%d", response.ProtoMajor) != protocol {
			return w, errors.New("TLS or ALPN mismatch")
		}
		h := response.Header.Get
		if method == "HEAD" {
			until, err := time.Parse(time.RFC3339Nano, h("X-Fugue-Route-Valid-Until"))
			w.Proof = h("X-Fugue-Route-Proof")
			if response.StatusCode != 204 || h("X-Fugue-Route-Probe-Nonce") != token ||
				h("X-Fugue-Route-Edge-Id") != node || h("X-Fugue-Route-Edge-Group") != group ||
				w.Proof == "" || err != nil || !until.After(time.Now()) {
				return w, errors.New("missing fresh node route witness")
			}
			if expected != nil {
				values := response.Header.Values("X-Fugue-Route-Listener")
				if len(values) != 1 || values[0] != expected.proof(node, group, token) {
					return w, errors.New("different or missing host listener proof")
				}
				w.Listener = values[0]
			}
			continue
		}
		w.Status = response.StatusCode
		if w.Status != 200 || len(body) == 0 || len(body) > 65536 || len(response.Header.Values("Alt-Svc")) > 1 {
			return w, errors.New("invalid application health response")
		}
		w.Body = fmt.Sprintf("%x", sha256.Sum256(body))
		w.AltSvc = h("Alt-Svc")
	}
	return w, nil
}

func run(args []string) error {
	if len(args) == 1 && args[0] == "protocol" {
		return json.NewEncoder(os.Stdout).Encode(map[string]int{"http2": 1, "http3": 1, "dns": 1})
	}
	if len(args) > 0 && args[0] == "verify-dns" {
		return authority(args[1:], os.Stdout)
	}
	var expected *launch
	switch len(args) {
	case 6:
	case 9:
		expected = &launch{args[6], args[7], args[8]}
	default:
		return errors.New("usage: fugue-edge-fleet-probe IP HOST PATH NODE GROUP h2|h3 [INSTANCE EPOCH INVOCATION]")
	}
	ip, err := netip.ParseAddr(args[0])
	if err != nil || !ip.Is4() || !ip.IsGlobalUnicast() || ip.IsPrivate() {
		return errors.New("expected public IPv4")
	}
	address := netip.AddrPortFrom(ip, 443).String()
	cfg := &tls.Config{ServerName: args[1], MinVersion: tls.VersionTLS12}
	var rt http.RoundTripper
	switch args[5] {
	case "h3":
		t := &http3.Transport{TLSClientConfig: cfg, Dial: func(ctx context.Context, _ string, config *tls.Config, q *quic.Config) (*quic.Conn, error) {
			return quic.DialAddrEarly(ctx, address, config, q)
		}}
		defer t.Close()
		rt = t
	case "h2":
		t := &http.Transport{ForceAttemptHTTP2: true, TLSClientConfig: cfg, DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "tcp", address)
		}}
		defer t.CloseIdleConnections()
		rt = t
	default:
		return errors.New("unsupported ALPN")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	result, err := observe(ctx, rt, args[5], args[1], args[2], args[3], args[4], expected)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(result)
}

// Fleet distinguishes a missing observation from a rejected identity or
// response. Never use a diagnostic string to decide whether to observe again.
func failureCode(err error) int {
	if errors.Is(err, context.DeadlineExceeded) {
		return 75 // EX_TEMPFAIL
	}
	return 1
}

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(failureCode(err))
	}
}
