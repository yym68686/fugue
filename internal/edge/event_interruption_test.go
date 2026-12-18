package edge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/testkit"
)

// Exercise the real mux when one peer closes first. In particular a 413 may
// arrive before EOM and an HTTP/2 response may be reset well after headers.
func TestEventInterruptedTransfers(t *testing.T) {
	bin := os.Getenv("FUGUE_TEST_HAPROXY_BINARY")
	if bin == "" {
		t.Skip("set FUGUE_TEST_HAPROXY_BINARY for the Linux integration test")
	}
	dir := testkit.Must(os.MkdirTemp("", "interrupt-"))(t)
	defer os.RemoveAll(dir)
	testkit.NoErr(t, os.Symlink(bin, filepath.Join(dir, "haproxy")))
	t.Setenv("PATH", dir)
	var early, stream atomic.Int32
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/early":
			early.Add(1)
			var prefix [16]byte
			if _, err := io.ReadFull(r.Body, prefix[:]); err != nil {
				t.Error(err)
			}
			w.WriteHeader(413)
		case "/cancel":
			stream.Add(1)
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: part\n\n")
			w.(http.Flusher).Flush()
			select {
			case <-r.Context().Done():
			case <-ctx.Done():
			}
		default:
			w.WriteHeader(404)
		}
	}))
	leaf, priv := testCaddyTLSKeyPair(t, "instance-a.origin.example.test")
	origin.EnableHTTP2 = true
	origin.TLS = &tls.Config{Certificates: []tls.Certificate{testkit.Must(tls.X509KeyPair([]byte(leaf), []byte(priv)))(t)}}
	origin.StartTLS()
	defer origin.Close()
	ca := []byte(leaf + "\n")
	s, g, key := eventFixture(t, netip.MustParseAddrPort(origin.Listener.Addr().String()), ca)
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	p := testkit.Must(s.newEventPlane([]eventGrant{g}, key.Public().(ed25519.PublicKey), ca, time.Now()))(t)
	p.host = true
	testkit.NoErr(t, p.setReceipts(filepath.Join(dir, "receipts")))
	const host = "app.example.test"
	cert, k := testCaddyTLSKeyPair(t, host)
	certs := map[string][]byte{host: []byte(cert + "\n" + k)}
	proof := fixturePublicProbe(t, s, host, certs)
	s.observeHostProbe(proof, time.Now())
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(cert))
	l := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
	listener := netip.MustParseAddrPort(l.Addr().String())
	l.Close()
	p.quic = true
	testkit.NoErr(t, p.stageHost(dir, listener, ca, certs))
	ended := make(chan error, 1)
	go func() { ended <- p.run(ctx, dir, func() error { return nil }) }()
	for {
		c, err := net.DialTimeout("tcp", listener.String(), time.Second)
		if err == nil {
			c.Close()
			break
		}
		select {
		case err := <-ended:
			t.Fatal(err)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(25 * time.Millisecond):
		}
	}
	perform := func(reqCtx context.Context, path string, body io.Reader, size int64) *http.Response {
		t.Helper()
		req := testkit.Must(http.NewRequestWithContext(reqCtx, "POST", "https://"+listener.String()+path, body))(t)
		req.Host = host
		req.GetBody = nil
		req.ContentLength = size
		req.Header.Set("Accept", "text/event-stream")
		req.Header.Set("Idempotency-Key", "single-dispatch")
		tr := &http.Transport{TLSClientConfig: &tls.Config{ServerName: host, RootCAs: roots}, ForceAttemptHTTP2: true}
		tr.DisableKeepAlives = true
		t.Cleanup(tr.CloseIdleConnections)
		return testkit.Must(tr.RoundTrip(req))(t)
	}
	// Let the first one-second announcement snapshot reach the proxy.
	// Never repeat a POST to wait for a discovery update.
	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case err := <-ended:
		t.Fatal(err)
	case <-time.After(1100 * time.Millisecond):
	}
	src, sink := io.Pipe()
	defer sink.Close()
	go func() { _, _ = sink.Write(bytes.Repeat([]byte("u"), 8192)) }()
	response := perform(ctx, "/early", src, 1456108)
	_ = sink.Close()
	_ = response.Body.Close()
	if response.StatusCode != 413 || response.ProtoMajor != 2 {
		t.Fatalf("early response %s %d", response.Proto, response.StatusCode)
	}
	reqCtx, stop := context.WithCancel(ctx)
	defer stop()
	res := perform(reqCtx, "/cancel", bytes.NewReader([]byte("body")), 4)
	if res.StatusCode != 200 || res.Header.Get("Alt-Svc") != externalHTTP3Announcement {
		t.Fatalf("public h3 proof missing, %d alt=%q", res.StatusCode, res.Header.Get("Alt-Svc"))
	}
	var data [12]byte
	_, err := io.ReadFull(res.Body, data[:])
	testkit.NoErr(t, err)
	stop()
	res.Body.Close()
	deadline := time.After(5 * time.Second)
	for atomic.LoadInt64(&s.activeProxyRequests) > 0 {
		select {
		case <-time.After(10 * time.Millisecond):
		case <-deadline:
			t.Fatalf("%d outstanding receipts", atomic.LoadInt64(&s.activeProxyRequests))
		}
	}
	cancel()
	select {
	case err := <-ended:
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out draining interrupted requests")
	}
	if early.Load() != 1 || stream.Load() != 1 {
		t.Fatalf("replayed POST, early=%d stream=%d", early.Load(), stream.Load())
	}
	receipts := map[string]eventUsage{}
	files := testkit.Must(filepath.Glob(filepath.Join(dir, "receipts", "*.wal")))(t)
	for _, file := range files {
		for line := range strings.SplitSeq(strings.TrimSpace(string(testkit.Must(os.ReadFile(file))(t))), "\n") {
			_, value, _ := strings.Cut(line, " ")
			var batch []eventUsage
			testkit.NoErr(t, json.Unmarshal([]byte(value), &batch))
			for _, row := range batch {
				receipts[row.Transaction] = row
			}
		}
	}
	first := receipts[response.Header.Get(edgeRequestIDHeader)]
	second := receipts[res.Header.Get(edgeRequestIDHeader)]
	if first.HTTPStatus != 413 || first.RequestForwarded <= 0 || first.RequestForwarded > 8192 ||
		second.HTTPStatus != 200 || second.RequestForwarded != 4 || second.ResponseForwarded < 12 || second.Phase != "abort" || len(receipts) != 2 {
		t.Fatalf("incorrect interrupted accounting, early=%+v canceled=%+v", first, second)
	}
	checkFlowDrained(t, &s.flows)
}
