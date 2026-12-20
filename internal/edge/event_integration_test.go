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
	"log"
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
)

// Opt in with the pinned HAProxy build from tests/edge-event. All traffic stays
// on loopback. Exercise the shipped config, filters, TLS and drain together.
func TestEventPlaneLoopback(t *testing.T) {
	testEventPlaneLoopback(t, false)
}

func TestEventLostClaimReply(t *testing.T) {
	testEventPlaneLoopback(t, true)
}

func testEventPlaneLoopback(t *testing.T, loseClaim bool) {
	t.Helper()
	bin := os.Getenv("FUGUE_TEST_HAPROXY_BINARY")
	if bin == "" {
		t.Skip("set FUGUE_TEST_HAPROXY_BINARY to exercise HAProxy")
	}
	if !filepath.IsAbs(bin) {
		t.Fatal("HAProxy path must be absolute")
	}
	dir, err := os.MkdirTemp("", "hep-")
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(dir)
	if err := os.Symlink(bin, filepath.Join(dir, "haproxy")); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	var calls atomic.Int32
	done := make(chan struct{})
	release := make(chan struct{})
	payload := bytes.Repeat([]byte("v"), 1456108)
	origin := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) != 1 {
			t.Error("POST replay")
			w.WriteHeader(409)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || !bytes.Equal(payload, body) || r.Trailer.Get("X-Upload-Checksum") != "body-only" || r.ProtoMajor != 2 || r.Host != "origin.example.test" ||
			r.Header.Get("X-Fugue-Release-ID") != "release-a" || r.Header.Get(edgeRequestIDHeader) == "" {
			t.Error("lost request integrity, protocol or release identity")
		}
		w.Header().Set("Alt-Svc", "h3=\":443\"")
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Trailer", "X-Stream-Checksum")
		_, _ = io.WriteString(w, "data: one\n\n")
		w.(http.Flusher).Flush()
		select {
		case <-release:
		case <-r.Context().Done():
			return
		}
		_, _ = io.WriteString(w, "data: two\n\n")
		w.Header().Set("X-Stream-Checksum", "body-only")
		close(done)
	}))
	leaf, priv := testCaddyTLSKeyPair(t, "instance-a.origin.example.test")
	pair, err := tls.X509KeyPair([]byte(leaf), []byte(priv))
	if err != nil {
		t.Fatal(err)
	}
	origin.EnableHTTP2 = true
	origin.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	origin.StartTLS()
	defer origin.Close()
	ca := []byte(leaf + "\n")
	s, g, key := eventFixture(t, netip.MustParseAddrPort(origin.Listener.Addr().String()), ca)
	var records recoveryLog
	s.Logger = log.New(&records, "", 0)
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	p, err := s.newEventPlane([]eventGrant{g}, key.Public().(ed25519.PublicKey), ca, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	cert, k := testCaddyTLSKeyPair(t, "app.example.test")
	roots := x509.NewCertPool()
	roots.AppendCertsFromPEM([]byte(cert))
	l, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	listener := netip.MustParseAddrPort(l.Addr().String())
	l.Close()
	if err := p.stage(dir, listener, ca, []byte(cert+"\n"+k+"\n")); err != nil {
		t.Fatal(err)
	}
	if loseClaim {
		// Only the fault-injection run discards the successful socket response.
		// Use the real HAProxy rules, denied request and end-of-stream filter.
		if err := p.setReceipts(filepath.Join(dir, "receipts")); err != nil {
			t.Fatal(err)
		}
		original := "if response and response.status == 200 then return response.body end"
		drop := `if path == "claim" and response and response.status == 200 then return nil end`
		script := strings.Replace(string(eventMeter), original, drop+"\n    "+original, 1)
		if script == string(eventMeter) {
			t.Fatal("could not inject lost reply")
		}
		if err := os.WriteFile(filepath.Join(dir, "meter.lua"), []byte(script), 0600); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	ended := make(chan error, 1)
	go func() { ended <- p.run(ctx, dir, func() error { return nil }) }()
	for {
		conn, e := net.DialTimeout("tcp", listener.String(), time.Second)
		if e == nil {
			conn.Close()
			break
		}
		select {
		case e := <-ended:
			t.Fatal(e)
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}
	// Each test client sends exactly one HTTP/2 stream. The response
	// trailer can arrive before net/http releases that stream to the idle
	// pool. Close the connection when the stream settles so an idle socket
	// cannot outlive both clients and keep HAProxy in soft stop.
	transport := &http.Transport{
		DisableKeepAlives: true,
		TLSClientConfig:   &tls.Config{RootCAs: roots},
		ForceAttemptHTTP2: true,
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			return new(net.Dialer).DialContext(ctx, "tcp4", listener.String())
		},
	}
	send := func(client *http.Client, extra string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", "https://app.example.test/v1/tasks", bytes.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Accept", "text/event-stream")
		if extra != "" {
			req.Header.Set(extra, "invalid")
		}
		req.Trailer = http.Header{"X-Upload-Checksum": []string{"body-only"}}
		req.GetBody = nil
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}
	// Rejecting an unfinished upload can close its HTTP/2 connection.
	// Keep that pool separate so the valid POST never needs a replay.
	rejected := &http.Client{Transport: transport.Clone()}
	bad := send(rejected, "X-Fugue-Edge-Route-Host")
	bad.Body.Close()
	if bad.StatusCode != http.StatusServiceUnavailable || bad.ProtoMajor != 2 || calls.Load() != 0 {
		t.Fatalf("untrusted routing header got %s over %s, origin calls %d", bad.Status, bad.Proto, calls.Load())
	}
	client := &http.Client{Transport: transport}
	resp := send(client, "")
	defer resp.Body.Close()
	if loseClaim {
		resp.Body.Close()
		if resp.StatusCode != 503 {
			t.Fatalf("lost claim reply got %d", resp.StatusCode)
		}
		cancel()
		select {
		case e := <-ended:
			if !errors.Is(e, context.Canceled) {
				t.Fatal(e)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("missing withdrawal pinned the proxy after a lost claim reply")
		}
		journal, err := os.ReadFile(p.receipts.path)
		if err != nil || !bytes.Contains(journal, []byte(`"phase":"withdrawn"`)) || calls.Load() != 0 {
			t.Fatalf("expected durable withdrawal and no dispatch, err=%v calls=%d journal=%s", err, calls.Load(), journal)
		}
		checkFlowDrained(t, &s.flows)
		return
	}
	if resp.StatusCode != 200 || resp.ProtoMajor != 2 || resp.Header.Get("Alt-Svc") != "" {
		t.Fatalf("unexpected response %d %s or unverified announcement", resp.StatusCode, resp.Proto)
	}
	// The origin is holding its response open. The upload reservation
	// should already be available to the next request.
	for {
		s.flows.mu.Lock()
		released := s.flows.uploadReleased
		s.flows.mu.Unlock()
		if released == eventBufferBytes {
			break
		}
		select {
		case <-time.After(10 * time.Millisecond):
		case <-ctx.Done():
			t.Fatal("streaming response pinned its completed upload")
		}
	}
	if p.stopAdmission() != 1 {
		t.Fatal("no outstanding stream")
	}
	close(release)
	body, err := io.ReadAll(resp.Body)
	if err != nil || string(body) != "data: one\n\ndata: two\n\n" || resp.Trailer.Get("X-Stream-Checksum") != "body-only" {
		t.Fatalf("stream interrupted: %v", err)
	}
	<-done
	cancel()
	select {
	case e := <-ended:
		if !errors.Is(e, context.Canceled) {
			t.Fatal(e)
		}
	case <-time.After(6 * time.Second):
		t.Fatal("proxy failed to drain")
	}
	if calls.Load() != 1 || s.metrics.proxyObservations != 1 || s.flows.active != 0 || s.lastBusinessSuccess.IsZero() {
		t.Fatalf("stream not settled, calls %d observations %d active %d", calls.Load(), s.metrics.proxyObservations, s.flows.active)
	}
	// The buffered-upload histogram only covers disk spooling. Streaming
	// usage belongs to the same per-request traffic fact as Go forwarding.
	summary := recoverySummary(t, &records)
	if summary["request_body_read_bytes"] != float64(len(payload)) || summary["request_body_complete"] != true {
		t.Fatal("incorrect streaming upload usage")
	}
	var facts int
	for line := range strings.SplitSeq(records.String(), "\n") {
		var fact map[string]any
		if json.Unmarshal([]byte(line), &fact) != nil || fact["event_type"] != "request_fact" {
			continue
		}
		if fact["bytes_in"] != float64(len(payload)) || fact["bytes_out"] != float64(len(body)) || fact["release_id"] != "release-a" {
			t.Fatal("incorrect release or usage")
		}
		facts++
	}
	if facts != 1 || !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") {
		t.Fatal("missing usage fact or media type")
	}
}
