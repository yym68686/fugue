package edge

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

// Exercise the actual packaged QUIC mux with a single QUIC connection. A
// Transport may otherwise hide a depleted stream window by redialing.
func TestEventQUICReturnsCreditWhileResponsesStayOpen(t *testing.T) {
	bin := os.Getenv("FUGUE_TEST_HAPROXY_BINARY")
	if bin == "" {
		t.Skip("requires the Linux host proxy")
	}
	const host = "credit.example.test"
	const window = 200
	dir := t.TempDir()
	crt, key := testCaddyTLSKeyPair(t, host)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(crt)) {
		t.Fatal("invalid test CA")
	}
	mustNoErr(t, os.WriteFile(filepath.Join(dir, "tls.pem"), []byte(crt+"\n"+key), 0600))
	var sent, early atomic.Int32
	release := make(chan struct{})
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/hold" {
			w.Header().Set("Content-Type", "text/event-stream")
			w.WriteHeader(200)
			w.(http.Flusher).Flush()
			select {
			case <-release:
			case <-r.Context().Done():
			}
			return
		}
		if r.URL.Path == "/early" {
			early.Add(1)
			w.Header().Set("Connection", "close")
			w.WriteHeader(http.StatusRequestEntityTooLarge)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || r.Method != "POST" || string(body) != "payload" {
			t.Error("upload changed")
		}
		sent.Add(1)
		w.WriteHeader(204)
	}))
	defer origin.Close()
	defer close(release)
	sock := testkit.Must(net.ListenPacket("udp4", "127.0.0.1:0"))(t)
	addr := sock.LocalAddr().String()
	mustNoErr(t, sock.Close())
	config := fmt.Sprintf(`global
  nbthread 1
  tune.quic.frontend.max-streams-bidi %d
defaults
  mode http
  timeout client 30s
  timeout server 30s
  timeout connect 3s
  retries 0
listen check
  bind quic4@%s ssl crt tls.pem strict-sni alpn h3
  http-request deny if { path /deny }
  server origin %s
`, window, addr, origin.Listener.Addr())
	mustNoErr(t, os.WriteFile(filepath.Join(dir, "quic.cfg"), []byte(config), 0600))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-db", "-f", "quic.cfg")
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	mustNoErr(t, cmd.Start())
	defer func() { cancel(); _ = cmd.Wait() }()
	var conn *quic.Conn
	for attempt := 0; attempt < 10; attempt++ {
		dial, stop := context.WithTimeout(ctx, 500*time.Millisecond)
		var err error
		conn, err = quic.DialAddr(dial, addr, &tls.Config{RootCAs: roots, ServerName: host, NextProtos: []string{"h3"}}, nil)
		stop()
		if err == nil {
			break
		}
		if attempt == 9 {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	defer conn.CloseWithError(0, "done")
	client := new(http3.Transport).NewClientConn(conn)
	var open []*http.Response
	defer func() {
		for _, res := range open {
			res.Body.Close()
		}
	}()
	for _, held := range []int{window / 2, window - 1} {
		for len(open) < held {
			req := testkit.Must(http.NewRequestWithContext(ctx, "GET", "https://"+host+"/hold", nil))(t)
			res := testkit.Must(client.RoundTrip(req))(t)
			if res.StatusCode != 200 {
				res.Body.Close()
				t.Fatalf("hold %d status=%d", len(open), res.StatusCode)
			}
			open = append(open, res)
		}
		// Share the final stream slot between local denials, an early
		// origin response and subsequent accepted uploads. No redial.
		checkStoppedQUICUpload(t, ctx, client, "https://"+host+"/deny")
		large := strings.Repeat("x", 1456108)
		for _, path := range []string{"/deny", "/early", "/deny", "/early"} {
			req := testkit.Must(http.NewRequestWithContext(ctx, "POST", "https://"+host+path, strings.NewReader(large)))(t)
			req.GetBody = nil
			want := http.StatusForbidden
			dispatched := early.Load()
			if path == "/early" {
				want = http.StatusRequestEntityTooLarge
				dispatched++
			}
			res := testkit.Must(client.RoundTrip(req))(t)
			_, err := io.Copy(io.Discard, res.Body)
			res.Body.Close()
			if err != nil || res.StatusCode != want || early.Load() != dispatched {
				t.Fatalf("%d held, %s returned %d, origin calls %d, expected %d, err %v", held, path, res.StatusCode, early.Load(), dispatched, err)
			}
		}
		before := sent.Load()
		for i := 1; i <= window+1; i++ {
			short, stop := context.WithTimeout(ctx, 2*time.Second)
			req := testkit.Must(http.NewRequestWithContext(short, "POST", "https://"+host+"/short", strings.NewReader("payload")))(t)
			req.GetBody = nil
			res, err := client.RoundTrip(req)
			if err != nil {
				stop()
				t.Fatalf("%d held, short stream %d, reached origin %d times: %v", held, i, sent.Load()-before, err)
			}
			_, err = io.Copy(io.Discard, res.Body)
			res.Body.Close()
			stop()
			if err != nil || res.StatusCode != 204 || sent.Load() != before+int32(i) {
				t.Fatalf("%d held, short request %d: status %d, calls=%d, err=%v", held, i, res.StatusCode, sent.Load()-before, err)
			}
		}
		t.Logf("%d long responses stayed open for %d sequential uploads", held, sent.Load()-before)
	}
}

// Issue a POST without sending the body or FIN. A complete rejection
// must stop the upload while preserving the response. Counting only
// MAX_STREAMS updates misses connection credit lost to discarded bytes.
func checkStoppedQUICUpload(t *testing.T, ctx context.Context, c *http3.ClientConn, target string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	stream := testkit.Must(c.OpenRequestStream(ctx))(t)
	defer stream.Close()
	until, _ := ctx.Deadline()
	mustNoErr(t, stream.SetDeadline(until))
	req := testkit.Must(http.NewRequestWithContext(ctx, "POST", target, http.NoBody))(t)
	req.ContentLength = 1456108
	mustNoErr(t, stream.SendRequestHeader(req))
	res := testkit.Must(stream.ReadResponse())(t)
	defer res.Body.Close()
	if _, err := io.Copy(io.Discard, res.Body); err != nil || res.StatusCode != http.StatusForbidden {
		t.Fatalf("early deny returned %d, read err %v", res.StatusCode, err)
	}
	select {
	case <-stream.Context().Done():
		var stopped *quic.StreamError
		cause := context.Cause(stream.Context())
		if !errors.As(cause, &stopped) || !stopped.Remote || stopped.ErrorCode != quic.StreamErrorCode(http3.ErrCodeNoError) {
			t.Fatalf("request send side ended with %v, want remote H3_NO_ERROR", cause)
		}
	case <-ctx.Done():
		t.Fatal("HTTP/3 rejection left upload running")
	}
}
