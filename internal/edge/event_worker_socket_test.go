package edge

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptrace"
	"net/netip"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/gorilla/websocket"
	"github.com/quic-go/quic-go/http3"
)

// Count accepted Worker connections, independently of the public protocol.
// A completed upload must relinquish its socket even when the same public
// session immediately submits the next request.
func TestEventWorkerSocketLifetime(t *testing.T) {
	bin := os.Getenv("FUGUE_TEST_HAPROXY_BINARY")
	if bin == "" {
		t.Skip("requires the packaged Linux proxy")
	}
	dir := t.TempDir()
	const host = "app.example.test"
	crt, key := testCaddyTLSKeyPair(t, host)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(crt)) {
		t.Fatal("invalid fixture CA")
	}
	listener := testkit.Must(net.Listen("tcp4", "127.0.0.1:0"))(t)
	addr := netip.MustParseAddrPort(listener.Addr().String())
	mustNoErr(t, listener.Close())
	p := &eventPlane{host: true, quic: true, service: &Service{}}
	mustNoErr(t, p.stageHost(dir, addr, nil, map[string][]byte{host: []byte(crt + "\n" + key + "\n")}))

	type connectionID struct{}
	var accepted, uploads atomic.Int32
	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	worker := &http.Server{
		Protocols: &protocols,
		ConnContext: func(ctx context.Context, _ net.Conn) context.Context {
			return context.WithValue(ctx, connectionID{}, strconv.Itoa(int(accepted.Add(1))))
		},
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/upgrade" {
				c, err := (&websocket.Upgrader{}).Upgrade(w, r, nil)
				if err != nil {
					t.Error(err)
					return
				}
				defer c.Close()
				if err = c.WriteMessage(websocket.TextMessage, []byte("ready")); err != nil {
					t.Error(err)
				}
				return
			}
			w.Header().Set("X-Worker-Socket", r.Context().Value(connectionID{}).(string))
			w.Header().Set("X-Worker-Protocol", r.Proto)
			if r.URL.Path == "/read" {
				if r.Method != http.MethodGet {
					t.Error("read method changed")
				}
				w.WriteHeader(http.StatusNoContent)
				return
			}
			uploads.Add(1)
			if r.Method != http.MethodPost {
				t.Errorf("upload method changed, length %d", len(r.Method))
			}
			if r.URL.Path == "/early" {
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				return
			}
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != "payload" {
				t.Errorf("wrong upload, got %d bytes, error %v", len(body), err)
			}
			w.WriteHeader(http.StatusNoContent)
		}),
	}
	sock := testkit.Must(net.Listen("unix", filepath.Join(dir, "worker.sock")))(t)
	defer worker.Close()
	go func() { _ = worker.Serve(sock) }()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "-db", "-f", "haproxy.cfg")
	cmd.Dir = dir
	cmd.Stderr = os.Stderr
	mustNoErr(t, cmd.Start())
	defer func() { cancel(); _ = cmd.Wait() }()
	for {
		c, err := net.DialTimeout("tcp", addr.String(), time.Second)
		if err == nil {
			c.Close()
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(20 * time.Millisecond):
		}
	}

	cfg := &tls.Config{RootCAs: roots, ServerName: host}
	h1 := &http.Transport{TLSClientConfig: cfg.Clone()}
	defer h1.CloseIdleConnections()
	h2 := &http.Transport{TLSClientConfig: cfg.Clone(), ForceAttemptHTTP2: true}
	defer h2.CloseIdleConnections()
	h3 := &http3.Transport{TLSClientConfig: cfg.Clone()}
	defer h3.Close()
	seen := make(map[string]bool)
	for _, client := range []struct {
		major     int
		transport http.RoundTripper
	}{{1, h1}, {2, h2}, {3, h3}} {
		major := client.major
		readSocket := ""
		for j, path := range []string{"/read", "/upload", "/upload", "/early", "/upload", "/read"} {
			method, body, status := http.MethodPost, "payload", http.StatusNoContent
			switch path {
			case "/read":
				method, body = http.MethodGet, ""
			case "/early":
				status = http.StatusRequestEntityTooLarge
				// HTTP/1 clients may close on a response during a body write.
				// Only multiplexed protocols can cancel one open upload stream.
				if major > 1 {
					body = strings.Repeat("s", 1456108)
				}
			}
			var reused atomic.Bool
			trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) { reused.Store(info.Reused) }}
			req := testkit.Must(http.NewRequestWithContext(httptrace.WithClientTrace(ctx, trace), method, "https://"+addr.String()+path, strings.NewReader(body)))(t)
			req.Host = host
			req.GetBody = nil
			resp := testkit.Must(client.transport.RoundTrip(req))(t)
			_, err := io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			socket, protocol := resp.Header.Get("X-Worker-Socket"), resp.Header.Get("X-Worker-Protocol")
			if err != nil || resp.StatusCode != status || resp.ProtoMajor != major || socket == "" {
				t.Fatalf("H%d %s response %d, private socket %q, %v", major, path, resp.StatusCode, socket, err)
			}
			if j > 0 && !reused.Load() {
				t.Errorf("H%d %s lost public connection at request %d", major, path, j)
			}
			if path == "/read" {
				if protocol != "HTTP/2.0" {
					t.Errorf("H%d private read used %s", major, protocol)
				}
				if readSocket != "" && socket != readSocket {
					t.Errorf("H%d private read socket changed from %s to %s (%s)", major, readSocket, socket, protocol)
				}
				readSocket = socket
			} else {
				if protocol != "HTTP/1.1" {
					t.Errorf("H%d private upload used %s", major, protocol)
				}
				if seen[socket] {
					t.Errorf("H%d %s private upload socket %s (%s) was not dedicated", major, path, socket, protocol)
				}
				seen[socket] = true
			}
		}
	}
	if uploads.Load() != 12 {
		t.Errorf("expected 12 dispatches, observed %d", uploads.Load())
	}
	dialer := websocket.Dialer{TLSClientConfig: cfg.Clone()}
	ws, _, err := dialer.DialContext(ctx, "wss://"+addr.String()+"/upgrade", http.Header{"Host": {host}})
	mustNoErr(t, err)
	defer ws.Close()
	mustNoErr(t, ws.SetReadDeadline(time.Now().Add(2*time.Second)))
	_, body, err := ws.ReadMessage()
	if err != nil || string(body) != "ready" {
		t.Fatalf("upgrade failed, %v", err)
	}
}
