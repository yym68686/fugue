package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"errors"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/testkit"
	"github.com/quic-go/quic-go/http3"
)

// Establish both SSE reads before pausing one. A fresh connection after
// saturation could be assigned a different Worker socket and hide the stall.
func TestEventSlowReadLeavesWorkerProgress(t *testing.T) {
	dir := hostProxyDirectory(t)
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	const chunks = 4096
	block := bytes.Repeat([]byte("data: x\n\n"), 910)
	start := make(chan struct{})
	heartbeat := make(chan struct{})
	var sent atomic.Int32
	origin := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		reader, writer := io.Pipe()
		go func() {
			defer writer.Close()
			if _, err := io.WriteString(writer, "data: open\n\n"); err != nil {
				return
			}
			if req.URL.Path == "/peer" {
				select {
				case <-heartbeat:
					_, _ = io.WriteString(writer, "data: live\n\n")
				case <-req.Context().Done():
				}
				return
			}
			select {
			case <-start:
			case <-req.Context().Done():
				return
			}
			for range chunks {
				if _, err := writer.Write(block); err != nil {
					return
				}
				sent.Add(1)
			}
		}()
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: reader, ContentLength: -1}, nil
	})
	site := startWorkerHost(t, ctx, dir, origin)
	defer func() {
		cancel()
		select {
		case err := <-site.ended:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("host exit: %v", err)
			}
		case <-time.After(5 * time.Second):
			t.Error("host failed to drain")
		}
	}()
	cfg := &tls.Config{RootCAs: site.roots, ServerName: site.host}
	h2 := &http.Transport{TLSClientConfig: cfg.Clone(), ForceAttemptHTTP2: true}
	defer h2.CloseIdleConnections()
	h3 := &http3.Transport{TLSClientConfig: cfg.Clone()}
	defer h3.Close()
	open := func(client http.RoundTripper, path string, major int) io.ReadCloser {
		t.Helper()
		req := testkit.Must(http.NewRequestWithContext(ctx, http.MethodGet, "https://"+site.addr.String()+path, nil))(t)
		req.Host = site.host
		req.Header.Set("Accept", "text/event-stream")
		res := testkit.Must(client.RoundTrip(req))(t)
		buf := make([]byte, len("data: open\n\n"))
		_, err := io.ReadFull(res.Body, buf)
		if err != nil || res.ProtoMajor != major || res.StatusCode != 200 || string(buf) != "data: open\n\n" {
			_ = res.Body.Close()
			t.Fatalf("%s did not open on HTTP/%d: %s %d %q %v", path, major, res.Proto, res.StatusCode, buf, err)
		}
		return res.Body
	}
	slow := open(h2, "/slow", 2)
	defer slow.Close()
	peer := open(h3, "/peer", 3)
	defer peer.Close()
	close(start)
	for {
		n := sent.Load()
		select {
		case <-ctx.Done():
			t.Fatalf("origin never reached backpressure after %d blocks", n)
		case <-time.After(180 * time.Millisecond):
		}
		if n == chunks {
			t.Fatal("entire response buffered despite paused client")
		}
		if n > 0 && n == sent.Load() {
			break
		}
	}

	close(heartbeat)
	deadline := time.AfterFunc(2*time.Second, cancel)
	beat, err := io.ReadAll(peer)
	deadline.Stop()
	if err != nil || string(beat) != "data: live\n\n" {
		t.Fatalf("peer lost heartbeat with paused response at block %d: %q %v", sent.Load(), beat, err)
	}

	want, got := sha256.New(), sha256.New()
	for range chunks {
		want.Write(block)
	}
	n, err := io.Copy(got, slow)
	if err != nil || n != int64(chunks*len(block)) || !bytes.Equal(got.Sum(nil), want.Sum(nil)) {
		t.Fatalf("resumed response corrupt after %d bytes: %v", n, err)
	}
}
