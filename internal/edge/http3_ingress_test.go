package edge

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
	"github.com/quic-go/quic-go/http3"
)

func ingressFixture(t *testing.T, host, cert, key string) *http3Ingress {
	t.Helper()
	dir := t.TempDir()
	slot := filepath.Join(dir, strings.Repeat("a", 64))
	mustNoErr(t, os.Mkdir(slot, 0700))
	mustNoErr(t, os.WriteFile(filepath.Join(slot, "certificate.pem"), []byte(cert), 0600))
	mustNoErr(t, os.WriteFile(filepath.Join(slot, "private.pem"), []byte(key), 0600))
	file := filepath.Join(t.TempDir(), "activation.json")
	state, err := edgegroupfront.ApplyActivationCAS(file, edgegroupfront.ActivationCASRequest{
		GroupID: "edge-group-default", ExpectedSlot: "a", TargetSlot: "a", Operation: edgegroupfront.ActivationOperationInit, BundleGeneration: "bundle-1", WorkerSourceCommit: strings.Repeat("a", 40), WorkerImageDigest: "sha256:" + strings.Repeat("b", 64), Reason: "initialize ingress fixture"}, time.Now().UTC())
	mustNoErr(t, err)
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(cert)) {
		t.Fatal("invalid fixture certificate")
	}
	return &http3Ingress{name: host, node: "edge-one", activationFile: file, certDir: dir, expected: state.Current, roots: roots}
}

func TestHTTP3IngressAuthority(t *testing.T) {
	const host = "app.example.test"
	cert, key := testCaddyTLSKeyPair(t, host)
	g := ingressFixture(t, host, cert, key)
	pair, err := tls.X509KeyPair([]byte(cert), []byte(key))
	mustNoErr(t, err)
	if _, err := g.matchingPair([]byte("unselected")); err == nil {
		t.Fatal("authority accepted an unrelated Worker certificate")
	}
	match, err := g.matchingPair(pair.Certificate[0])
	mustNoErr(t, err)
	g.proof.Store(&http3Proof{match, time.Now().Add(time.Minute)})
	if _, err := g.certificate(&tls.ClientHelloInfo{ServerName: "other.example.test"}); err == nil {
		t.Fatal("unexpected SNI selected a certificate")
	}
	if _, err := g.certificate(&tls.ClientHelloInfo{ServerName: host}); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		host, method, early string
		status              int
	}{
		{"other.example.test", "GET", "", 421}, {host + ":8443", "GET", "", 421}, {host, "CONNECT", "", 405}, {host, "POST", "1", 425},
	} {
		r := httptest.NewRequest(tc.method, "https://"+host+"/", nil)
		r.ProtoMajor = 3
		r.TLS.ServerName = host
		r.Host = tc.host
		r.Header.Set("Early-Data", tc.early)
		w := httptest.NewRecorder()
		g.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("%s %s status=%d expected %d", tc.method, tc.host, w.Code, tc.status)
		}
	}
	g.proof.Store(&http3Proof{match, time.Now().Add(-time.Second)})
	if g.current() != nil {
		t.Fatal("expired route still accepted")
	}
	g.proof.Store(&http3Proof{match, time.Now().Add(time.Minute)})
	mustNoErr(t, os.Remove(g.activationFile))
	if g.current() != nil {
		t.Fatal("missing activation still accepted")
	}
}

func exerciseIngress(t *testing.T, ctx context.Context, g *http3Ingress, logs *recoveryLog, payload []byte) {
	t.Helper()
	mustNoErr(t, g.refresh(ctx))
	sock, err := net.ListenPacket("udp4", "127.0.0.1:0")
	mustNoErr(t, err)
	defer sock.Close()
	srv := g.server()
	defer srv.Close()
	go srv.Serve(sock)
	cfg := &tls.Config{ServerName: g.name, RootCAs: g.roots}
	exerciseHTTP3PathChange(t, ctx, cfg, sock.LocalAddr().String(), logs, "HTTP/1.1")
	tr := &http3.Transport{TLSClientConfig: cfg}
	defer tr.Close()
	request := func(method, path string, body io.Reader, status int) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, "https://"+sock.LocalAddr().String()+path, body)
		mustNoErr(t, err)
		req.Host = g.name
		req.Header.Set("X-Fugue-Edge-Client-Remote-Addr", "203.0.113.7:8000")
		req.Header.Set("X-Forwarded-For", "203.0.113.7")
		req.Header.Set("Content-Type", "application/json")
		resp, err := tr.RoundTrip(req)
		mustNoErr(t, err)
		if resp.StatusCode != status || resp.ProtoMajor != 3 || resp.TLS.NegotiatedProtocol != "h3" || resp.Header.Get("Alt-Svc") != "" {
			resp.Body.Close()
			t.Fatalf("%s %s: status=%d proto=%s discovery=%q", method, path, resp.StatusCode, resp.Proto, resp.Header.Get("Alt-Svc"))
		}
		return resp
	}
	slow := request("GET", "/slow", nil, 200)
	defer slow.Body.Close()
	start := time.Now()
	post := request("POST", "/v1/tasks", bytes.NewReader(payload), 200)
	data, err := io.ReadAll(post.Body)
	mustNoErr(t, err)
	mustNoErr(t, post.Body.Close())
	if string(data) != "ok" {
		t.Fatal("incorrect POST response")
	}
	t.Logf("ingress upload=%d elapsed=%s while 32MiB response unread", len(payload), time.Since(start))
	if strings.Contains(logs.String(), "client_remote_addr=203.0.113.7") {
		t.Fatal("forged address accepted")
	}
	_, err = edgegroupfront.ApplyActivationCAS(g.activationFile, edgegroupfront.ActivationCASRequest{GroupID: g.expected.GroupID, ExpectedGeneration: g.expected.Generation, ExpectedSlot: "a", TargetSlot: "b", Operation: edgegroupfront.ActivationOperationPromote, BundleGeneration: "bundle-2", WorkerSourceCommit: strings.Repeat("c", 40), WorkerImageDigest: "sha256:" + strings.Repeat("d", 64), Reason: "test ingress withdrawal"}, time.Now().UTC())
	mustNoErr(t, err)
	next := request("POST", "/after", bytes.NewReader(payload[:10]), 503)
	next.Body.Close()
	n, err := io.Copy(io.Discard, slow.Body)
	mustNoErr(t, err)
	if n != 32<<20 {
		t.Fatalf("Worker change truncated in-flight response: %d", n)
	}
	if err := g.refresh(ctx); err == nil || g.proof.Load() != nil {
		t.Fatal("stale Worker reacquired admission")
	}
}
