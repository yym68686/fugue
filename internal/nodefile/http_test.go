package nodefile

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestFileHTTPRequiresVerifiedExactPeerAndTypedEnvelope(t *testing.T) {
	const peer = "files-api.fixture.invalid"
	_, request, d := dispatchFixture(Read)
	var called int
	d.Executor = executeFunc(func(context.Context, Binding) ([]byte, error) {
		called++
		return []byte("authorized"), nil
	})
	handler := fileHandler(peer, d, make(chan struct{}, 1))
	payload, err := json.Marshal(FileEnvelope{Grant: []byte("fixture credential"), Request: request})
	if err != nil {
		t.Fatal(err)
	}
	verified := func(san string) *tls.ConnectionState {
		cert := &x509.Certificate{DNSNames: []string{san}}
		return &tls.ConnectionState{Version: tls.VersionTLS13, PeerCertificates: []*x509.Certificate{cert},
			VerifiedChains: [][]*x509.Certificate{{cert}}}
	}
	for _, tc := range []struct {
		name, method, path string
		body               []byte
		tls                *tls.ConnectionState
		want               int
	}{
		{"no TLS", "POST", FileRoute, payload, nil, 403},
		{"wrong peer", "POST", FileRoute, payload, verified("other.fixture.invalid"), 403},
		{"wildcard", "POST", FileRoute, payload, verified("*.fixture.invalid"), 403},
		{"unverified", "POST", FileRoute, payload, &tls.ConnectionState{Version: tls.VersionTLS13}, 403},
		{"unexpected route", "POST", FileRoute + "?op=read", payload, verified(peer), 404},
		{"unexpected method", "GET", FileRoute, payload, verified(peer), 405},
		{"unknown fields", "POST", FileRoute, []byte(`{"grant":"Z3JhbnQ=","command":"unsupported"}`), verified(peer), 400},
		{"trailing payload", "POST", FileRoute, append(bytes.Clone(payload), []byte("{}")...), verified(peer), 400},
		{"over limit", "POST", FileRoute, append(bytes.Clone(payload), []byte(strings.Repeat(" ", maxEnvelopeBytes))...), verified(peer), 400},
		{"authorized", "POST", FileRoute, payload, verified(peer), 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(tc.method, tc.path, bytes.NewReader(tc.body))
			r.Header.Set("Content-Type", "application/json")
			r.TLS = tc.tls
			w := httptest.NewRecorder()
			handler.ServeHTTP(w, r)
			if w.Code != tc.want || w.Header().Get("Cache-Control") != "no-store" {
				t.Fatalf("got %d, want %d", w.Code, tc.want)
			}
			if tc.want == 200 && w.Body.String() != "authorized" {
				t.Fatal("verified bytes missing")
			}
		})
	}
	if called != 1 {
		t.Fatalf("admitted %d requests instead of one", called)
	}
}

func TestFileHTTPNeverPresentsUnknownMutationAsSuccessfulOrRetryable(t *testing.T) {
	const peer = "files-api.fixture.invalid"
	_, request, d := dispatchFixture(Remove)
	claimed := false
	calls := 0
	d.Claims = claimFunc(func(context.Context, Binding) (bool, error) {
		first := !claimed
		claimed = true
		return first, nil
	})
	d.Executor = executeFunc(func(context.Context, Binding) ([]byte, error) {
		calls++
		return []byte("partial"), io.ErrUnexpectedEOF
	})
	cfg := &tls.Config{ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: x509.NewCertPool()}
	server, err := FileHTTPServer(cfg, peer, d, 1)
	if err != nil || server.TLSConfig.MinVersion != tls.VersionTLS13 || !server.TLSConfig.SessionTicketsDisabled {
		t.Fatal("missing hardened mTLS configuration", err)
	}
	payload, err := json.Marshal(FileEnvelope{Grant: []byte("fixture credential"), Request: request})
	if err != nil {
		t.Fatal(err)
	}
	cert := &x509.Certificate{DNSNames: []string{peer}}
	for range 2 {
		r := httptest.NewRequest(http.MethodPost, FileRoute, bytes.NewReader(payload))
		r.Header.Set("Content-Type", "application/json")
		r.TLS = &tls.ConnectionState{Version: tls.VersionTLS13, PeerCertificates: []*x509.Certificate{cert},
			VerifiedChains: [][]*x509.Certificate{{cert}}}
		w := httptest.NewRecorder()
		server.Handler.ServeHTTP(w, r)
		if w.Code != http.StatusConflict || strings.Contains(w.Body.String(), "partial") {
			t.Fatal("unknown result was not fenced")
		}
	}
	if calls != 1 {
		t.Fatalf("mutation dispatched %d times", calls)
	}
}

func TestFileEnvelopePreservesEmptyWriteAndAbsentPayload(t *testing.T) {
	for _, data := range [][]byte{nil, {}, {0, 1, 2}} {
		raw, err := json.Marshal(FileEnvelope{Data: data})
		if err != nil {
			t.Fatal(err)
		}
		var decoded FileEnvelope
		if err := json.Unmarshal(raw, &decoded); err != nil {
			t.Fatal(err)
		}
		if (data == nil) != (decoded.Data == nil) || !bytes.Equal(data, decoded.Data) {
			t.Fatalf("payload presence changed: %q", raw)
		}
	}
}
