package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (fn roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestObserveBindsBothRequestsToVerifiedProtocolAndFreshAuthority(t *testing.T) {
	for _, mode := range []string{"ok", "nonce", "node", "group", "expired", "alpn", "chain", "redirect", "ambiguous", "oversize"} {
		t.Run(mode, func(t *testing.T) {
			count := 0
			rt := roundTrip(func(req *http.Request) (*http.Response, error) {
				count++
				if req.Host != "probe.example.org" || req.Header.Get("Cache-Control") != "no-cache" {
					t.Fatal("wrong probe authority or cache policy")
				}
				res := &http.Response{Header: make(http.Header), ProtoMajor: 3, StatusCode: 200,
					TLS:  &tls.ConnectionState{NegotiatedProtocol: "h3", VerifiedChains: [][]*x509.Certificate{{{}}}},
					Body: io.NopCloser(strings.NewReader("alive"))}
				if count == 1 {
					nonce := req.Header.Get("X-Fugue-Route-Probe-Nonce")
					if req.Method != "HEAD" || req.URL.Path != "/" || len(nonce) != 32 {
						t.Fatal("expected fresh route proof first")
					}
					res.StatusCode = 204
					h := res.Header
					h.Set("X-Fugue-Route-Probe-Nonce", nonce)
					h.Set("X-Fugue-Route-Proof", "proof")
					h.Set("X-Fugue-Route-Edge-Id", "node")
					h.Set("X-Fugue-Route-Edge-Group", "group")
					h.Set("X-Fugue-Route-Valid-Until", time.Now().Add(time.Minute).Format(time.RFC3339))
					switch mode {
					case "nonce":
						h.Set("X-Fugue-Route-Probe-Nonce", "stale")
					case "node":
						h.Set("X-Fugue-Route-Edge-Id", "peer")
					case "group":
						h.Set("X-Fugue-Route-Edge-Group", "peer")
					case "expired":
						h.Set("X-Fugue-Route-Valid-Until", time.Now().Add(-time.Minute).Format(time.RFC3339))
					}
				} else {
					if count != 2 || req.Method != "GET" || req.URL.Path != "/healthz" || req.Header.Get("X-Fugue-Route-Probe") != "" {
						t.Fatal("expected one ordinary GET after route proof")
					}
					switch mode {
					case "alpn":
						res.TLS.NegotiatedProtocol = "h2"
					case "chain":
						res.TLS.VerifiedChains = nil
					case "redirect":
						res.StatusCode = 302
					case "ambiguous":
						res.Header.Add("Alt-Svc", "one")
						res.Header.Add("Alt-Svc", "two")
					case "oversize":
						res.Body = io.NopCloser(strings.NewReader(strings.Repeat("X", 65537)))
					}
				}
				return res, nil
			})
			got, err := observe(context.Background(), rt, "h3", "probe.example.org", "/healthz", "node", "group")
			if mode == "ok" {
				if err != nil || count != 2 || len(got.Body) != 64 || got.Proof != "proof" {
					t.Fatalf("missing serving proof: %+v %v", got, err)
				}
			} else if err == nil {
				t.Fatal("invalid witness accepted")
			}
		})
	}
}

func TestProbeRejectsUnscopedNetworkTargets(t *testing.T) {
	for _, ip := range []string{"localhost", "192.168.0.1", "127.0.0.1", "0.0.0.0", "::1"} {
		if err := run([]string{ip, "probe.example.org", "/healthz", "node", "group", "h3"}); err == nil {
			t.Errorf("accepted %q", ip)
		}
	}
}
