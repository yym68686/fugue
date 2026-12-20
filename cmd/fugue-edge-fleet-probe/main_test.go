package main

import (
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

type roundTrip func(*http.Request) (*http.Response, error)

func (fn roundTrip) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

func TestProbeDeadlineIsDistinctFromRejectedEvidence(t *testing.T) {
	rt := roundTrip(func(*http.Request) (*http.Response, error) {
		return nil, context.DeadlineExceeded
	})
	_, err := observe(context.Background(), rt, "h2", "probe.example.org", "/healthz", "node", "group", nil)
	if failureCode(err) != 75 || !strings.Contains(err.Error(), "h2 HEAD") {
		t.Fatalf("missing deadline signal and probe stage: %v", err)
	}
	for _, failure := range []error{context.Canceled, io.ErrUnexpectedEOF, fmt.Errorf("%s", err)} {
		if failureCode(failure) != 1 {
			t.Fatalf("non-deadline failure marked temporary: %v", failure)
		}
	}
}

func TestObserveBindsBothRequestsToVerifiedProtocolAndFreshAuthority(t *testing.T) {
	for _, mode := range []string{"ok", "nonce", "node", "group", "expired", "alpn", "chain", "redirect", "ambiguous", "oversize", "host", "tcp-host", "missing", "previous", "duplicate", "replay"} {
		t.Run(mode, func(t *testing.T) {
			count := 0
			protocol := "h3"
			if mode == "tcp-host" {
				protocol = "h2"
			}
			var expected *launch
			switch mode {
			case "host", "tcp-host", "missing", "previous", "duplicate", "replay":
				expected = &launch{"instance", "revision", "active"}
			}
			rt := roundTrip(func(req *http.Request) (*http.Response, error) {
				count++
				if req.Host != "probe.example.org" || req.Header.Get("Cache-Control") != "no-cache" {
					t.Fatal("wrong probe authority or cache policy")
				}
				res := &http.Response{Header: make(http.Header), ProtoMajor: int(protocol[1] - '0'), StatusCode: 200,
					TLS:  &tls.ConnectionState{NegotiatedProtocol: protocol, VerifiedChains: [][]*x509.Certificate{{{}}}},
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
					if expected != nil && mode != "missing" {
						id := "active"
						if mode == "previous" {
							id = "previous"
						}
						challenge := nonce
						if mode == "replay" {
							challenge = "old"
						}
						raw := "fugue.edge-listener/v1\nnode\ngroup\ninstance\nrevision\n" + id + "\n" + challenge
						value := fmt.Sprintf("%x", sha256.Sum256([]byte(raw)))
						h.Set("X-Fugue-Route-Listener", value)
						if mode == "duplicate" {
							h.Add("X-Fugue-Route-Listener", value)
						}
					}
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
			got, err := observe(context.Background(), rt, protocol, "probe.example.org", "/healthz", "node", "group", expected)
			if mode == "ok" || mode == "host" || mode == "tcp-host" {
				if expected != nil && len(got.Listener) != 64 {
					t.Fatal("missing process proof")
				}
				if err != nil || count != 2 || len(got.Body) != 64 || got.Proof != "proof" {
					t.Fatalf("missing serving proof: %+v %v", got, err)
				}
			} else if err == nil {
				t.Fatal("invalid witness accepted")
			} else if expected != nil && count != 1 {
				t.Fatal("application request sent to an unverified listener")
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
