package edge

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"fugue/internal/bundleauth"
	"fugue/internal/config"
	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
)

func TestPrivatePrewarmChecksExactOriginWithoutBusinessDispatch(t *testing.T) {
	for _, mode := range []string{"good", "expired", "missing", "foreign", "wrong release", "unreachable", "foreign group", "zero weight", "shadow"} {
		t.Run(mode, func(t *testing.T) {
			now := time.Now().UTC()
			route := vipTestRoute("192.0.2.21", 8080, now)
			route.EdgeGroupID = "edge-group-fixture"
			route.PathPrefix = "/v1"
			route.RoutePolicy = model.EdgeRoutePolicyEnabled
			cfg := vipTestConfig()
			switch mode {
			case "expired":
				route.Upstreams[0].OriginBinding.IssuedAt = now.Add(-5 * time.Minute)
				route.Upstreams[0].OriginBinding.ValidUntil = now.Add(-time.Minute)
			case "missing":
				route.Upstreams[0].OriginBinding = nil
			case "foreign":
				route.Upstreams[0].OriginBinding.ClusterID = "another-cluster"
			case "wrong release":
				route.Upstreams[0].OriginBinding.ReleaseID = "another-release"
			case "foreign group":
				route.EdgeGroupID = "another-group"
			case "zero weight":
				route.Upstreams[0].Weight = 0
			case "shadow":
				cfg.OriginBindingMode, cfg.OriginDirectTargets = edgeOriginBindingShadow, ""
			}
			s := NewServiceWithRouteBundleSource(config.EdgeConfig{EdgeGroupID: "edge-group-fixture"}, cfg, nil)
			before := edgeOriginDirectDials.Load()
			dials := 0
			dial := func(ctx context.Context, network, target string) (net.Conn, error) {
				dials++
				if network != "tcp" || target != "192.0.2.21:8080" {
					t.Fatalf("unexpected origin dial: %s %s", network, target)
				}
				if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > 2*time.Second {
					t.Fatal("unbounded origin dial")
				}
				if mode == "unreachable" {
					return nil, errors.New("unreachable")
				}
				conn, peer := net.Pipe()
				t.Cleanup(func() {
					_ = peer.SetReadDeadline(time.Now().Add(50 * time.Millisecond))
					var b [1]byte
					if n, err := peer.Read(b[:]); n != 0 || err == nil {
						t.Fatal("private prewarm socket wrote application bytes")
					}
					_ = peer.Close()
				})
				return conn, nil
			}
			result, err := s.prewarmOriginTCP(t.Context(), model.EdgeRouteBundle{Routes: []model.EdgeRouteBinding{route, route}}, dial)
			switch mode {
			case "good":
				if len(result) != 1 || dials != 1 || err != nil {
					t.Fatal(result, dials, err)
				}
			case "shadow":
				if len(result) != 0 || dials != 0 || err != nil {
					t.Fatal(result, dials, err)
				}
			default:
				want := 0
				if mode == "unreachable" {
					want = 1
				}
				if len(result) != 0 || dials != want || err == nil {
					t.Fatal(result, dials, err)
				}
			}
			if len(s.originDispatches) != 0 || edgeOriginDirectDials.Load() != before {
				t.Fatal("a TCP prewarm was recorded as business traffic")
			}
		})
	}
}

func TestPrivatePrewarmTLSAndEndFences(t *testing.T) {
	for _, mode := range []string{"good", "startup refused", "identity denied", "untrusted TLS", "publication changed", "activation changed"} {
		t.Run(mode, func(t *testing.T) {
			group, node, source := "edge-group-fixture", "node-test", strings.Repeat("d", 40)
			image := "registry.example.test/worker@sha256:" + strings.Repeat("e", 64)
			path := writeInventoryActivationFixtureWithBundle(t, time.Now().UTC(), group, "b", strings.Repeat("a", 40), "current.p5.r2")
			raw, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			pin := fmt.Sprintf("%s@sha256:%x", node, sha256.Sum256(raw))
			dir := t.TempDir()
			token, keyfile := filepath.Join(dir, "token"), filepath.Join(dir, "keys")
			if err := os.WriteFile(token, []byte(strings.Repeat("r", 40)), 0600); err != nil {
				t.Fatal(err)
			}
			keyID, key := "verify-fixture", []byte(strings.Repeat("k", 32))
			writeEdgeVerifierKeyring(t, keyfile, group, keyID, key)
			tlsServer := httptest.NewTLSServer(http.NotFoundHandler())
			defer tlsServer.Close()
			host := tlsServer.Certificate().DNSNames[0]
			b := signedEdgeControlTestBundle(group, "current", 5, 2, keyID, key)
			b.Routes[0].Hostname = host
			b = bundleauth.SignEdgeRouteBundleWithKeyring(b, bundleauth.NewKeyring(string(key), keyID, "", "", nil), 30*time.Minute)
			wire, err := json.Marshal(b)
			if err != nil {
				t.Fatal(err)
			}
			etag := strconv.Quote(fmt.Sprintf("sha256:%x", sha256.Sum256(wire)))
			authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != edgeControlBundlePath {
					t.Error("not a read of current")
				}
				w.Header().Set("ETag", etag)
				w.Header().Set(edgeControlGroupHeader, group)
				w.Header().Set(edgeControlGenerationHeader, "current")
				w.Header().Set(edgeControlPublicationHeader, "5")
				w.Header().Set(edgeControlRecoveryEpochHeader, "2")
				if r.Header.Get("If-None-Match") == etag {
					if mode == "publication changed" {
						w.Header().Set(edgeControlPublicationHeader, "6")
					}
					if mode == "activation changed" {
						_, err := edgegroupfront.ApplyActivationCAS(path, edgegroupfront.ActivationCASRequest{GroupID: group, ExpectedGeneration: 1, ExpectedSlot: "b", TargetSlot: "a", BundleGeneration: b.Version, WorkerSourceCommit: source, WorkerImageDigest: strings.Split(image, "@")[1], Operation: edgegroupfront.ActivationOperationPromote, Reason: "local fixture activation"}, time.Now().UTC())
						if err != nil {
							t.Error(err)
						}
					}
					w.WriteHeader(304)
					return
				}
				_, _ = w.Write(wire)
			}))
			defer authority.Close()
			admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != "/load" {
					t.Error("unexpected local Caddy request")
				}
			}))
			defer admin.Close()
			s := NewServiceWithRouteBundleSource(config.EdgeConfig{EdgeID: node, EdgeGroupID: group, EdgeInstanceUID: "pod-test", EdgeSlot: "a", EdgeReleaseEpoch: source, CaddyEnabled: true, CaddyAdminURL: admin.URL, CaddyListenAddr: tlsServer.Listener.Addr().String(), CaddyProxyListenAddr: "127.0.0.1:38081", CaddyTLSMode: caddyTLSModeSharedOnly, CaddyDataDir: dir, CaddySharedTLSEnabled: true}, RouteBundleSourceConfig{URL: authority.URL + edgeControlBundlePath, CandidateURL: authority.URL + edgeControlCandidateBundlePath, TokenFile: token, VerifierKeyringFile: keyfile, ReporterImageRef: &image, ActivationStateFile: path, PrewarmPredecessor: &pin}, nil)
			s.caddyImportedTLSRoots = x509.NewCertPool()
			calls := 0
			tr := s.RouteBundleHTTPClient.Transport
			s.RouteBundleHTTPClient.Transport = inventoryRoundTripFunc(func(r *http.Request) (*http.Response, error) {
				calls++
				if calls == 1 && mode == "startup refused" {
					return nil, &net.OpError{Op: "dial", Net: "tcp", Err: syscall.ECONNREFUSED}
				}
				if mode == "identity denied" {
					return inventoryJSONResponse(http.StatusForbidden, map[string]string{"error": "not authorized"}), nil
				}
				return tr.RoundTrip(r)
			})
			if mode != "untrusted TLS" {
				s.caddyImportedTLSRoots.AddCert(tlsServer.Certificate())
			}
			out, err := s.CheckPrivatePrewarm(t.Context(), []string{host})
			if mode == "good" || mode == "startup refused" {
				if err != nil || out == nil || out.TLS[host] != fmt.Sprintf("%x", sha256.Sum256(tlsServer.Certificate().Raw)) {
					t.Fatal(out, err)
				}
				return
			}
			if mode == "identity denied" && calls != 1 {
				t.Fatal("retried a rejected identity", calls)
			}
			if err == nil || out != nil {
				t.Fatal("unsafe private result", out, err)
			}
		})
	}
}
