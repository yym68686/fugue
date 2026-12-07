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
	"sync/atomic"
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
	for _, mode := range []string{"good", "startup refused", "identity denied", "untrusted TLS", "publication changed", "activation changed", "authenticated advance", "continuing advances", "replayed publication", "different recovery epoch", "wrong digest"} {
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
			var bundles [5]model.EdgeRouteBundle
			var wires [5][]byte
			var etags [5]string
			for i := range bundles {
				seq, epoch := uint64(5+i), uint64(2)
				if i > 0 && mode == "different recovery epoch" {
					epoch = 3
				}
				if i > 0 && mode == "replayed publication" {
					seq = 4
				}
				b := signedEdgeControlTestBundle(group, "current", seq, epoch, keyID, key)
				b.Routes[0].Hostname = host
				if i > 0 {
					// A changed Caddy projection must also be reapplied; merely
					// changing the signed sequence leaves the Caddy config intact.
					other := b.Routes[0]
					other.Hostname = fmt.Sprintf("successor-%d.example.test", i)
					b.Routes = append(b.Routes, other)
				}
				b = bundleauth.SignEdgeRouteBundleWithKeyring(b, bundleauth.NewKeyring(string(key), keyID, "", "", nil), 30*time.Minute)
				wire, err := json.Marshal(b)
				if err != nil {
					t.Fatal(err)
				}
				bundles[i], wires[i], etags[i] = b, wire, strconv.Quote(fmt.Sprintf("sha256:%x", sha256.Sum256(wire)))
			}
			sequence := 0
			authority := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "GET" || r.URL.Path != edgeControlBundlePath {
					t.Error("not a read of current")
				}
				if (mode == "continuing advances" || sequence == 0 && (mode == "authenticated advance" || mode == "replayed publication" || mode == "different recovery epoch" || mode == "wrong digest")) && r.Header.Get("If-None-Match") == etags[sequence] {
					sequence++
				}
				w.Header().Set("ETag", etags[sequence])
				w.Header().Set(edgeControlGroupHeader, group)
				w.Header().Set(edgeControlGenerationHeader, "current")
				w.Header().Set(edgeControlPublicationHeader, strconv.Itoa(5+sequence))
				w.Header().Set(edgeControlRecoveryEpochHeader, "2")
				if sequence > 0 && mode == "replayed publication" {
					w.Header().Set(edgeControlPublicationHeader, "4")
				}
				if sequence > 0 && mode == "different recovery epoch" {
					w.Header().Set(edgeControlRecoveryEpochHeader, "3")
				}
				if sequence > 0 && mode == "wrong digest" {
					w.Header().Set("ETag", etags[0])
				}
				if r.Header.Get("If-None-Match") == etags[sequence] {
					if mode == "publication changed" {
						w.Header().Set(edgeControlPublicationHeader, "6")
					}
					if mode == "activation changed" {
						_, err := edgegroupfront.ApplyActivationCAS(path, edgegroupfront.ActivationCASRequest{GroupID: group, ExpectedGeneration: 1, ExpectedSlot: "b", TargetSlot: "a", BundleGeneration: bundles[0].Version, WorkerSourceCommit: source, WorkerImageDigest: strings.Split(image, "@")[1], Operation: edgegroupfront.ActivationOperationPromote, Reason: "local fixture activation"}, time.Now().UTC())
						if err != nil {
							t.Error(err)
						}
					}
					w.WriteHeader(304)
					return
				}
				_, _ = w.Write(wires[sequence])
			}))
			defer authority.Close()
			var localApplies atomic.Int32
			admin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != "POST" || r.URL.Path != "/load" {
					t.Error("unexpected local Caddy request")
				}
				localApplies.Add(1)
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
			if mode == "good" || mode == "startup refused" || mode == "authenticated advance" {
				want := 0
				if mode == "authenticated advance" {
					want = 1
				}
				if err != nil || out == nil || out.Bundle != bundles[want].Version || localApplies.Load() != int32(want+1) || out.TLS[host] != fmt.Sprintf("%x", sha256.Sum256(tlsServer.Certificate().Raw)) {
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
			if mode == "continuing advances" && (calls != 5 || localApplies.Load() != 4) {
				t.Fatal("continuous advances did not stop at the bounded budget", calls, localApplies.Load())
			}
			if (mode == "replayed publication" || mode == "publication changed" || mode == "different recovery epoch" || mode == "wrong digest") && (calls != 2 || localApplies.Load() != 1) {
				t.Fatal("invalid successor was retried or applied", calls, localApplies.Load())
			}
		})
	}
}
