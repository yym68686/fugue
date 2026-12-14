package routeprobe

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"fugue/internal/routeproof"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestProbeReusesAuthenticatedConnectionButNeverProofOrNonce(t *testing.T) {
	var connections, requests atomic.Int32
	nonces := make(chan string, 5)
	expires := time.Now().UTC().Add(time.Minute)
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		testkit.Check(t, !(r.Host != "example.com" || r.TLS.ServerName != "example.com" || r.Method != http.MethodHead), "lost HTTP/TLS target identity")
		nonce := r.Header.Get(routeproof.NonceHeader)
		nonces <- nonce
		if requests.Add(1) == 3 {
			nonce = "0123456789abcdef0123456789abcdef"
		}
		for k, v := range map[string]string{routeproof.NonceHeader: nonce, routeproof.DigestHeader: "sha256:" + strings.Repeat("a", 64), routeproof.VersionHeader: "actual", routeproof.ExpiryHeader: expires.Format(time.RFC3339Nano), routeproof.EdgeHeader: "edge-a", routeproof.GroupHeader: "cell-a", "Cache-Control": "no-store"} {
			w.Header().Set(k, v)
		}
		w.WriteHeader(204)
	}))
	server.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	server.StartTLS()
	defer server.Close()
	pool := &probeTransportPool{limit: 2}
	transport := pool.get("example.com", "8.8.8.8")
	defer transport.CloseIdleConnections()
	transport.TLSClientConfig.RootCAs = x509.NewCertPool()
	transport.TLSClientConfig.RootCAs.AddCert(server.Certificate())
	var peer *x509.Certificate
	transport.TLSClientConfig.VerifyConnection = func(state tls.ConnectionState) error {
		peer = state.VerifiedChains[0][0]
		return nil
	}
	transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
	}
	for i := 0; i < 2; i++ {
		proof, err := probeWithPool(context.Background(), "example.com", "/", "8.8.8.8", "", time.Second, pool)
		testkit.Require(t, !(err != nil || !proof.ValidUntil.Equal(expires) || proof.CheckedAt.IsZero()), "fresh nonce-bound proof failed", proof, err)
	}
	testkit.WantErr(t, testkit.Err(probeWithPool(context.Background(), "example.com", "/", "8.8.8.8", "", time.Second, pool)), "reused connection accepted a replayed nonce")
	// Model time crossing the certificate's validity window without closing
	// the authenticated connection. A warm connection cannot extend TLS trust.
	originalNotBefore, originalNotAfter := peer.NotBefore, peer.NotAfter
	defer func() { peer.NotBefore, peer.NotAfter = originalNotBefore, originalNotAfter }()
	peer.NotAfter = time.Now().Add(-time.Second)
	testkit.WantErr(t, testkit.Err(probeWithPool(context.Background(), "example.com", "/", "8.8.8.8", "", time.Second, pool)), "pooled connection outlived its certificate")
	peer.NotAfter = time.Now().Add(time.Hour)
	peer.NotBefore = time.Now().Add(time.Minute)
	testkit.WantErr(t, testkit.Err(probeWithPool(context.Background(), "example.com", "/", "8.8.8.8", "", time.Second, pool)), "pooled connection bypassed certificate not-before")
	testkit.Require(t, !(connections.Load() != 1 || requests.Load() != 5), "connection was not reused or request/proof was cached", connections.Load(), requests.Load())
	seen := map[string]bool{}
	for i := 0; i < 5; i++ {
		nonce := <-nonces
		testkit.Require(t, !(!routeproof.ValidNonce(nonce) || seen[nonce]), "nonce reused across observations")
		seen[nonce] = true
	}
}

func TestProbePoolIsBoundedAndSeparatesAddressAndTLSIdentity(t *testing.T) {
	pool := &probeTransportPool{limit: 2}
	first := pool.get("example.com", "8.8.8.8")
	testkit.Require(t, first == pool.get("example.com", "8.8.8.8"), "exact target not reused")
	second := pool.get("example.com", "9.9.9.9")
	third := pool.get("other.example.com", "9.9.9.9")
	testkit.Require(t, !(first == second || second == third || len(pool.entries) != 2 || pool.lru.Len() != 2), "pool mixed physical/TLS identities or exceeded bound")
	testkit.Require(t, first != pool.get("example.com", "8.8.8.8"), "evicted target remained retained")
	for _, transport := range []*http.Transport{first, second, third} {
		defer transport.CloseIdleConnections()
		testkit.Require(t, !(transport.Proxy != nil || transport.TLSClientConfig.InsecureSkipVerify || transport.TLSClientConfig.MinVersion < tls.VersionTLS12 || transport.IdleConnTimeout <= 0 || transport.MaxResponseHeaderBytes != 16<<10), "pool relaxed transport security or resource bounds")
	}
}

func TestFanoutObserverBoundsRetentionPerPhysicalTarget(t *testing.T) {
	p := &NewFanoutObserver().pool
	peer := p.get("stable.example", "8.8.8.8")
	for i := 0; i < 400; i++ {
		p.get(fmt.Sprintf("host-%d.example", i), "8.8.4.4")
	}
	testkit.Require(t, p.addresses["8.8.4.4"].Len() == 32, "one destination retained more than its DNS fanout budget")
	testkit.Require(t, len(p.entries) == 33, "unexpected number of transports across destinations")
	testkit.Require(t, p.get("stable.example", "8.8.8.8") == peer, "one destination evicted the other destination's connection")
	hot := p.get("host-368.example", "8.8.4.4")
	p.get("new.example", "8.8.4.4")
	testkit.Require(t, p.get("host-368.example", "8.8.4.4") == hot, "recently used transport was retired")
	testkit.Require(t, p.entries["host-369.example\x008.8.4.4"] == nil, "least recently used transport was retained")
	for _, limit := range []int{1, 2, 3} {
		small := &probeTransportPool{limit: limit, perAddress: 1}
		for i := 0; i < 50; i++ {
			small.get("first.example", fmt.Sprint(i))
			small.get("second.example", fmt.Sprint(i))
		}
		testkit.Require(t, !(len(small.addresses) != limit || len(small.entries) != limit || small.lru.Len() != limit), "per-address index leaked after eviction")
	}
}

func TestFanoutEvictionDoesNotCancelInFlightExchange(t *testing.T) {
	for _, h2 := range []bool{false, true} {
		t.Run(fmt.Sprint("h2-", h2), func(t *testing.T) {
			started, finish := make(chan struct{}), make(chan struct{})
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				close(started)
				<-finish
				_, _ = io.WriteString(w, "complete")
			}))
			server.EnableHTTP2 = h2
			server.StartTLS()
			defer server.Close()
			p := &probeTransportPool{limit: 8, perAddress: 1}
			tr := p.get("example.com", "8.8.8.8")
			tr.TLSClientConfig.RootCAs = x509.NewCertPool()
			tr.TLSClientConfig.RootCAs.AddCert(server.Certificate())
			tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
			}
			done := make(chan error, 1)
			go func() {
				client := &http.Client{Transport: tr, Timeout: 4 * time.Second}
				r, e := client.Get("https://example.com/")
				if e == nil {
					defer r.Body.Close()
					b, err := io.ReadAll(r.Body)
					e = err
					if e == nil && (string(b) != "complete" || (r.ProtoMajor == 2) != h2) {
						e = fmt.Errorf("incorrect response after eviction: HTTP/%d", r.ProtoMajor)
					}
				}
				done <- e
			}()
			select {
			case <-started:
			case e := <-done:
				close(finish)
				t.Fatal("request never reached selected backend", e)
			case <-time.After(4 * time.Second):
				close(finish)
				t.Fatal("request did not start")
			}
			p.get("other.example", "8.8.8.8")
			close(finish)
			if e := <-done; e != nil {
				t.Fatal(e)
			}
		})
	}
}

// A limit on map entries alone is not a socket bound. Exercise real reusable
// local connections and count them at the other end of the transport. Wire
// proof/TLS validation and in-flight HTTP/2 eviction have separate tests.
func TestFanoutObserverRetiresActualIdleSockets(t *testing.T) {
	for _, tc := range []struct {
		name string
		pool *probeTransportPool
		want int
	}{
		{"unpartitioned", &probeTransportPool{limit: 512}, 64},
		{"dns fanout", &NewFanoutObserver().pool, 32},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var opened, closed atomic.Int32
			server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(204) }))
			server.Config.ConnState = func(_ net.Conn, s http.ConnState) {
				if s == http.StateNew {
					opened.Add(1)
				}
				if s == http.StateClosed {
					closed.Add(1)
				}
			}
			server.Start()
			defer server.Close()
			p := tc.pool
			for i := 0; i < 64; i++ {
				host := fmt.Sprintf("name-%d.example", i)
				tr := p.get(host, "8.8.8.8")
				tr.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
					return (&net.Dialer{}).DialContext(ctx, network, server.Listener.Addr().String())
				}
				req := testkit.Must(http.NewRequest(http.MethodHead, "http://"+host+"/", nil))(t)
				resp := testkit.Must((&http.Client{Transport: tr, Timeout: 2 * time.Second}).Do(req))(t)
				resp.Body.Close()
				testkit.Require(t, resp.StatusCode == 204, resp.StatusCode)
			}
			until := time.Now().Add(2 * time.Second)
			for opened.Load()-closed.Load() != int32(tc.want) && time.Now().Before(until) {
				time.Sleep(5 * time.Millisecond)
			}
			testkit.Requiref(t, !(opened.Load() != 64 || opened.Load()-closed.Load() != int32(tc.want)), "requests=64, opened=%d, closed=%d, want %d retained", opened.Load(), closed.Load(), tc.want)
			t.Logf("64 independent names, 64 completed requests, retained sockets=%d", opened.Load()-closed.Load())
		})
	}
}

func TestProbePoolBoundsConnectionAffinityAcrossBackendHandoff(t *testing.T) {
	for _, http2 := range []bool{false, true} {
		name := "http1"
		if http2 {
			name = "http2"
		}
		t.Run(name, func(t *testing.T) {
			backend := func(version string) *httptest.Server {
				server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					testkit.Check(t, (r.ProtoMajor == 2) == http2, "fixture did not negotiate the requested HTTP version", r.Proto)
					for key, value := range map[string]string{routeproof.NonceHeader: r.Header.Get(routeproof.NonceHeader), routeproof.DigestHeader: "sha256:" + strings.Repeat("a", 64), routeproof.VersionHeader: version, routeproof.ExpiryHeader: time.Now().Add(time.Minute).UTC().Format(time.RFC3339Nano), routeproof.EdgeHeader: "edge-a", routeproof.GroupHeader: "cell-a", "Cache-Control": "no-store"} {
						w.Header().Set(key, value)
					}
					w.WriteHeader(http.StatusNoContent)
				}))
				server.EnableHTTP2 = http2
				server.StartTLS()
				t.Cleanup(server.Close)
				return server
			}
			old, current := backend("previous"), backend("current")
			var target atomic.Value
			target.Store(old.Listener.Addr().String())
			pool := &probeTransportPool{limit: 2}
			configured := map[*http.Transport]bool{}
			observe := func() Proof {
				transport := pool.get("example.com", "8.8.8.8")
				if !configured[transport] {
					configured[transport] = true
					t.Cleanup(transport.CloseIdleConnections)
					transport.TLSClientConfig.RootCAs = x509.NewCertPool()
					transport.TLSClientConfig.RootCAs.AddCert(old.Certificate())
					transport.TLSClientConfig.RootCAs.AddCert(current.Certificate())
					// An L4 front chooses the backend when a connection is created,
					// not for each request carried by that connection.
					transport.DialContext = func(ctx context.Context, network, _ string) (net.Conn, error) {
						return (&net.Dialer{}).DialContext(ctx, network, target.Load().(string))
					}
				}
				proof := testkit.Must(probeWithPool(context.Background(), "example.com", "/", "8.8.8.8", "", time.Second, pool))(t)
				return proof
			}
			if proof := observe(); proof.Version != "previous" {
				t.Fatal("initial backend was not observed", proof)
			}
			target.Store(current.Listener.Addr().String())
			if proof := observe(); proof.Version != "previous" {
				t.Fatal("fixture did not preserve connection-level affinity", proof)
			}
			// Advance only the pool entry's age. No sleeps, clock changes, or
			// changes to the proof/TLS validity or nonce requirements.
			pool.mu.Lock()
			entry := pool.entries["example.com\x008.8.8.8"]
			aged := entry.Value.(probeTransportEntry)
			aged.createdAt = time.Now().Add(-probeTransportMaxAge - time.Second)
			entry.Value = aged
			pool.mu.Unlock()
			if proof := observe(); proof.Version != "current" {
				t.Fatal("continuously reused connection hid the backend handoff beyond its maximum age", proof)
			}
			testkit.Require(t, !(len(pool.entries) != 1 || pool.lru.Len() != 1), "rotation leaked pool entries")
		})
	}
}
