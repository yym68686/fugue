package routeprobe

import (
	"context"
	"crypto/sha256"
	"crypto/x509"
	"fmt"
	"fugue/internal/testkit"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"sync/atomic"
	"testing"
)

func TestHeldTLSNeverReconnects(t *testing.T) {
	var connections atomic.Int32
	var forceClose atomic.Bool
	body := "exact canary"
	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Fugue-Health-Probe") != "1" || r.Header.Get("X-Fugue-Health-Probe-Source") != "release-guardian" {
			t.Error("held canary GET could be counted as a business request")
		}
		if forceClose.Load() {
			w.Header().Set("Connection", "close")
		}
		io.WriteString(w, body)
	}))
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			connections.Add(1)
		}
	}
	srv.StartTLS()
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	address := netip.MustParseAddrPort(srv.Listener.Addr().String())
	conn := testkit.Must(OpenHeldTLS(context.Background(), address, address.Addr().String(), roots))(t)
	defer conn.Close()
	source := conn.Source()
	digest := fmt.Sprintf("sha256:%x", sha256.Sum256([]byte(body)))
	for i := 0; i < 3; i++ {
		testkit.NoErr(t, conn.Serving(context.Background(), "/", digest))
	}
	testkit.Require(t, !(conn.Source() != source || connections.Load() != 1), "three requests did not retain exactly one TLS connection")
	forceClose.Store(true)
	for i := 0; i < 2; i++ {
		testkit.Require(t, conn.Serving(context.Background(), "/", digest) != nil, "closed connection was accepted as a retained session")
	}
	testkit.Require(t, connections.Load() == 1, "replacement TCP socket was opened")
}

func TestHeldTLSRequiresTrustedCertificateAndExactBody(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "unexpected") }))
	defer srv.Close()
	addr := netip.MustParseAddrPort(srv.Listener.Addr().String())
	roots := x509.NewCertPool()
	if conn, err := OpenHeldTLS(context.Background(), addr, addr.Addr().String(), roots); err == nil {
		conn.Close()
		t.Fatal("untrusted server accepted")
	}
	roots.AddCert(srv.Certificate())
	if conn, err := OpenHeldTLS(context.Background(), addr, "wrong.example", roots); err == nil {
		conn.Close()
		t.Fatal("wrong SNI accepted")
	}
	conn := testkit.Must(OpenHeldTLS(context.Background(), addr, addr.Addr().String(), roots))(t)
	defer conn.Close()
	testkit.Require(t, conn.Serving(context.Background(), "/", fmt.Sprintf("sha256:%x", sha256.Sum256([]byte("expected")))) != nil, "incorrect body accepted")
	testkit.WantErr(t, testkit.Err(conn.ActiveProof(context.Background(), "/", "node", "group")), "ordinary HTTP success accepted as active route evidence")
}
