package edge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/http/httptrace"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

func TestEdgeHTTP3ExplicitTransport(t *testing.T) {
	cfg := recoveryConfig(t)
	cfg.CaddyEnabled = true
	cfg.CaddyListenAddr = ":18443"
	cfg.CaddyHTTP3ListenAddr = ":19443"
	cfg.CaddyTLSMode = caddyTLSModeSharedOnly
	cfg.CaddyProxyProtocolEnabled = true
	cfg.CaddyProxyProtocolTrustedCIDRs = []string{"127.0.0.1/32"}
	cfg.CaddyAdminURL = "http://127.0.0.1:2019"
	cfg.CaddyProxyListenAddr = "127.0.0.1:7833"
	s, _ := recoveryService(t, cfg, "http://127.0.0.1:1")
	b, _ := s.Bundle()
	before, err := s.caddyConfigSignature(b)
	mustNoErr(t, err)
	data, _, err := s.buildCaddyConfig(b)
	mustNoErr(t, err)
	var doc struct {
		Apps struct {
			HTTP struct {
				Servers map[string]struct {
					Protocols []string `json:"protocols"`
					Wrappers  []any    `json:"listener_wrappers"`
					Routes    []any    `json:"routes"`
				} `json:"servers"`
			} `json:"http"`
		} `json:"apps"`
	}
	mustNoErr(t, json.Unmarshal(data, &doc))
	quic, tcp := doc.Apps.HTTP.Servers["fugue_http3"], doc.Apps.HTTP.Servers["fugue_edge"]
	if fmt.Sprint(quic.Protocols) != "[h3]" || len(quic.Wrappers) != 0 || len(tcp.Wrappers) == 0 || fmt.Sprint(tcp.Protocols) != "[h1 h2]" || len(quic.Routes) != len(tcp.Routes) || bytes.Contains(data, []byte("Alt-Svc")) {
		t.Fatal("unverified listener advertised, lost routes or changed TCP semantics")
	}
	quicRoutes, err := json.Marshal(quic.Routes)
	mustNoErr(t, err)
	if bytes.Contains(quicRoutes, []byte(`"close":true`)) {
		t.Fatal("HTTP/3 proof rejection would send a prohibited Connection header")
	}
	s.Config.CaddyHTTP3AdvertisePort = "443"
	after, err := s.caddyConfigSignature(b)
	mustNoErr(t, err)
	if before == after {
		t.Fatal("announcement must trigger a configuration reload")
	}
	data, _, err = s.buildCaddyConfig(b)
	mustNoErr(t, err)
	if !bytes.Contains(data, []byte(`h3=\":443\"; ma=60`)) {
		t.Fatal("missing public Alt-Svc")
	}
	s.Config.CaddyHTTP3ListenAddr = ""
	s.Config.CaddyHTTP3ExternalIngress = true
	s.Config.CaddyHTTP3ReadyURL = "http://edge-health.system.svc:7834/readyz"
	s.Config.EdgeGroupID = "group-one"
	s.Config.EdgeID = "edge-one"
	s.Config.EdgeSlot = "a"
	s.Config.EdgeReleaseEpoch = strings.Repeat("a", 40)
	s.RouteBundleSource.ActivationStateFile = "/activation/activation.json"
	data, _, err = s.buildCaddyConfig(b)
	mustNoErr(t, err)
	if !bytes.Contains(data, []byte(`"match":{"headers":{"Alt-Svc":["h3=\":443\"; ma=60"]}}`)) {
		t.Fatal("external advertisement must require the exact Worker response")
	}
	beforeReady := data
	s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, validUntil: time.Now().Add(time.Minute)})
	data, _, err = s.buildCaddyConfig(b)
	mustNoErr(t, err)
	if !bytes.Equal(beforeReady, data) || bytes.Contains(data, []byte(`"fugue_http3"`)) {
		t.Fatal("external discovery must never be baked into a static Caddy configuration")
	}
	for _, bad := range []struct {
		addr, public, mode string
		external           bool
	}{
		{"", "443", caddyTLSModeInternal, false},
		{":19443", "0", caddyTLSModeInternal, false},
		{":19443", "443\r\n", caddyTLSModeInternal, false},
		{":19443", "65536", caddyTLSModeInternal, false},
		{":19443", "443", caddyTLSModeOff, false},
		{"bad:1", "", caddyTLSModeInternal, false},
		{"", "", caddyTLSModeInternal, true},
	} {
		s.Config.CaddyHTTP3ListenAddr, s.Config.CaddyHTTP3AdvertisePort, s.Config.CaddyTLSMode = bad.addr, bad.public, bad.mode
		s.Config.CaddyHTTP3ExternalIngress = bad.external
		s.Config.CaddyHTTP3ReadyURL = ""
		if bad.external {
			s.Config.CaddyHTTP3ReadyURL = "http://edge-health.system.svc:7834/readyz"
		}
		if _, _, err := s.buildCaddyConfig(b); err == nil {
			t.Fatalf("invalid HTTP/3 binding accepted: %+v", bad)
		}
	}
	s.Config.CaddyHTTP3ExternalIngress = true
	s.Config.CaddyHTTP3ReadyURL = ""
	s.Config.CaddyHTTP3AdvertisePort = "443"
	if _, _, err := s.buildCaddyConfig(b); err == nil {
		t.Fatal("external HTTP/3 advertisement accepted without a readiness endpoint")
	}
}

func TestEdgeHTTP3RejectsEarlyDataBeforeOrigin(t *testing.T) {
	var sent atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { sent.Add(1) }))
	defer origin.Close()
	cfg := recoveryConfig(t)
	cfg.CaddyEnabled = true
	s, _ := recoveryService(t, cfg, origin.URL)
	r, body := recoveryRequest([]byte(`{}`), "application/json", "application/json")
	r.RemoteAddr = "127.0.0.1:12345"
	r.Header.Set(edgeClientProtocolHeader, "HTTP/3.0")
	r.Header.Set("Early-Data", "1")
	w := httptest.NewRecorder()
	s.ProxyHandler().ServeHTTP(w, r)
	if w.Code != 425 || sent.Load() != 0 || body.n.Load() != 0 {
		t.Fatalf("status=%d sent=%d bytes=%d", w.Code, sent.Load(), body.n.Load())
	}
}

func TestEdgeHTTP3RealCaddy(t *testing.T) {
	bin := os.Getenv("FUGUE_TEST_CADDY_BINARY")
	if bin == "" {
		t.Skip("set FUGUE_TEST_CADDY_BINARY to the pinned Caddy executable")
	}
	const host = "app.example.test"
	ctx, cancel := context.WithTimeout(t.Context(), 40*time.Second)
	defer cancel()
	var hits atomic.Int32
	payload := bytes.Repeat([]byte("x"), 5<<20+123)
	want := sha256.Sum256(payload)
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get(edgeClientProtocolHeader) != "" {
			t.Error("private protocol header leaked to upstream")
		}
		if r.URL.Path == "/slow" {
			block := make([]byte, 32<<10)
			for range 1024 {
				if _, err := w.Write(block); err != nil {
					return
				}
			}
			return
		}
		if r.Method == http.MethodPost {
			hits.Add(1)
			h := sha256.New()
			n, err := io.Copy(h, r.Body)
			if err != nil || n != int64(len(payload)) || !bytes.Equal(h.Sum(nil), want[:]) {
				t.Errorf("body corruption bytes=%d err=%v", n, err)
			}
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer origin.Close()
	addr := func() string {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		mustNoErr(t, err)
		defer ln.Close()
		return ln.Addr().String()
	}
	udp, err := net.ListenPacket("udp4", "127.0.0.1:0")
	mustNoErr(t, err)
	quicAddr := udp.LocalAddr().String()
	_, port, err := net.SplitHostPort(quicAddr)
	mustNoErr(t, err)
	mustNoErr(t, udp.Close())
	dir := t.TempDir()
	cert, key := testCaddyTLSKeyPair(t, host)
	cfg := recoveryConfig(t)
	cfg.EdgeID, cfg.EdgeGroupID = "edge-one", "edge-group-default"
	cfg.RequestBodyBufferReserveBytes = 0
	cfg.CaddyStaticTLSCertFile = filepath.Join(dir, "cert.pem")
	cfg.CaddyStaticTLSKeyFile = filepath.Join(dir, "key.pem")
	mustNoErr(t, os.WriteFile(cfg.CaddyStaticTLSCertFile, []byte(cert), 0600))
	mustNoErr(t, os.WriteFile(cfg.CaddyStaticTLSKeyFile, []byte(key), 0600))
	cfg.CaddyEnabled = true
	cfg.CaddyAdminURL = "http://" + addr()
	cfg.CaddyTLSMode = caddyTLSModeSharedOnly
	cfg.CaddyListenAddr = addr()
	cfg.CaddyProxyProtocolEnabled = true
	cfg.CaddyProxyProtocolTrustedCIDRs = []string{"127.0.0.1/32"}
	cfg.CaddyHTTP3ListenAddr = quicAddr
	cfg.CaddyHTTP3AdvertisePort = port
	s, logs := recoveryService(t, cfg, origin.URL)
	proxy := httptest.NewServer(s.ProxyHandler())
	defer proxy.Close()
	s.Config.CaddyProxyListenAddr = proxy.Listener.Addr().String()
	b, _ := s.Bundle()
	data, _, err := s.buildCaddyConfig(b)
	mustNoErr(t, err)
	file := filepath.Join(dir, "config.json")
	mustNoErr(t, os.WriteFile(file, data, 0600))
	cmd := exec.CommandContext(ctx, bin, "run", "--config", file)
	cmd.Env = append(os.Environ(), "XDG_DATA_HOME="+dir, "XDG_CONFIG_HOME="+dir, "HOME="+dir)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	mustNoErr(t, cmd.Start())
	defer func() {
		cancel()
		_ = cmd.Wait()
		if t.Failed() {
			t.Log(stderr.String())
		}
	}()
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM([]byte(cert)) {
		t.Fatal("invalid fixture certificate")
	}
	tlsCfg := &tls.Config{ServerName: host, RootCAs: roots}
	client := &http.Transport{TLSClientConfig: tlsCfg, ForceAttemptHTTP2: true, MaxConnsPerHost: 1}
	defer client.CloseIdleConnections()
	quic := &http3.Transport{TLSClientConfig: tlsCfg.Clone()}
	defer quic.Close()
	waitForTCP := func(target string) {
		t.Helper()
		for deadline := time.Now().Add(8 * time.Second); ; {
			conn, err := net.DialTimeout("tcp", target, 100*time.Millisecond)
			if err == nil {
				_ = conn.Close()
				break
			}
			if time.Now().After(deadline) {
				t.Fatalf("listener %s unavailable: %v", target, err)
			}
			time.Sleep(50 * time.Millisecond)
		}
	}
	waitForTCP(cfg.CaddyListenAddr)
	frontAddr := addr()
	frontLog := &recoveryLog{}
	front := edgegroupfront.NewService(edgegroupfront.Config{
		HTTPMode: edgegroupfront.HTTPModeDisabled, HTTPSListenAddr: frontAddr,
		ProxyProtocol: true, Slots: map[string]edgegroupfront.SlotTargets{
			"a": {HTTPSAddress: cfg.CaddyListenAddr}, "b": {HTTPSAddress: cfg.CaddyListenAddr},
		},
	}, log.New(frontLog, "", 0))
	frontCtx, stopFront := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- front.Run(frontCtx) }()
	defer func() {
		client.CloseIdleConnections()
		stopFront()
		if err := <-done; !errors.Is(err, context.Canceled) {
			t.Errorf("Front: %v", err)
		}
		if !strings.Contains(frontLog.String(), `"worker_tcp_info_available"`) || !strings.Contains(frontLog.String(), `"client_tcp_info_available"`) {
			t.Error("missing Front diagnostic evidence for the two TCP legs")
		}
	}()
	waitForTCP(frontAddr)
	t.Run("QUIC path change during response", func(t *testing.T) {
		exerciseHTTP3PathChange(t, ctx, tlsCfg, quicAddr, logs, "HTTP/3.0")
	})
	for _, tc := range []struct {
		addr      string
		transport http.RoundTripper
		proto     string
	}{{frontAddr, client, "HTTP/2.0"}, {quicAddr, quic, "HTTP/3.0"}} {
		var connection string
		request := func(method, path string, body io.Reader) *http.Response {
			r, err := http.NewRequestWithContext(ctx, method, "https://"+tc.addr+path, body)
			mustNoErr(t, err)
			r.Host = host
			r = r.WithContext(httptrace.WithClientTrace(r.Context(), &httptrace.ClientTrace{
				GotConn: func(info httptrace.GotConnInfo) {
					local := info.Conn.LocalAddr().String()
					// The QUIC client can bind a dual-stack wildcard. The
					// loopback destination determines its source address.
					if udp, ok := info.Conn.LocalAddr().(*net.UDPAddr); ok && udp.IP.IsUnspecified() {
						local = fmt.Sprintf("127.0.0.1:%d", udp.Port)
					}
					if method == "GET" {
						connection = local
					} else if !info.Reused || connection != local {
						t.Errorf("%s POST did not reuse connection", tc.proto)
					}
				},
			}))
			r.Header.Set(edgeClientProtocolHeader, "forged")
			r.Header.Set("Content-Type", "application/json")
			resp, err := tc.transport.RoundTrip(r)
			mustNoErr(t, err)
			if resp.StatusCode != 200 || resp.Proto != tc.proto {
				resp.Body.Close()
				t.Fatalf("%s status=%d proto=%s", tc.proto, resp.StatusCode, resp.Proto)
			}
			return resp
		}
		slow := request("GET", "/slow", nil)
		if tc.proto == "HTTP/2.0" && strings.Join(slow.Header.Values("Alt-Svc"), ",") != `h3=":`+port+`"; ma=60` {
			t.Fatalf("unexpected discovery: %v", slow.Header.Values("Alt-Svc"))
		}
		start := time.Now()
		resp := request("POST", "/v1/tasks", bytes.NewReader(payload))
		got, err := io.ReadAll(resp.Body)
		mustNoErr(t, err)
		mustNoErr(t, resp.Body.Close())
		if string(got) != "ok" {
			t.Fatal("wrong origin response")
		}
		if !strings.Contains(logs.String(), "protocol="+tc.proto+" method=POST") {
			t.Fatalf("missing %s protocol evidence", tc.proto)
		}
		if connection == "" || !strings.Contains(logs.String(), "client_remote_addr="+connection+" protocol="+tc.proto+" method=POST") {
			t.Fatalf("%s client endpoint %q lost before Worker", tc.proto, connection)
		}
		t.Logf("%s POST bytes=%d elapsed=%s concurrent unread response=32MiB", tc.proto, len(payload), time.Since(start))
		if tc.proto == "HTTP/3.0" {
			// Withdraw discovery while a QUIC response is in flight. A new
			// TCP client must see the withdrawal without truncating the stream.
			next := s.Config
			next.CaddyHTTP3AdvertisePort = ""
			reload := &Service{Config: next, HTTPClient: s.HTTPClient}
			_, err := reload.applyCaddyConfigOnly(ctx, b)
			mustNoErr(t, err)
			fresh := client.Clone()
			defer fresh.CloseIdleConnections()
			r, err := http.NewRequestWithContext(ctx, http.MethodGet, "https://"+frontAddr+"/", nil)
			mustNoErr(t, err)
			r.Host = host
			after, err := fresh.RoundTrip(r)
			mustNoErr(t, err)
			_ = after.Body.Close()
			if after.StatusCode != http.StatusOK || after.ProtoMajor != 2 || len(after.Header.Values("Alt-Svc")) > 0 {
				t.Fatalf("discovery withdrawal failed: status=%d proto=%s alt-svc=%q", after.StatusCode, after.Proto, after.Header.Values("Alt-Svc"))
			}
			n, err := io.Copy(io.Discard, slow.Body)
			if err != nil || n != 32<<20 {
				t.Fatalf("QUIC response truncated across Caddy reload: bytes=%d err=%v", n, err)
			}
		}
		_ = slow.Body.Close()
	}
	probe, err := checkLoopbackHTTP3(ctx, cfg, host, roots)
	mustNoErr(t, err)
	if probe.Protocol != "HTTP/3.0" || probe.ALPN != "h3" || probe.RouteProbeStatus != http.StatusServiceUnavailable {
		t.Fatalf("private transport check confused with a serving proof: %+v", probe)
	}
	if _, err := checkLoopbackHTTP3(ctx, cfg, "wrong.example.test", roots); err == nil {
		t.Fatal("untrusted name accepted")
	}
	t.Run("independent ingress", func(t *testing.T) {
		g := ingressFixture(t, host, cert, key)
		g.target = cfg.CaddyListenAddr
		if err := g.refresh(ctx); err == nil {
			t.Fatal("private listener without route proof admitted")
		}
		b.ValidUntil = time.Now().Add(time.Hour)
		s.recordSyncSuccess(b, "verified", time.Now(), false)
		exerciseIngress(t, ctx, g, logs, payload)
	})
	t.Run("external discovery through the TCP proxy", func(t *testing.T) {
		// Even an origin that returns the exact public value cannot announce
		// on behalf of an unready listener.
		const announcement = `h3=":443"; ma=60`
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Alt-Svc", announcement)
			if r.URL.Path == "/missing" {
				w.WriteHeader(http.StatusNotFound)
			}
			_, _ = io.WriteString(w, "body")
		}))
		defer upstream.Close()
		next := cfg
		next.CaddyHTTP3ExternalIngress = true
		next.CaddyHTTP3AdvertisePort = "443"
		next.CaddyHTTP3ReadyURL = "http://edge-health.system.svc:7834/readyz"
		next.EdgeID, next.EdgeGroupID, next.EdgeSlot = "edge-one", "edge-group-default", "b"
		next.EdgeReleaseEpoch = strings.Repeat("b", 40)
		worker, _ := recoveryService(t, next, upstream.URL)
		worker.RouteBundleSource.ActivationStateFile = filepath.Join(dir, "activation.json")
		backend := httptest.NewServer(worker.ProxyHandler())
		defer backend.Close()
		worker.Config.CaddyProxyListenAddr = backend.Listener.Addr().String()
		bundle, _ := worker.Bundle()
		bundle.ValidUntil = time.Now().Add(time.Hour)
		worker.recordSyncSuccess(bundle, "fresh", time.Now(), false)
		_, err := worker.applyCaddyConfigOnly(ctx, bundle)
		mustNoErr(t, err)
		for _, h2 := range []bool{true, false} {
			tr := &http.Transport{TLSClientConfig: &tls.Config{ServerName: host, RootCAs: roots}, ForceAttemptHTTP2: h2}
			defer tr.CloseIdleConnections()
			for _, test := range []struct {
				ready  bool
				path   string
				status int
				want   string
			}{
				{false, "/", 200, ""},
				{true, "/", 200, announcement},
				{true, "/missing", 404, announcement},
				{false, "/missing", 404, ""},
			} {
				worker.discovery.listener.Store(nil)
				if test.ready {
					worker.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, validUntil: time.Now().Add(time.Second * 10)})
				}
				req, err := http.NewRequestWithContext(ctx, "GET", "https://"+frontAddr+test.path, nil)
				mustNoErr(t, err)
				req.Host = host
				resp, err := tr.RoundTrip(req)
				if err != nil {
					t.Fatalf("h2=%v test=%+v: %v", h2, test, err)
				}
				body, err := io.ReadAll(resp.Body)
				resp.Body.Close()
				mustNoErr(t, err)
				got := resp.Header.Values("Alt-Svc")
				if (resp.ProtoMajor == 2) != h2 || resp.StatusCode != test.status || string(body) != "body" ||
					strings.Join(got, ",") != test.want || (test.want == "" && len(got) != 0) {
					t.Fatalf("ready=%t %s %s status=%d body=%q Alt-Svc=%q, want %+v", test.ready, resp.Proto, test.path, resp.StatusCode, body, got, test)
				}
			}
		}
	})
	if hits.Load() != 3 {
		t.Fatalf("three requests generated %d origin calls", hits.Load())
	}
}

func TestEdgeHTTP3TransportProbeBoundToLocalConsumer(t *testing.T) {
	for _, tc := range []struct{ addr, mode, host string }{
		{"192.0.2.1:19443", caddyTLSModeSharedOnly, "app.example.test"},
		{"127.0.0.1:19443", caddyTLSModePublicOnDemand, "app.example.test"},
		{"127.0.0.1:19443", caddyTLSModeSharedOnly, "app.example.test:443"},
		{"", caddyTLSModeSharedOnly, "app.example.test"},
	} {
		cfg := recoveryConfig(t)
		cfg.CaddyEnabled = true
		cfg.CaddyTLSMode = tc.mode
		cfg.CaddyHTTP3ListenAddr = tc.addr
		if _, err := CheckLoopbackHTTP3(t.Context(), cfg, tc.host); err == nil || !strings.Contains(err.Error(), "requires loopback") {
			t.Fatalf("transport scope not rejected before dial: %+v err=%v", tc, err)
		}
	}
}

// Use a single client connection without a redialer. Changing UDP endpoints
// must not truncate an ongoing response or freeze the original address into
// all subsequent requests. This exercises the Caddy listener, not a UDP Front.
func exerciseHTTP3PathChange(t *testing.T, ctx context.Context, cfg *tls.Config, address string, logs *recoveryLog, workerProtocol string) {
	t.Helper()
	session, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	transport := func() *quic.Transport {
		c, err := net.ListenUDP("udp4", &net.UDPAddr{IP: net.IPv4(127, 0, 0, 1)})
		mustNoErr(t, err)
		tr := &quic.Transport{Conn: c}
		t.Cleanup(func() { _ = tr.Close(); _ = c.Close() })
		return tr
	}
	first, second := transport(), transport()
	addr, err := net.ResolveUDPAddr("udp4", address)
	mustNoErr(t, err)
	tlsClient := cfg.Clone()
	tlsClient.NextProtos = []string{"h3"}
	conn, err := first.Dial(session, addr, tlsClient, nil)
	mustNoErr(t, err)
	defer conn.CloseWithError(0, "")
	var tr http3.Transport
	defer tr.Close()
	client := tr.NewClientConn(conn)
	send := func(path string) *http.Response {
		t.Helper()
		req, err := http.NewRequestWithContext(session, http.MethodGet, "https://"+cfg.ServerName+path, nil)
		mustNoErr(t, err)
		resp, err := client.RoundTrip(req)
		mustNoErr(t, err)
		if resp.StatusCode != http.StatusOK || resp.ProtoMajor != 3 {
			t.Fatalf("unexpected GET: %s %s", resp.Proto, resp.Status)
		}
		return resp
	}
	slow := send("/slow")
	defer slow.Body.Close()
	path, err := conn.AddPath(second)
	mustNoErr(t, err)
	mustNoErr(t, path.Probe(session))
	mustNoErr(t, path.Switch())
	// Switch schedules a change on the QUIC connection loop. The first
	// stream can race it. Keep testing that stream while the download is
	// active and check the new address on a separate, post-migration GET.
	checkGET := func(path string) {
		t.Helper()
		resp := send(path)
		body, err := io.ReadAll(resp.Body)
		mustNoErr(t, err)
		mustNoErr(t, resp.Body.Close())
		if string(body) != "ok" {
			t.Fatalf("invalid response for %s", path)
		}
	}
	checkGET("/after-path-switch")
	n, err := io.Copy(io.Discard, slow.Body)
	mustNoErr(t, err)
	if n != 32<<20 {
		t.Fatalf("incomplete download after migration: %d", n)
	}
	if conn.LocalAddr().String() != second.Conn.LocalAddr().String() {
		t.Fatal("path did not switch")
	}
	checkGET("/after-migration")
	seen := func(tr *quic.Transport, path string) bool {
		return strings.Contains(logs.String(), "client_remote_addr="+tr.Conn.LocalAddr().String()+
			" protocol="+workerProtocol+" method=GET path="+path+" ")
	}
	if !seen(first, "/slow") {
		t.Fatalf("initial stream did not record %s", first.Conn.LocalAddr())
	}
	if !seen(first, "/after-path-switch") && !seen(second, "/after-path-switch") {
		t.Fatal("request during migration did not record either known client address")
	}
	if !seen(second, "/after-migration") {
		t.Fatalf("post-migration request did not record %s", second.Conn.LocalAddr())
	}
}
