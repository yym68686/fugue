package edge

import (
	"context"
	"errors"
	"io"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
	"github.com/miekg/dns"
)

const edgeTestServiceHost = "backend.default.svc.cluster.local"

func startOriginDNSTestServer(t *testing.T, network string, handler dns.HandlerFunc) string {
	t.Helper()
	server := &dns.Server{Handler: handler}
	var address string
	var err error
	if network == "udp" {
		server.PacketConn, err = net.ListenPacket(network, "127.0.0.1:0")
		if err == nil {
			address = server.PacketConn.LocalAddr().String()
		}
	} else {
		server.Listener, err = net.Listen(network, "127.0.0.1:0")
		if err == nil {
			address = server.Listener.Addr().String()
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	ready := make(chan struct{})
	server.NotifyStartedFunc = func() { close(ready) }
	done := make(chan error, 1)
	go func() { done <- server.ActivateAndServe() }()
	select {
	case <-ready:
	case err := <-done:
		t.Fatalf("start DNS server: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("DNS server did not start")
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		if err := server.ShutdownContext(ctx); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return address
}

func answerOriginDNSTestQuery(t *testing.T, w dns.ResponseWriter, q *dns.Msg) {
	t.Helper()
	m := new(dns.Msg).SetReply(q)
	if len(q.Question) != 1 || q.Question[0].Name != edgeTestServiceHost+"." {
		t.Errorf("unexpected DNS question: %v", q.Question)
		m.Rcode = dns.RcodeNameError
	} else if question := q.Question[0]; question.Qtype == dns.TypeA {
		m.Answer = []dns.RR{&dns.A{
			Hdr: dns.RR_Header{Name: question.Name, Rrtype: dns.TypeA, Class: dns.ClassINET},
			A:   net.IPv4(127, 0, 0, 1),
		}}
	}
	if err := w.WriteMsg(m); err != nil {
		t.Error(err)
	}
}

func newOriginDNSTestResolver(t *testing.T, udp, tcp dns.HandlerFunc, delay time.Duration) *net.Resolver {
	t.Helper()
	udpAddress := startOriginDNSTestServer(t, "udp", udp)
	var tcpAddress string
	if tcp != nil {
		tcpAddress = startOriginDNSTestServer(t, "tcp", tcp)
	}
	// net.Resolver may try another nameserver from the host's configuration.
	// Keep all fixture traffic on loopback regardless of that order.
	return newEdgeOriginServiceResolver(func(ctx context.Context, network, _ string) (net.Conn, error) {
		if network == "tcp" {
			if tcpAddress == "" {
				return nil, errors.New("DNS TCP blocked")
			}
			return (&net.Dialer{}).DialContext(ctx, network, tcpAddress)
		}
		return (&net.Dialer{}).DialContext(ctx, network, udpAddress)
	}, delay)
}

func TestEdgeOriginDNSFallbackUsesSameNameserverAsUDP(t *testing.T) {
	udp := startOriginDNSTestServer(t, "udp", func(dns.ResponseWriter, *dns.Msg) {})
	tcp := startOriginDNSTestServer(t, "tcp", func(w dns.ResponseWriter, q *dns.Msg) {
		answerOriginDNSTestQuery(t, w, q)
	})
	for _, server := range []string{"192.0.2.1:53", "192.0.2.2:53"} {
		t.Run(server, func(t *testing.T) {
			var calls []string
			resolver := newEdgeOriginServiceResolver(func(ctx context.Context, network, address string) (net.Conn, error) {
				calls = append(calls, network+" "+address)
				target := udp
				if network == "tcp" {
					target = tcp
				}
				return (&net.Dialer{}).DialContext(ctx, network, target)
			}, 10*time.Millisecond)
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			conn, err := resolver.Dial(ctx, "udp", server)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			deadline, _ := ctx.Deadline()
			if err := conn.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			stream := dns.Conn{Conn: conn}
			q := new(dns.Msg).SetQuestion(edgeTestServiceHost+".", dns.TypeA)
			if err := stream.WriteMsg(q); err != nil {
				t.Fatal(err)
			}
			if answer, err := stream.ReadMsg(); err != nil || answer.Id != q.Id || len(answer.Answer) != 1 {
				t.Fatalf("expected matching TCP answer: %v, %v", answer, err)
			}
			if len(calls) != 2 || calls[0] != "udp "+server || calls[1] != "tcp "+server {
				t.Fatalf("expected UDP and TCP to address %s: %v", server, calls)
			}
		})
	}
}

func TestEdgeOriginDNSFallbackDeliversPostOnceWithOriginalHost(t *testing.T) {
	var udpQueries, tcpQueries, requests atomic.Int32
	resolver := newOriginDNSTestResolver(t, func(dns.ResponseWriter, *dns.Msg) {
		udpQueries.Add(1) // UDP is silently dropped.
	}, func(w dns.ResponseWriter, q *dns.Msg) {
		tcpQueries.Add(1)
		answerOriginDNSTestQuery(t, w, q)
	}, 20*time.Millisecond)
	var host string
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != "payload" || r.Method != http.MethodPost || r.Host != host {
			t.Errorf("method=%s host=%s body=%q readErr=%v", r.Method, r.Host, body, err)
		}
		_, _ = io.WriteString(w, "ok")
	}))
	defer origin.Close()
	_, port, _ := net.SplitHostPort(origin.Listener.Addr().String())
	host = net.JoinHostPort(edgeTestServiceHost, port)
	target := &url.URL{Scheme: "http", Host: host}
	service := NewService(config.EdgeConfig{}, log.New(io.Discard, "", 0))
	defer service.closeEdgeProxyTransports()
	service.proxyBase.(*http.Transport).DialContext = edgeOriginDialContext(func(context.Context, string, string) (net.Conn, error) {
		return nil, errors.New("unexpected normal dial")
	}, (&net.Dialer{Resolver: resolver}).DialContext)
	route := model.EdgeRouteBinding{AppID: "app", UpstreamKind: model.EdgeRouteUpstreamKindKubernetesService, UpstreamScope: model.EdgeRouteUpstreamScopeLocalService}
	observation := &edgeProxyObservation{Route: route}
	proxy := service.newEdgeReverseProxy("example.invalid", target, route, observation, false, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	recorder := httptest.NewRecorder()
	proxy.ServeHTTP(recorder, httptest.NewRequestWithContext(ctx, http.MethodPost, "http://example.invalid/write", strings.NewReader("payload")))
	if recorder.Code != http.StatusOK || recorder.Body.String() != "ok" || requests.Load() != 1 || udpQueries.Load() == 0 || tcpQueries.Load() == 0 {
		t.Fatalf("status=%d body=%q origin=%d udp=%d tcp=%d", recorder.Code, recorder.Body.String(), requests.Load(), udpQueries.Load(), tcpQueries.Load())
	}
	if trace := observation.originTraceSnapshot(); trace.OriginConnectionReused || !trace.OriginWroteRequest {
		t.Fatalf("expected a fresh origin socket and a written request: %+v", trace)
	}
}

func TestEdgeOriginDNSHealthyUDPSkipsTCP(t *testing.T) {
	var tcpQueries atomic.Int32
	resolver := newOriginDNSTestResolver(t, func(w dns.ResponseWriter, q *dns.Msg) { answerOriginDNSTestQuery(t, w, q) }, func(w dns.ResponseWriter, q *dns.Msg) {
		tcpQueries.Add(1)
		answerOriginDNSTestQuery(t, w, q)
	}, edgeOriginDNSUDPWait)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ips, err := resolver.LookupNetIP(ctx, "ip4", edgeTestServiceHost+".")
	if err != nil || len(ips) != 1 || !ips[0].IsLoopback() || tcpQueries.Load() != 0 {
		t.Fatalf("lookup ips=%v err=%v tcp queries=%d", ips, err, tcpQueries.Load())
	}
}

func TestEdgeOriginDNSLateUDPWhenTCPIsBlocked(t *testing.T) {
	resolver := newOriginDNSTestResolver(t, func(w dns.ResponseWriter, q *dns.Msg) {
		time.Sleep(40 * time.Millisecond)
		answerOriginDNSTestQuery(t, w, q)
	}, nil, 10*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ips, err := resolver.LookupNetIP(ctx, "ip4", edgeTestServiceHost+".")
	if err != nil || len(ips) != 1 || !ips[0].IsLoopback() {
		t.Fatalf("late UDP lookup ips=%v err=%v", ips, err)
	}
}

func TestEdgeOriginDNSRejectsUnrelatedTCPAnswer(t *testing.T) {
	resolver := newOriginDNSTestResolver(t, func(w dns.ResponseWriter, q *dns.Msg) {
		time.Sleep(40 * time.Millisecond)
		answerOriginDNSTestQuery(t, w, q)
	}, func(w dns.ResponseWriter, q *dns.Msg) {
		response := new(dns.Msg).SetReply(q)
		response.Question[0].Name = "unrelated.default.svc.cluster.local."
		if err := w.WriteMsg(response); err != nil {
			t.Error(err)
		}
	}, 10*time.Millisecond)
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	ips, err := resolver.LookupNetIP(ctx, "ip4", edgeTestServiceHost+".")
	if err != nil || len(ips) != 1 || !ips[0].IsLoopback() {
		t.Fatalf("lookup must accept the late UDP answer, not the unrelated TCP answer: ips=%v err=%v", ips, err)
	}
}
