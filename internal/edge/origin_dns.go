package edge

import (
	"context"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/miekg/dns"
)

const (
	// Give ordinary cluster DNS a short head start, not its full UDP retry
	// timeout. Use the same configured resolver, never a public resolver.
	edgeOriginDNSUDPWait = 150 * time.Millisecond
	edgeOriginDNSTCPWait = 500 * time.Millisecond
)

var edgeOriginDNSTCPAttempts atomic.Uint64
var edgeOriginDNSPrefetches atomic.Uint64
var edgeOriginDNSPrefetchFailures atomic.Uint64
var edgeOriginDNSUDPTimeouts atomic.Uint64
var edgeOriginDNSLateUDPAnswers atomic.Uint64
var edgeOriginDNSTCPAnswers atomic.Uint64

type edgeOriginDialFunc func(context.Context, string, string) (net.Conn, error)

// Kubernetes origins still dial a fresh socket for each request. Recover the
// DNS transport before opening that socket; never replay a request or cache an
// IP after the Service has been withdrawn.
func edgeOriginDialContext(normal, service edgeOriginDialFunc) edgeOriginDialFunc {
	return func(ctx context.Context, network, address string) (net.Conn, error) {
		host, _, err := net.SplitHostPort(address)
		if err == nil && strings.HasSuffix(strings.ToLower(strings.TrimSuffix(host, ".")), ".svc.cluster.local") {
			return service(ctx, network, rootedKubernetesServiceDialAddress(address))
		}
		return normal(ctx, network, address)
	}
}

func edgeOriginNetworkDialer(timeout, keepAlive time.Duration) edgeOriginDialFunc {
	standard := &net.Dialer{Timeout: timeout, KeepAlive: keepAlive}
	service := &net.Dialer{Timeout: timeout, KeepAlive: keepAlive, Resolver: edgeOriginServiceResolver}
	return edgeOriginDialContext(standard.DialContext, service.DialContext)
}

var edgeOriginServiceResolver = newEdgeOriginServiceResolver((&net.Dialer{}).DialContext, edgeOriginDNSUDPWait)

func newEdgeOriginServiceResolver(dial edgeOriginDialFunc, udpWait time.Duration) *net.Resolver {
	return &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, network, server string) (net.Conn, error) {
		conn, err := dial(ctx, network, server)
		if network != "udp" || ctx.Err() != nil {
			return conn, err
		}
		if err != nil {
			edgeOriginDNSTCPAttempts.Add(1)
			tcpCtx, cancel := context.WithTimeout(ctx, edgeOriginDNSTCPWait)
			defer cancel()
			return dial(tcpCtx, "tcp", server)
		}
		return &edgeOriginDNSConn{Conn: conn, ctx: ctx, dial: dial, server: server, udpWait: udpWait}, nil
	}}
}

var _ net.PacketConn = (*edgeOriginDNSConn)(nil)

// Keep net.Resolver in charge of DNS parsing, query matching, address-family
// selection, nameserver order and retry policy. It treats a PacketConn as a
// datagram connection and would normally only try TCP on a truncated answer.
// A Resolver exchange uses the connection synchronously and only for one query.
type edgeOriginDNSConn struct {
	net.Conn
	ctx      context.Context
	dial     edgeOriginDialFunc
	server   string
	udpWait  time.Duration
	deadline time.Time
	query    []byte
	writeErr error
	triedTCP bool
}

func (c *edgeOriginDNSConn) SetDeadline(t time.Time) error {
	c.deadline = t
	return c.Conn.SetDeadline(t)
}

func (c *edgeOriginDNSConn) Write(b []byte) (int, error) {
	c.query = append(c.query[:0], b...)
	_, c.writeErr = c.Conn.Write(b)
	// Let Read try TCP if the datagram could not be sent.
	return len(b), nil
}

func (c *edgeOriginDNSConn) Read(b []byte) (int, error) {
	if c.triedTCP || len(c.query) == 0 {
		return c.Conn.Read(b)
	}
	if c.writeErr == nil {
		deadline := time.Now().Add(c.udpWait)
		if !c.deadline.IsZero() && c.deadline.Before(deadline) {
			deadline = c.deadline
		}
		if err := c.Conn.SetReadDeadline(deadline); err != nil {
			return 0, err
		}
		if n, err := c.Conn.Read(b); err == nil || c.ctx.Err() != nil {
			return n, err
		} else if timeout, ok := err.(net.Error); ok && timeout.Timeout() {
			edgeOriginDNSUDPTimeouts.Add(1)
		}
		if err := c.Conn.SetReadDeadline(c.deadline); err != nil {
			return 0, err
		}
	}
	c.triedTCP = true
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	if c.writeErr != nil {
		if n, err := c.readTCP(c.ctx, b); err == nil {
			edgeOriginDNSTCPAnswers.Add(1)
			return n, nil
		}
		return 0, c.writeErr
	}
	// Keep a delayed UDP answer eligible while TCP is in flight. The UDP
	// reader always finishes before net.Resolver can reuse its input buffer.
	ctx, cancel := context.WithCancel(c.ctx)
	defer cancel()
	type result struct {
		n   int
		err error
	}
	udp := make(chan result, 1)
	go func(out chan<- result) { n, err := c.Conn.Read(b); out <- result{n, err} }(udp)
	tcp := make(chan result, 1)
	buf := make([]byte, len(b))
	go func(out chan<- result) { n, err := c.readTCP(ctx, buf); out <- result{n, err} }(tcp)
	var udpErr error
	for udp != nil || tcp != nil {
		select {
		case r := <-udp:
			udp = nil
			if r.err == nil {
				cancel()
				if tcp != nil {
					<-tcp
				}
				edgeOriginDNSLateUDPAnswers.Add(1)
				return r.n, nil
			}
			udpErr = r.err
		case r := <-tcp:
			tcp = nil
			if r.err != nil {
				continue
			}
			if udp != nil {
				_ = c.Conn.SetReadDeadline(time.Now())
				<-udp
				_ = c.Conn.SetReadDeadline(c.deadline)
			}
			edgeOriginDNSTCPAnswers.Add(1)
			return copy(b, buf[:r.n]), nil
		case <-ctx.Done():
			if udp != nil {
				_ = c.Conn.Close()
				<-udp
			}
			if tcp != nil {
				<-tcp
			}
			return 0, ctx.Err()
		}
	}
	return 0, udpErr
}

func (c *edgeOriginDNSConn) readTCP(parent context.Context, b []byte) (int, error) {
	deadline := time.Now().Add(edgeOriginDNSTCPWait)
	if !c.deadline.IsZero() && c.deadline.Before(deadline) {
		deadline = c.deadline
	}
	ctx, cancel := context.WithDeadline(parent, deadline)
	defer cancel()
	edgeOriginDNSTCPAttempts.Add(1)
	conn, err := c.dial(ctx, "tcp", c.server)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	deadline, _ = ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		return 0, err
	}
	stream := dns.Conn{Conn: conn}
	if _, err := stream.Write(c.query); err != nil {
		return 0, err
	}
	n, err := stream.Read(b)
	if err != nil {
		return 0, err
	}
	var query, reply dns.Msg
	if query.Unpack(c.query) != nil || reply.Unpack(b[:n]) != nil || !reply.Response || reply.Truncated ||
		reply.Id != query.Id || reply.Opcode != query.Opcode ||
		(reply.Rcode != dns.RcodeSuccess && reply.Rcode != dns.RcodeNameError) ||
		len(query.Question) != 1 || len(reply.Question) != 1 ||
		!strings.EqualFold(query.Question[0].Name, reply.Question[0].Name) ||
		query.Question[0].Qtype != reply.Question[0].Qtype || query.Question[0].Qclass != reply.Question[0].Qclass {
		return 0, errors.New("DNS TCP fallback did not return a complete matching answer")
	}
	return n, nil
}

func (c *edgeOriginDNSConn) ReadFrom(b []byte) (int, net.Addr, error) {
	n, err := c.Read(b)
	return n, c.RemoteAddr(), err
}

func (c *edgeOriginDNSConn) WriteTo(b []byte, to net.Addr) (int, error) {
	if to == nil || to.String() != c.RemoteAddr().String() {
		return 0, net.ErrWriteToConnected
	}
	return c.Write(b)
}
