package edge

import (
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/netip"
	"path/filepath"
	"strconv"
	"sync/atomic"
	"time"
)

// Counters stay with the process that accepted the connection. A UDP
// mapping cannot tell a live QUIC connection from an expired session.
type hostActivity struct {
	Invocation string `json:"invocation"`
	Draining   bool   `json:"draining"`
	TCP        int64  `json:"tcp"`
	QUIC       int64  `json:"quic"`
	Requests   int64  `json:"requests"`
}

type hostListener struct {
	*net.TCPListener
	active *atomic.Int64
}

type hostConn struct {
	*net.TCPConn
	active *atomic.Int64
	closed atomic.Bool
}

func (l hostListener) Accept() (net.Conn, error) {
	c, err := l.AcceptTCP()
	if err != nil {
		return nil, err
	}
	l.active.Add(1)
	return &hostConn{TCPConn: c, active: l.active}, nil
}

func (c *hostConn) Close() error {
	err := c.TCPConn.Close()
	if !c.closed.Swap(true) {
		c.active.Add(-1)
	}
	return err
}

func (s *Service) hostTCP(addr netip.AddrPort) (net.Listener, error) {
	l, err := net.ListenTCP("tcp", net.TCPAddrFromAddrPort(addr))
	if err != nil {
		return nil, err
	}
	if s.hostDiscovery == nil {
		return l, nil
	}
	return hostListener{TCPListener: l, active: &s.hostDiscovery.tcp}, nil
}

// A missing, partial, or differently named listener is unknown, never idle.
func proxySessions(input io.Reader) (int64, int64, error) {
	bad := errors.New("missing HAProxy socket activity")
	const limit = 64 << 10
	raw, err := io.ReadAll(io.LimitReader(input, limit+1))
	if err != nil || len(raw) > limit || !bytes.HasSuffix(raw, []byte("\n")) {
		return 0, 0, bad
	}
	r := csv.NewReader(bytes.NewReader(raw))
	header, err := r.Read()
	if err != nil || len(header) < 5 || header[0] != "# pxname" || header[1] != "svname" || header[4] != "scur" {
		return 0, 0, bad
	}
	sessions := map[string]int64{}
	for {
		row, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return 0, 0, bad
		}
		if row[0] != "event" {
			continue
		}
		if row[1] != "edge-tcp" && row[1] != "edge-quic" {
			return 0, 0, bad
		}
		_, seen := sessions[row[1]]
		n, err := strconv.ParseUint(row[4], 10, 32)
		if err != nil || seen {
			return 0, 0, bad
		}
		sessions[row[1]] = int64(n)
	}
	if len(sessions) != 2 {
		return 0, 0, bad
	}
	return sessions["edge-tcp"], sessions["edge-quic"], nil
}

// Ask clients to retire keep-alives without relinquishing the listener.
// An acknowledgement only confirms the policy. Handoff still requires the
// independent connection and request counts to reach zero.
func setHostRetirement(ctx context.Context, dir string, draining bool) error {
	value := "0"
	if draining {
		value = "1"
	}
	conn, err := openHostAdmin(ctx, dir, "set retire frontend event "+value, nil)
	if err != nil {
		return err
	}
	defer conn.Close()
	reply, err := io.ReadAll(io.LimitReader(conn, 16))
	if err != nil {
		return err
	}
	if len(reply) == 16 || string(bytes.TrimSpace(reply)) != value {
		return errors.New("proxy did not confirm the requested keep-alive policy")
	}
	return nil
}

func (p *eventPlane) activity(ctx context.Context, dir string) (hostActivity, error) {
	s := p.service
	d := s.hostDiscovery
	report := hostActivity{Invocation: d.invocation, Draining: s.hostDrain.Load(), TCP: d.tcp.Load(), QUIC: d.quic.Load()}
	if p.host {
		conn, err := openHostAdmin(ctx, dir, "show stat -1 8 -1", nil)
		if err != nil {
			return hostActivity{}, err
		}
		defer conn.Close()
		tcp, quic, err := proxySessions(conn)
		if err != nil {
			return hostActivity{}, err
		}
		report.TCP += tcp
		report.QUIC += quic
		p.mu.Lock()
		report.Requests = int64(p.requests)
		p.mu.Unlock()
	} else {
		report.Requests = atomic.LoadInt64(&s.activeProxyRequests)
	}
	return report, nil
}

// A single read-only socket under systemd's private RuntimeDirectory.
// No input or management commands are accepted. The updater verifies
// SO_PEERCRED and the invocation against the pinned systemd unit.
func (p *eventPlane) listenActivity(ctx context.Context, runtime, dir string) (func(), error) {
	if runtime == "" || p.service.hostDiscovery == nil {
		return func() {}, nil
	}
	listener, err := net.Listen("unix", filepath.Join(runtime, "traffic.sock"))
	if err != nil {
		return nil, err
	}
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			if snapshot, err := p.activity(ctx, dir); err == nil {
				_ = json.NewEncoder(conn).Encode(snapshot)
			}
			conn.Close()
		}
	}()
	return func() { listener.Close() }, nil
}
