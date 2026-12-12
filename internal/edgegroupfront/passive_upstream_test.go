package edgegroupfront

import (
	"bufio"
	"io"
	"net"
	"testing"
	"time"
)

type passivePublicTestConn struct{ net.Conn }

func TestPassiveMissingSelectionCountsOnlyPublicHTTPS(t *testing.T) {
	for _, drain := range []string{"", "drain-grant"} {
		cfg := Config{EdgeID: "edge-a", EdgeGroupID: "group-a", ProxyProtocol: true,
			WorkerDrainGrantPath: drain, WorkerTransport: "unavailable", ActiveSlotFile: t.TempDir() + "/absent"}
		front := NewService(cfg, nil)
		for range 10 {
			client, downstream := net.Pipe()
			front.handleTCPConnection(cfg, ProtocolHTTPS, downstream)
			client.Close()
			client, downstream = net.Pipe()
			front.handleTCPConnection(cfg, ProtocolHTTPS, passivePublicTestConn{downstream})
			client.Close()
		}
		stats := front.passiveStatsLocked(time.Now())
		if stats.Eligible != 10 || stats.RecentForwardError != 10 || !stats.ForwardingFailed() {
			t.Fatalf("drain %q: unexpected missing selection counters: %+v", drain, stats)
		}
	}
}

func (passivePublicTestConn) RemoteAddr() net.Addr {
	return &net.TCPAddr{IP: net.ParseIP("192.0.2.25"), Port: 32100}
}

func TestPassiveForwardingIgnoresUpstream503(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	deadline := time.Now().Add(10 * time.Second)
	listener.SetDeadline(deadline)
	cfg := Config{
		DefaultSlot: "a", EdgeID: "edge-a", EdgeGroupID: "group-a",
		ProxyProtocol: true, DialTimeout: time.Second,
		Slots: map[string]SlotTargets{"a": {HTTPSAddress: listener.Addr().String()}},
	}
	front := NewService(cfg, nil)
	const response = "HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\n\r\n"
	for range 10 {
		client, downstream := net.Pipe()
		client.SetDeadline(deadline)
		done := make(chan struct{})
		go func() {
			defer close(done)
			front.handleTCPConnection(cfg, ProtocolHTTPS, passivePublicTestConn{downstream})
		}()
		worker, err := listener.AcceptTCP()
		if err != nil {
			t.Fatal(err)
		}
		worker.SetDeadline(deadline)
		reader := bufio.NewReader(worker)
		if _, err = reader.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
		if _, err = io.WriteString(client, "GET / HTTP/1.0\r\n\r\n"); err != nil {
			t.Fatal(err)
		}
		if _, err = reader.ReadString('\n'); err != nil {
			t.Fatal(err)
		}
		// Drain the request headers before close so unread data cannot reset the TCP stream.
		if line, err := reader.ReadString('\n'); err != nil || line != "\r\n" {
			t.Fatalf("request terminator %q: %v", line, err)
		}
		if _, err = io.WriteString(worker, response); err != nil {
			t.Fatal(err)
		}
		data := make([]byte, len(response))
		if _, err = io.ReadFull(client, data); err != nil || string(data) != response {
			t.Fatalf("response %q: %v", data, err)
		}
		client.Close()
		// Wait for the proxy's TCP half-close before closing the response side.
		if _, err := reader.ReadByte(); err != io.EOF {
			t.Fatalf("expected request EOF, got %v", err)
		}
		worker.Close()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Front handler did not exit after both connections closed")
		}
	}
	stats := front.passiveStatsLocked(time.Now())
	if stats.RecentForwardOK != 10 || stats.RecentForwardError != 0 || stats.ForwardingFailed() {
		t.Fatalf("upstream response affected forwarding: %+v", stats)
	}

	// A missing Worker on the same Front must still trigger passive failover.
	cfg.Slots["a"] = SlotTargets{}
	for range 10 {
		client, downstream := net.Pipe()
		front.handleTCPConnection(cfg, ProtocolHTTPS, passivePublicTestConn{downstream})
		client.Close()
	}
	stats = front.passiveStatsLocked(time.Now())
	if stats.RecentForwardError != 10 || !stats.ForwardingFailed() {
		t.Fatalf("missing Worker did not trigger failover: %+v", stats)
	}
}

func TestPassiveFailureSurvivesIdleAndOlderStreams(t *testing.T) {
	front := NewService(Config{}, nil)
	at := time.Now()
	front.recordForwardingOutcome(false, at, at)
	front.recordForwardingOutcome(true, at.Add(-time.Second), at.Add(time.Hour))
	stats := front.passiveStatsLocked(at.Add(time.Hour))
	if stats.RecentForwardOK != 1 || stats.RecentForwardError != 0 {
		t.Fatalf("incorrect completion window: %+v", stats)
	}
	if !stats.ForwardingFailed() {
		t.Fatal("lost failure without fresh traffic")
	}
	front.recordForwardingOutcome(true, at.Add(time.Hour), at.Add(time.Hour))
	stats = front.passiveStatsLocked(at.Add(time.Hour))
	if stats.ForwardingFailed() {
		t.Fatal("new stream did not recover")
	}
}
