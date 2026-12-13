//go:build linux

package tcpdiag

import (
	"io"
	"net"
	"testing"
	"time"
)

func TestTCPInfoObservesBackpressureOnUnreadSocket(t *testing.T) {
	listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	reader, err := net.DialTCP("tcp4", nil, listener.Addr().(*net.TCPAddr))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	// Stop the application reader, not the kernel. Keep a fixed receive
	// buffer large enough for loopback segments. Shrinking it below one
	// segment and later growing it relies on kernel window update timing.
	if err = reader.SetReadBuffer(128 << 10); err != nil {
		t.Fatal(err)
	}
	writer, err := listener.AcceptTCP()
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	if err = writer.SetWriteBuffer(256 << 10); err != nil {
		t.Fatal(err)
	}
	before := SnapshotFromConn(writer)
	payload := make([]byte, 2<<20)
	done := make(chan error, 1)
	go func() { _, err := writer.Write(payload); done <- err }()
	deadline := time.Now().Add(5 * time.Second)
	if err := reader.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	for {
		s := SnapshotFromConn(writer)
		if !s.Available {
			t.Fatalf("no TCP_INFO: %s", s.Error)
		}
		if s.NotSentBytes > 0 && s.PeerWindowBytes == 0 && s.ReceiveWindowLimitedUsec > before.ReceiveWindowLimitedUsec {
			t.Logf("unsent=%d peer_window=%d rwnd_limited_us=%d", s.NotSentBytes, s.PeerWindowBytes, s.ReceiveWindowLimitedUsec)
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("reader stopped but no queue pressure observed: %+v", s)
		}
		time.Sleep(10 * time.Millisecond)
	}
	if n, err := io.CopyN(io.Discard, reader, int64(len(payload))); err != nil {
		t.Fatalf("drained %d/%d bytes: %v, TCP_INFO=%+v", n, len(payload), err, SnapshotFromConn(writer))
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if after := SnapshotFromConn(writer); !after.Available || after.NotSentBytes != 0 {
		t.Fatalf("socket did not drain: %+v", after)
	}
}
