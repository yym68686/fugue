package tcpproxy

import (
	"errors"
	"io"
	"net"
	"os"
	"testing"
	"time"
)

// A read failure must end the full tunnel even if the peer stays silent.
func TestAbortOnErrorUnblocksSiblingCopy(t *testing.T) {
	a, client := net.Pipe()
	b, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	defer a.Close()
	defer b.Close()
	if err := a.SetReadDeadline(time.Now().Add(25 * time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	done := make(chan string, 1)
	go func() {
		ab, ba, first := CopyBidirectionalAbortOnError(a, b, "ab", "ba")
		if first != "ab" || !errors.Is(ab.Err, os.ErrDeadlineExceeded) || ba.Err == nil {
			done <- "did not identify the initiating read timeout and terminate the sibling"
			return
		}
		done <- ""
	}()
	select {
	case message := <-done:
		if message != "" {
			t.Fatal(message)
		}
	case <-time.After(time.Second):
		t.Fatal("one direction remained stuck after a hard transport failure")
	}
}

// A clean TCP half-close is different from an error: a response may only be
// sent after the peer's request reaches EOF.
func TestAbortOnErrorRetainsCleanHalfClose(t *testing.T) {
	listener, err := net.ListenTCP("tcp", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)})
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	pair := func() (*net.TCPConn, *net.TCPConn) {
		client, err := net.DialTCP("tcp", nil, listener.Addr().(*net.TCPAddr))
		if err != nil {
			t.Fatal(err)
		}
		peer, err := listener.AcceptTCP()
		if err != nil {
			client.Close()
			t.Fatal(err)
		}
		for _, c := range []*net.TCPConn{client, peer} {
			t.Cleanup(func() { c.Close() })
			if err := c.SetDeadline(time.Now().Add(2 * time.Second)); err != nil {
				t.Fatal(err)
			}
		}
		return client, peer
	}
	client, a := pair()
	server, b := pair()
	type completion struct {
		ab, ba CopyResult
		first  string
	}
	done := make(chan completion, 1)
	go func() {
		ab, ba, first := CopyBidirectionalAbortOnError(a, b, "ab", "ba")
		done <- completion{ab, ba, first}
	}()
	if _, err := client.Write([]byte("request")); err != nil {
		t.Fatal(err)
	}
	if err := client.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if body, err := io.ReadAll(server); err != nil || string(body) != "request" {
		t.Fatalf("request did not reach EOF: %q %v", body, err)
	}
	if _, err := server.Write([]byte("response")); err != nil {
		t.Fatal(err)
	}
	if err := server.CloseWrite(); err != nil {
		t.Fatal(err)
	}
	if body, err := io.ReadAll(client); err != nil || string(body) != "response" {
		t.Fatalf("response did not survive half-close: %q %v", body, err)
	}
	select {
	case result := <-done:
		if result.ab.Err != nil || result.ba.Err != nil || result.ab.Bytes != 7 || result.ba.Bytes != 8 || result.first != "ab" {
			t.Fatalf("unexpected copy result: %+v", result)
		}
	case <-time.After(time.Second):
		t.Fatal("clean tunnel did not complete")
	}
}
