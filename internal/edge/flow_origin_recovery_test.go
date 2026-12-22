package edge

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestOriginCanRecoverDuringAnUnfinishedUpload(t *testing.T) {
	var puts, gets, posts atomic.Int32
	started := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.Method {
		case "PUT":
			if puts.Add(1) != 1 {
				t.Error("upload was replayed")
				return
			}
			var one [1]byte
			if _, err := io.ReadFull(r.Body, one[:]); err != nil || one[0] != 'a' {
				t.Errorf("first byte %q: %v", one, err)
				return
			}
			close(started)
			b, err := io.ReadAll(r.Body)
			if err != nil || string(b) != "b" {
				t.Errorf("rest of upload %q: %v", b, err)
			}
		case "GET":
			if gets.Add(1) == 1 {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		case "POST":
			posts.Add(1)
			b, err := io.ReadAll(r.Body)
			if err != nil || string(b) != "small" {
				t.Errorf("post body %q: %v", b, err)
			}
		}
	}))
	defer backend.Close()
	s, _ := recoveryService(t, recoveryConfig(t), backend.URL)
	c := &s.flows
	c.window, c.capacity, c.queueLimit, c.budgetBytes = 8, 16, 8, 4<<20
	c.nextSample = time.Now().Add(time.Hour)
	h := s.ProxyHandler()
	const target = "http://app.example.test/work"
	send := func(r *http.Request) int {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, r)
		return rec.Code
	}
	reader, writer := io.Pipe()
	put := httptest.NewRequest("PUT", target, reader)
	put.ContentLength = 2
	var wg sync.WaitGroup
	defer func() {
		writer.Close()
		wg.Wait()
		checkFlowDrained(t, c)
	}()
	wg.Go(func() {
		if status := send(put); status != 200 {
			t.Errorf("upload status %d", status)
		}
	})
	wg.Go(func() { _, _ = writer.Write([]byte("a")) })
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("origin did not start reading PUT")
	}
	if got := send(httptest.NewRequest("GET", target, nil)); got != 503 || gets.Load() != 1 {
		t.Fatalf("expected one origin 503, got %d (%d calls)", got, gets.Load())
	}
	// Advance only the origin's feedback clock, leaving the upload open.
	c.mu.Lock()
	var held bool
	for f := range c.running {
		if f.origin != nil && f.origin.window == 1 && f.origin.dispatching == 1 {
			f.origin.recoverAt = time.Now().Add(-time.Second)
			held = true
		}
	}
	c.mu.Unlock()
	if !held {
		t.Fatal("expected an outstanding upload on the reduced origin window")
	}
	if got := send(httptest.NewRequest("GET", target, nil)); got != 200 || gets.Load() != 2 {
		t.Fatalf("origin could not recover during upload: status %d, GET calls %d", got, gets.Load())
	}
	if got := send(httptest.NewRequest("POST", target, strings.NewReader("small"))); got != 200 || posts.Load() != 1 {
		t.Fatalf("POST status %d, calls %d", got, posts.Load())
	}
	if _, err := writer.Write([]byte("b")); err != nil {
		t.Fatal(err)
	}
}

// Track the origin separately from the process budget. A new request
// still needs a regular grant, including after a long upload moves.
func TestOriginRecoveryIsBoundedAcrossUploads(t *testing.T) {
	for _, n := range []int{1, 6} {
		t.Run(fmt.Sprintf("%d uploads", n), func(t *testing.T) {
			c := fixedFlowControl(32, 128)
			take := func(body bool) (*edgeFlow, error) {
				req := httptest.NewRequest("GET", "/", nil)
				if body {
					req = httptest.NewRequest("POST", "/", strings.NewReader("data"))
				}
				q := requestFlow(req)
				q.originKey, q.wait = "upstream", 0
				return c.acquireRequest(t.Context(), "tenant", q)
			}
			acquire := func(body bool) *edgeFlow {
				t.Helper()
				f, err := take(body)
				if err != nil {
					t.Fatal(err)
				}
				return f
			}
			blocked := func() {
				t.Helper()
				f, err := take(false)
				if f != nil {
					f.finish()
					t.Fatal("unexpected second grant")
				}
				var rejection *flowRejection
				if !errors.As(err, &rejection) || rejection.Limit != flowOrigin {
					t.Fatalf("expected per-origin backpressure, got %v", err)
				}
			}
			uploads := make([]*edgeFlow, n)
			for i := range uploads {
				uploads[i] = acquire(true)
			}
			bad := acquire(false)
			bad.recordOrigin(429, false)
			bad.finish()
			o := uploads[0].origin
			if o.uploading != n || o.window == 0 {
				t.Fatalf("unexpected origin after 429: %+v", o)
			}
			budget := c.activeBytes
			blocked()
			o.recoverAt = time.Time{}
			c.window = n
			if f, err := take(false); err == nil {
				f.finish()
				t.Fatal("origin recovery bypassed global dispatch limit")
			}
			c.window = 32
			// Competing uploads must not turn the single recovery opportunity
			// into a separate queue or a per-request bypass.
			results := make(chan *edgeFlow, 16)
			for range cap(results) {
				go func() { f, _ := take(true); results <- f }()
			}
			var winner *edgeFlow
			for range cap(results) {
				f := <-results
				if f == nil {
					continue
				}
				if winner != nil {
					t.Fatal("more than one recovery request admitted")
				}
				winner = f
			}
			if winner == nil || o.recovery != winner || c.activeBytes != budget+winner.cost {
				t.Fatal("recovery not charged exactly once")
			}
			blocked()
			prev := o.window
			winner.recordOrigin(503, false)
			winner.finish()
			if o.window > prev || o.recovery != nil || c.activeBytes != budget {
				t.Fatalf("failure increased limit or leaked a grant: %+v", o)
			}
			blocked()
			o.recoverAt = time.Time{}
			canceled := acquire(false)
			canceled.finish()
			blocked()
			o.recoverAt = time.Time{}
			// Work waiting on upstream headers now occupies part of the window.
			// It must not be treated as a pending upload.
			uploads[0].uploadDone()
			blocked()
			uploads[0].finish()
			for _, f := range uploads[1:] {
				f.finish()
			}
			if o.dispatching != 0 || o.uploading != 0 || o.active != 0 || o.recovery != nil {
				t.Fatalf("origin still charged: %+v", o)
			}
			checkFlowDrained(t, c)
		})
	}
}

func TestOriginUploadMovesAndEarlyHeaders(t *testing.T) {
	c := fixedFlowControl(12, 40)
	q := requestFlow(httptest.NewRequest("POST", "/", strings.NewReader("body")))
	q.originKey = "previous"
	f, err := c.acquireRequest(t.Context(), "owner", q)
	if err != nil {
		t.Fatal(err)
	}
	previous := f.origin
	if !f.moveOrigin("current") {
		t.Fatal("unsent body could not change to admitted origin")
	}
	current := f.origin
	if previous.active != 0 || previous.dispatching != 0 || previous.uploading != 0 || current.uploading != 1 {
		t.Fatalf("upload counters did not move with grant: old %+v, current %+v", previous, current)
	}
	reserved := c.activeBytes
	f.headers()
	if current.active != 1 || current.uploading != 0 || c.activeBytes != reserved {
		t.Fatal("early headers lost the upload charge or retained origin occupancy")
	}
	f.uploadDone()
	f.finish()
	f.uploadDone()
	if current.uploading != 0 || current.dispatching != 0 {
		t.Fatalf("late body release double charged the origin: %+v", current)
	}
	checkFlowDrained(t, c)
}
