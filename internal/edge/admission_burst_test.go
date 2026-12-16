package edge

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// Exercise the Worker with one CPU and a slow origin. No response headers
// can return until the whole burst has reached the origin exactly once.
func TestEdgeColdStreamBurst(t *testing.T) {
	const n = 300
	previous := runtime.GOMAXPROCS(1)
	defer runtime.GOMAXPROCS(previous)
	body := bytes.Repeat([]byte("x"), 40<<10)
	start := make(chan struct{})
	heads := make(chan struct{})
	end := make(chan struct{})
	var arrived, flushed, complete atomic.Int32
	var ids sync.Map
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if size, err := io.Copy(io.Discard, r.Body); err != nil || size != int64(len(body)) {
			t.Errorf("origin request %d bytes: %v", size, err)
			return
		}
		if id := r.Header.Get("Idempotency-Key"); id == "" {
			t.Error("missing request identity")
		} else if _, duplicate := ids.LoadOrStore(id, true); duplicate {
			t.Error("duplicate upstream request")
		}
		arrived.Add(1)
		<-heads
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		flushed.Add(1)
		<-end
		fmt.Fprint(w, "data: last\n\n")
	}))
	defer origin.Close()
	cfg := recoveryConfig(t)
	cfg.RequestBodyBufferReserveBytes = 0
	s, _ := recoveryService(t, cfg, origin.URL)
	s.Logger = nil
	s.flows.sample = func() edgeFlowResources {
		return edgeFlowResources{
			memoryLimit: 128 << 20, memoryUsed: 48 << 20, nodeTotal: 960 << 20, nodeAvailable: 180 << 20,
			descriptorLimit: 8192, descriptorUsed: 48,
		}
	}
	proxy := s.ProxyHandler()
	var wg sync.WaitGroup
	for i := range n {
		wg.Go(func() {
			r, _ := recoveryRequest(body, "text/event-stream", "application/json")
			r.Header.Set("Idempotency-Key", fmt.Sprintf("burst-%d", i))
			w := httptest.NewRecorder()
			<-start
			proxy.ServeHTTP(w, r)
			if w.Code == 200 && w.Body.String() == "data: first\n\ndata: last\n\n" {
				complete.Add(1)
			}
		})
	}
	started := time.Now()
	close(start)
	wait := func(done func() bool) {
		deadline := time.Now().Add(6 * time.Second)
		for !done() && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
	}
	wait(func() bool { return arrived.Load() == n })
	before := arrived.Load()
	t.Logf("waiting for headers %d/%d after %v", before, n, time.Since(started))
	close(heads)
	wait(func() bool {
		s.flows.mu.Lock()
		defer s.flows.mu.Unlock()
		return flushed.Load() >= before && s.flows.dispatching == 0
	})
	s.flows.mu.Lock()
	active, dispatching := s.flows.active, s.flows.dispatching
	s.flows.mu.Unlock()
	close(end)
	wg.Wait()
	if before != n || arrived.Load() != n || active != n || dispatching != 0 || complete.Load() != n || s.flows.rejected != 0 {
		t.Fatalf("pre-header=%d upstream=%d streams=%d dispatching=%d complete=%d rejected=%d", before, arrived.Load(), active, dispatching, complete.Load(), s.flows.rejected)
	}
	checkFlowDrained(t, &s.flows)
	recoveryNoReservation(t, s)
}
