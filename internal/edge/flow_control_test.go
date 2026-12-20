package edge

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func fixedFlowControl(window, capacity int) *edgeFlowControl {
	return &edgeFlowControl{window: window, capacity: capacity, queueLimit: capacity, budgetBytes: int64(capacity) * (edgeFlowWorkingSet + edgeWaiterBytes), nextSample: time.Now().Add(time.Hour)}
}

func requireEdgeFlow(t *testing.T, c *edgeFlowControl, tenant string) *edgeFlow {
	t.Helper()
	f, err := c.acquire(t.Context(), tenant)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func waitForFlowQueue(t *testing.T, c *edgeFlowControl, n int) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		c.mu.Lock()
		queued := c.queued
		c.mu.Unlock()
		if queued == n {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("queue never reached %d requests", n)
}

func checkFlowDrained(t *testing.T, c *edgeFlowControl) {
	t.Helper()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.queued != 0 || c.active != 0 || len(c.running) != 0 || c.dispatching != 0 || len(c.owners) != 0 || c.ready.Len() != 0 || c.cacheBytes != 0 || c.activeBytes != 0 {
		t.Fatalf("leaked work: queued=%d active=%d responses=%d dispatching=%d owners=%d", c.queued, c.active, len(c.running), c.dispatching, len(c.owners))
	}
}

func TestEdgeFlowRotateOwnersAndPreserveFIFO(t *testing.T) {
	c := fixedFlowControl(1, 12)
	first := requireEdgeFlow(t, c, "a")
	grants := make(chan int, 5)
	var wg sync.WaitGroup
	for i, owner := range []string{"a", "a", "a", "b", "c"} {
		wg.Go(func() {
			f, err := c.acquire(t.Context(), owner)
			if err != nil {
				t.Error(err)
				return
			}
			grants <- i
			f.finish()
		})
		waitForFlowQueue(t, c, i+1)
	}
	first.finish()
	wg.Wait()
	close(grants)
	for _, want := range []int{0, 3, 4, 1, 2} {
		if got, ok := <-grants; !ok || got != want {
			t.Fatalf("grant %d want %d", got, want)
		}
	}
	checkFlowDrained(t, c)
}

func TestEdgeFlowCancelGrantRace(t *testing.T) {
	c := fixedFlowControl(1, 10)
	for range 100 {
		first := requireEdgeFlow(t, c, "a")
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() {
			defer close(done)
			f, err := c.acquire(ctx, "b")
			if err == nil {
				f.finish()
			} else if !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()
		waitForFlowQueue(t, c, 1)
		cancel()
		first.finish()
		<-done
		checkFlowDrained(t, c)
	}
}

func TestEdgeFlowSlowResponseReturnsDispatchBeforeWrite(t *testing.T) {
	c := fixedFlowControl(1, 3)
	first := requireEdgeFlow(t, c, "a")
	obs := &edgeProxyObservation{}
	w := newEdgeProxyObservationResponseWriter(httptest.NewRecorder(), time.Now(), obs)
	w.flow = first
	w.WriteHeader(http.StatusEarlyHints)
	if c.dispatching != 1 {
		t.Fatal("informational response released work")
	}
	w.WriteHeader(http.StatusOK)
	first.beginWrite()
	if countSlowResponses(c, time.Now().Add(time.Second)) != 1 {
		t.Fatal("blocked write invisible until completion")
	}
	w.addResponseWriteDuration(time.Second)
	other := requireEdgeFlow(t, c, "b")
	if countSlowResponses(c, time.Now().Add(time.Second)) != 0 || c.active != 2 || c.dispatching != 1 || obs.SlowWrites != 1 || obs.MaxResponseWrite != time.Second {
		t.Fatal("slow stream lost its resource charge or held dispatch")
	}
	other.finish()
	first.finish()
	checkFlowDrained(t, c)
}

func TestEdgeFlowPressureRecovery(t *testing.T) {
	r := edgeFlowResources{memoryLimit: 128 << 20, memoryUsed: 32 << 20, descriptorLimit: 512, descriptorUsed: 24}
	c := &edgeFlowControl{sample: func() edgeFlowResources { return r }}
	first := requireEdgeFlow(t, c, "a")
	first.headers()
	capacity := c.capacity
	r.memoryUsed = 120 << 20
	c.nextSample = time.Time{}
	if _, err := c.acquire(t.Context(), "b"); !errors.Is(err, errEdgeBusy) {
		t.Fatal("memory pressure admitted new work")
	}
	r.memoryUsed = 32 << 20
	r.descriptorUsed = 500
	c.nextSample = time.Time{}
	if _, err := c.acquire(t.Context(), "b"); !errors.Is(err, errEdgeBusy) {
		t.Fatal("descriptor pressure admitted new work")
	}
	r.descriptorUsed = 24
	c.nextSample = time.Time{}
	other := requireEdgeFlow(t, c, "b")
	if c.capacity < capacity || c.rejected != 2 {
		t.Fatalf("insufficient recovery capacity=%d rejected=%d", c.capacity, c.rejected)
	}
	other.finish()
	first.finish()
	checkFlowDrained(t, c)
}

func TestEdgeFlowBurstAccounting(t *testing.T) {
	for _, n := range []int{100, 1000, 10000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			c := fixedFlowControl(32, 128)
			start := make(chan struct{})
			var wg sync.WaitGroup
			var served, busy atomic.Int64
			for i := range n {
				wg.Go(func() {
					<-start
					f, err := c.acquire(t.Context(), fmt.Sprint(i%16))
					if errors.Is(err, errEdgeBusy) {
						busy.Add(1)
						return
					}
					if err != nil {
						t.Error(err)
						return
					}
					f.headers()
					runtime.Gosched()
					f.finish()
					served.Add(1)
				})
			}
			close(start)
			wg.Wait()
			checkFlowDrained(t, c)
			if served.Load() == 0 || served.Load()+busy.Load() != int64(n) || int64(c.rejected) != busy.Load() {
				t.Fatal("unaccounted work")
			}
			t.Logf("dispatch attempts=%d admitted=%d overload=%d", n, served.Load(), busy.Load())
		})
	}
}

func TestEdgeFlowRejectsBeforeReadingOrSendingPost(t *testing.T) {
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { calls.Add(1) }))
	defer origin.Close()
	s, logs := recoveryService(t, recoveryConfig(t), origin.URL)
	s.flows.nextSample = time.Now().Add(time.Hour)
	r, body := recoveryRequest([]byte(`{"input":"test"}`), "text/event-stream", "application/json")
	w := httptest.NewRecorder()
	s.ProxyHandler().ServeHTTP(w, r)
	if w.Code != 503 || w.Header().Get("Retry-After") == "" || calls.Load() != 0 {
		t.Fatalf("overload status=%d origin=%d", w.Code, calls.Load())
	}
	if body.n.Load() != 0 || w.Header().Get("Cache-Control") != "no-store" {
		t.Fatalf("rejection consumed %d bytes or was cacheable", body.n.Load())
	}
	if recoverySummary(t, logs)["edge_capacity_rejected"] != true {
		t.Fatal("missing rejection evidence")
	}
	recoveryNoReservation(t, s)
	checkFlowDrained(t, &s.flows)
}

func TestEdgeFlowClientProtocolTrustAndLabels(t *testing.T) {
	s := &Service{}
	s.Config.CaddyEnabled = true
	r := httptest.NewRequest("GET", "https://example.invalid/", nil)
	r.Header.Set(edgeClientProtocolHeader, "HTTP/3.0")
	if s.clientProtocol(r) != "unknown" {
		t.Fatal("remote client selected a protocol label")
	}
	r.RemoteAddr = "127.0.0.1:31415"
	if s.clientProtocol(r) != "HTTP/3.0" {
		t.Fatal("lost public protocol")
	}
	s.flows.observeProtocol(s.clientProtocol(r))
	s.flows.observeProtocol("untrusted")
	var out bytes.Buffer
	s.flows.writeMetrics(&out)
	if !strings.Contains(out.String(), `fugue_edge_client_requests_total{protocol="h3"} 1`) || strings.Contains(out.String(), "untrusted") {
		t.Fatal(out.String())
	}
}

func TestEdgeFlowBorrowAndReturnToCompetitor(t *testing.T) {
	c := fixedFlowControl(8, 8)
	var held []*edgeFlow
	for range 8 {
		held = append(held, requireEdgeFlow(t, c, "a"))
	}
	grants := make(chan *edgeFlow, 2)
	for i, owner := range []string{"a", "b"} {
		go func() {
			f, err := c.acquire(t.Context(), owner)
			if err != nil {
				t.Error(err)
			}
			grants <- f
		}()
		waitForFlowQueue(t, c, i+1)
	}
	held[0].finish()
	held = held[1:]
	first := <-grants
	if first == nil || first.owner.name != "b" {
		t.Fatal("borrowed permits starved a new tenant")
	}
	first.finish()
	second := <-grants
	if second == nil || second.owner.name != "a" {
		t.Fatal("idle permit was not lent back")
	}
	second.finish()
	for _, f := range held {
		f.finish()
	}
	checkFlowDrained(t, c)
}

func TestEdgeFlowResamplesWithoutRequestCompletions(t *testing.T) {
	c := fixedFlowControl(1, 8)
	first := requireEdgeFlow(t, c, "first")
	c.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 64 << 20} }
	c.nextSample = time.Now().Add(20 * time.Millisecond)
	second := requireEdgeFlow(t, c, "second")
	if c.window < 2 || second.wait == 0 {
		t.Fatal("queue did not wake on increased capacity")
	}
	second.finish()
	first.finish()
	checkFlowDrained(t, c)
}

func TestEdgeFlowCachePressurePreservesBody(t *testing.T) {
	c := fixedFlowControl(4, 16)
	c.last.memoryLimit = 64 << 20
	c.budgetBytes = 48 << 20
	first := requireEdgeFlow(t, c, "first")
	if !first.reserveCache(16 << 20) {
		t.Fatal("first cache reservation failed")
	}
	second := requireEdgeFlow(t, c, "second")
	recorder := httptest.NewRecorder()
	w := newEdgeProxyObservationResponseWriter(recorder, time.Now(), &edgeProxyObservation{})
	w.flow = second
	w.maxBytes = 1 << 20
	w.cacheDecision = &edgeHTTPCacheDecision{Cacheable: true}
	for _, part := range []string{"complete", " payload"} {
		if _, err := w.Write([]byte(part)); err != nil {
			t.Fatal(err)
		}
	}
	if recorder.Body.String() != "complete payload" || len(w.body) != 0 || !w.overflow || c.cacheBypasses != 1 {
		t.Fatal("cache pressure changed client data or retained an unusable copy")
	}
	first.finish()
	if !second.reserveCache(1 << 20) {
		t.Fatal("cache reservation not released")
	}
	second.finish()
	checkFlowDrained(t, c)
}

func TestEdgeFlowWorkingSet(t *testing.T) {
	for _, stat := range []string{"inactive_file 101", "inactive_file -3", "inactive_file unknown", "total_inactive_file 65"} {
		if got := edgeWorkingMemory(100, stat, "inactive_file"); got != 100 {
			t.Fatalf("invalid counter %q lowered working set to %d", stat, got)
		}
	}
	if got := edgeWorkingMemory(100, "anon 40\ninactive_file 60\n", "inactive_file"); got != 40 {
		t.Fatal(got)
	}
}

func TestEdgeFlowStreamingReadEvidence(t *testing.T) {
	body := []byte(strings.Repeat("a", 128<<10))
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var got bytes.Buffer
		if _, err := got.ReadFrom(r.Body); err != nil || !bytes.Equal(got.Bytes(), body) {
			t.Error("streamed body incomplete")
		}
	}))
	defer origin.Close()
	s, logs := recoveryService(t, recoveryConfig(t), origin.URL)
	r, _ := recoveryRequest(body, "application/json", "application/octet-stream")
	r.ContentLength = -1
	r.TransferEncoding = []string{"chunked"}
	w := httptest.NewRecorder()
	s.ProxyHandler().ServeHTTP(w, r)
	fact := recoverySummary(t, logs)
	if w.Code != 200 || fact["request_body_buffered"] == true || fact["request_body_read_bytes"] != float64(len(body)) || fact["read_calls"] == nil || fact["body_read_block_ms"] == nil || fact["file_write_ms"] != nil {
		t.Fatalf("streaming request missing timings or reported as disk buffered: %v", fact)
	}
	checkFlowDrained(t, &s.flows)
}

// A completion between samples is not proof that the exhausted resource
// recovered. Replenishing from stale usage can sustain overload indefinitely.
func TestEdgeFlowPressureRequiresFreshHeadroom(t *testing.T) {
	for _, resource := range []string{"memory", "descriptors"} {
		t.Run(resource, func(t *testing.T) {
			healthy := edgeFlowResources{memoryLimit: 128 << 20, memoryUsed: 32 << 20, descriptorLimit: 512, descriptorUsed: 24}
			sample := healthy
			c := &edgeFlowControl{sample: func() edgeFlowResources { return sample }}
			one := requireEdgeFlow(t, c, "one")
			two := requireEdgeFlow(t, c, "two")
			one.headers()
			two.headers()
			if resource == "memory" {
				sample.memoryUsed = 96 << 20
			} else {
				sample.descriptorUsed = 384
			}
			c.nextSample = time.Time{}
			if _, err := c.acquire(t.Context(), "new"); !errors.Is(err, errEdgeBusy) {
				t.Fatal("admitted while exhausted")
			}
			one.finish()
			if f, err := c.acquire(t.Context(), "other"); !errors.Is(err, errEdgeBusy) {
				if f != nil {
					f.finish()
				}
				t.Fatal("admitted on a stale exhausted resource sample after a completion")
			}
			sample = healthy
			c.nextSample = time.Time{}
			requireEdgeFlow(t, c, "recovered").finish()
			two.finish()
			checkFlowDrained(t, c)
		})
	}
}

// This is a resource model, not a network throughput benchmark. Hold every
// response open at the same time and leave one tenant free to start uploads.
func TestEdgeFlowScalesWithBudget(t *testing.T) {
	for _, n := range []int{100, 1000, 10000} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			// Only grow the available process resources. No per-session or
			// per-workload concurrency setting changes between test cases.
			resources := edgeFlowResources{
				memoryLimit:     int64(n) * 2 * edgeFlowWorkingSet,
				descriptorLimit: int64(n) * 6,
			}
			c := &edgeFlowControl{sample: func() edgeFlowResources { return resources }}
			open := make([]*edgeFlow, 0, n)
			for i := range n {
				f := requireEdgeFlow(t, c, "downloads")
				f.headers()
				f.beginWrite()
				open = append(open, f)
				resources.memoryUsed += edgeFlowWorkingSet
				resources.descriptorUsed += 3
				if i%100 == 99 {
					c.nextSample = time.Time{}
				}
			}
			// Advance only the sample time. No real downloads or sockets
			// are allocated by this scheduler test.
			now := time.Now().Add(2 * edgeFlowSampleInterval)
			c.refreshLocked(now)
			if countSlowResponses(c, now) != n || c.active != n || c.dispatching != 0 {
				t.Fatalf("active=%d dispatching=%d slow=%d", c.active, c.dispatching, countSlowResponses(c, now))
			}
			post := requireEdgeFlow(t, c, "upload")
			if post.wait != 0 {
				t.Fatalf("unrelated upload queued for %v", post.wait)
			}
			t.Logf("simultaneous open responses=%d capacity=%d dispatch window=%d upload wait=%v", n, c.capacity, c.window, post.wait)
			post.finish()
			for _, f := range open {
				f.finish()
			}
			checkFlowDrained(t, c)
		})
	}
}

type blockedResponseWriter struct {
	*httptest.ResponseRecorder
	started chan struct{}
	release chan struct{}
	once    sync.Once
}

func (w *blockedResponseWriter) Write(p []byte) (int, error) {
	w.once.Do(func() {
		close(w.started)
		<-w.release
	})
	return w.ResponseRecorder.Write(p)
}

func TestEdgeFlowDispatchUsesRouteOwnerAcrossAliases(t *testing.T) {
	var calls atomic.Int32
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		_, _ = w.Write([]byte("from origin"))
	}))
	defer origin.Close()
	s, _ := recoveryService(t, recoveryConfig(t), origin.URL)
	b, _ := s.Bundle()
	route := b.Routes[0]
	route.Hostname = "download.example.test"
	route.TenantID = "owner-a"
	b.Routes[0] = route
	route.Hostname = "alias.example.test"
	b.Routes = append(b.Routes, route)
	route.Hostname = "upload.example.test"
	route.TenantID = "owner-b"
	route.AppID = "isolated"
	b.Routes = append(b.Routes, route)
	b.Version = "multi-owner"
	s.recordSyncSuccess(b, "", time.Now().UTC(), false)
	c := &s.flows
	c.window, c.capacity, c.queueLimit, c.budgetBytes = 4, 12, 4, 2<<20
	c.nextSample = time.Now().Add(time.Hour)
	handler := s.ProxyHandler()
	slow := &blockedResponseWriter{
		ResponseRecorder: httptest.NewRecorder(), started: make(chan struct{}), release: make(chan struct{}),
	}
	var wg sync.WaitGroup
	defer func() {
		close(slow.release)
		wg.Wait()
		checkFlowDrained(t, c)
	}()
	wg.Go(func() { handler.ServeHTTP(slow, httptest.NewRequest("GET", "http://download.example.test/file", nil)) })
	select {
	case <-slow.started:
	case <-time.After(2 * time.Second):
		t.Fatal("download did not reach downstream write")
	}
	var held []*edgeFlow
	defer func() {
		for _, f := range held {
			f.finish()
		}
	}()
	for range 2 {
		f := requireEdgeFlow(t, c, "owner-a")
		f.readStarted.Store(int64(time.Since(edgeFlowEpoch)) + 1)
		f.setSlowUploadLocked(true)
		held = append(held, f)
	}
	for _, tc := range []struct {
		host string
		code int
	}{{"alias", 503}, {"upload", 200}} {
		req := httptest.NewRequest("POST", "http://"+tc.host+".example.test/tasks", strings.NewReader("test"))
		req.Header.Set("X-Fugue-Tenant-ID", "made-up")
		ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
		defer cancel()
		req = req.WithContext(ctx)
		w := httptest.NewRecorder()
		handler.ServeHTTP(w, req)
		if w.Code != tc.code {
			t.Fatalf("host=%s status=%d want=%d", tc.host, w.Code, tc.code)
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("expected download and independent upload only, got %d origin calls", calls.Load())
	}
}

func countSlowResponses(c *edgeFlowControl, now time.Time) int {
	_, blocked := c.stalledLocked(now, false)
	return blocked
}

func TestEdgeFlowNodeBudgetAcrossContainers(t *testing.T) {
	const mib = 1 << 20
	r := edgeFlowResources{memoryLimit: 1024 * mib, memoryUsed: 40 * mib}
	r.nodeTotal, r.nodeAvailable = nodeMemory("MemTotal: 983040 kB\nMemFree: 512 kB\nMemAvailable: 126976 kB\n")
	if got := r.memoryHeadroom(); got != 32*mib {
		t.Fatalf("shared node with 124 MiB available: headroom=%d", got)
	}
	c := &edgeFlowControl{sample: func() edgeFlowResources { return r }}
	f := requireEdgeFlow(t, c, "retained")
	f.headers()
	if int64(c.capacity)*edgeFlowWorkingSet+int64(c.queueLimit)*edgeWaiterBytes != 32*mib || f.reserveCache(17*mib) {
		t.Fatal("node headroom did not bound requests and optional cache")
	}
	r.nodeAvailable = 58 * mib
	c.nextSample = time.Time{}
	if _, err := c.acquire(t.Context(), "new"); !errors.Is(err, errEdgeBusy) || c.active != 1 || f.reserveCache(1) {
		t.Fatal("sibling memory pressure admitted new work, evicted a response or allowed cache growth")
	}
	r.nodeAvailable = 124 * mib
	c.nextSample = time.Time{}
	requireEdgeFlow(t, c, "new").finish()
	f.finish()
	checkFlowDrained(t, c)
	for _, info := range []string{"", "MemTotal: 100 kB", "MemTotal: 1 kB\nMemAvailable: 10 kB", "MemTotal: 9 kB\nMemAvailable: -1 kB", "MemTotal: 9 kB\nMemAvailable: 1 KiB"} {
		total, _ := nodeMemory(info)
		if total != 0 {
			t.Fatalf("malformed node sample accepted %q", info)
		}
	}
}

func TestEdgeFlowSlowReadProtectsOtherTenants(t *testing.T) {
	c := fixedFlowControl(4, 32)
	first := requireEdgeFlow(t, c, "slow")
	second := requireEdgeFlow(t, c, "slow")
	for _, f := range []*edgeFlow{first, second} {
		f.readStarted.Store(int64(time.Since(edgeFlowEpoch)) + 1)
	}
	later := time.Now().Add(time.Second)
	reads, writes := c.stalledLocked(later, true)
	if reads != 2 || writes != 0 || first.owner.slowUploads != 2 || c.dispatching != 2 || c.canGrant(first.owner) {
		t.Fatalf("stalled uploads should keep permits and yield the remainder: %d/%d", reads, writes)
	}
	next := make(chan *edgeFlow, 1)
	go func() {
		f, err := c.acquire(t.Context(), "slow")
		if err != nil {
			t.Error(err)
		}
		next <- f
	}()
	waitForFlowQueue(t, c, 1)
	other := requireEdgeFlow(t, c, "independent")
	if other.wait != 0 || c.dispatching != 3 {
		t.Fatal("other owner lost free dispatch capacity")
	}
	first.headers()
	queued := <-next
	if queued == nil || first.owner.slowUploads != 1 {
		t.Fatal("headers did not release exactly one blocked charge")
	}
	second.readStarted.Store(0)
	c.stalledLocked(later, true)
	if first.owner.slowUploads != 0 {
		t.Fatal("read recovery left a stale charge")
	}
	for _, f := range []*edgeFlow{first, second, other, queued} {
		f.finish()
	}
	checkFlowDrained(t, c)
}

func TestEdgeFlowRequestProfilesAndRemainingTime(t *testing.T) {
	start := time.Now()
	ctx, cancel := context.WithDeadline(t.Context(), start.Add(8*time.Second))
	defer cancel()
	for _, tc := range []struct {
		length int64
		sse    bool
		cost   int64
		wait   time.Duration
	}{
		{0, false, 64 << 10, time.Second},
		{40 << 10, false, 128 << 10, 4 * time.Second},
		{40 << 10, true, 128 << 10, 10 * time.Second},
		{-1, true, 256 << 10, 10 * time.Second},
		{2 << 20, false, 256 << 10, 4 * time.Second},
	} {
		r := httptest.NewRequest(http.MethodPost, "/", nil)
		r.ContentLength = tc.length
		if tc.sse {
			r.Header.Set("Accept", "text/event-stream")
		}
		q := requestFlow(r)
		if q.bytes != tc.cost || q.wait != tc.wait || q.waitUntil(ctx, start).Sub(start) != min(tc.wait, 2*time.Second) {
			t.Errorf("length %d, stream %t: %+v", tc.length, tc.sse, q)
		}
	}
}

func TestEdgeFlowSampledBurstAndRecovery(t *testing.T) {
	const mib = 1 << 20
	r := edgeFlowResources{memoryLimit: 128 * mib, memoryUsed: 70 * mib, nodeTotal: 960 * mib, nodeAvailable: 97 * mib, descriptorLimit: 8192, descriptorUsed: 24}
	c := &edgeFlowControl{sample: func() edgeFlowResources { return r }}
	var open []*edgeFlow
	q := flowRequest{bytes: edgeStreamBytes}
	for range 300 {
		f, err := c.acquireRequest(t.Context(), "one", q)
		if errors.Is(err, errEdgeBusy) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		open = append(open, f)
	}
	t.Logf("97 MiB available, active streams=%d, queue slots=%d, budget=%d bytes", len(open), c.queueLimit, c.budgetBytes)
	if len(open) < 100 || len(open) >= 300 || c.reservedLocked() > r.memoryHeadroom() || !open[len(open)-1].preferPeer() {
		t.Fatal("node capacity did not bound the burst or signal pressure")
	}
	c.nextSample = time.Time{}
	if f, err := c.acquireRequest(t.Context(), "two", q); !errors.Is(err, errEdgeBusy) || f != nil {
		t.Fatal("unchanged memory sample multiplied the budget")
	}
	r.containerLimit, r.containerUsed = 128*mib, 100*mib
	c.nextSample = time.Time{}
	if c.relayCapacity(time.Now()) != 0 || c.admissionLimit(time.Now()) != flowProcessMemory || c.active != len(open) {
		t.Fatal("container pressure accepted new work or evicted active streams")
	}
	r.containerUsed = 70 * mib
	r.nodeAvailable = 180 * mib
	c.nextSample = time.Time{}
	other, err := c.acquireRequest(t.Context(), "two", q)
	if err != nil || other.wait != 0 {
		t.Fatal("fresh headroom did not restore service", err)
	}
	other.finish()
	for _, f := range open {
		f.finish()
	}
	checkFlowDrained(t, c)
}

func TestProxyBuffersBoundedAndCleared(t *testing.T) {
	b := make(edgeProxyBuffers, 1)
	used := b.Get()
	used[0], used[len(used)-1] = 99, 1
	b.Put(used[:1])
	b.Put(make([]byte, edgeCopyBufferSize))
	next := b.Get()
	if len(b) != 0 || &next[0] != &used[0] || !bytes.Equal(next, make([]byte, edgeCopyBufferSize)) {
		t.Fatal("reused buffer leaked content or retained excess capacity")
	}
}

func TestEdgeFlowEventStreamsLeaveUploadHeadroom(t *testing.T) {
	for _, size := range []int64{edgeFlowWorkingSet, eventBufferBytes} {
		c := fixedFlowControl(8, 128)
		c.streamBytes = size
		c.budgetBytes = int64(c.capacity)*size + int64(c.queueLimit)*edgeWaiterBytes
		var active []*edgeFlow
		for range c.capacity {
			f, err := c.acquireRequest(t.Context(), "events", flowRequest{bytes: size, steady: size, responseOnly: true})
			if err != nil {
				var rejection *flowRejection
				if !errors.As(err, &rejection) || rejection.Limit != flowBurstReserve {
					t.Fatalf("size %d, rejected by %v with %d streams", size, err, len(active))
				}
				break
			}
			active = append(active, f)
			f.headers()
		}
		if c.active == 0 || c.active == c.capacity || c.queued != 0 {
			t.Fatalf("headroom not preserved, active %d queued %d", c.active, c.queued)
		}
		for _, tenant := range []string{"events", "another"} {
			upload, err := c.acquireRequest(t.Context(), tenant, flowRequest{bytes: edgeLargeUploadBytes})
			if err != nil {
				t.Fatalf("upload blocked by event streams on %q: %v", tenant, err)
			}
			upload.finish()
		}
		for _, f := range active {
			f.finish()
		}
		checkFlowDrained(t, c)
	}
}

func TestEdgeFlowRefreshDoesNotReserveLiveStreamMemoryForEmptyQueue(t *testing.T) {
	const limit = 32 << 20
	usage := edgeFlowResources{memoryLimit: limit, memoryUsed: 4 << 20}
	c := &edgeFlowControl{
		streamBytes: eventBufferBytes,
		sample:      func() edgeFlowResources { return usage },
	}
	download := flowRequest{bytes: eventBufferBytes, steady: eventBufferBytes, responseOnly: true}
	for range 128 {
		f, err := c.acquireRequest(t.Context(), "reader", download)
		if err != nil {
			t.Fatal("expected steady downloads", err)
		}
		f.headers()
		defer f.finish()
	}

	// The new sample includes every download. The remaining two buffers
	// fit one upload, but cannot also fund an unused queue.
	upload := flowRequest{bytes: 2 * eventBufferBytes, steady: eventBufferBytes}
	usage.memoryUsed = limit - limit/4 - upload.bytes
	c.nextSample = time.Time{}
	f, err := c.acquireRequest(t.Context(), "writer", upload)
	if err != nil {
		t.Fatalf("idle queue displaced upload, active=%d capacity=%d queue=%d available=%d: %v", c.active, c.capacity, c.queueLimit, c.availableBytesLocked(), err)
	}
	defer f.finish()
	if c.reservedLocked() != c.budgetBytes || c.availableBytesLocked() != 0 {
		t.Fatal("admission did not retain the process safety margin")
	}
	if next, err := c.acquireRequest(t.Context(), "another", upload); next != nil || !errors.Is(err, errEdgeBusy) {
		t.Fatal("overcommitted a second upload on the same sample")
	}
}

func TestEdgeFlowPressureRetainsPreviousQueueCharge(t *testing.T) {
	const limit = 32 << 20
	r := edgeFlowResources{memoryLimit: limit, memoryUsed: limit - limit/4 - edgeFlowWorkingSet}
	c := &edgeFlowControl{
		sample: func() edgeFlowResources { return r },
		// A capacity reduction leaves two prior reservations outstanding.
		queued: 2, idleBytes: r.memoryUsed - 2*edgeWaiterBytes,
	}
	c.refreshLocked(time.Now())
	if c.queueLimit >= c.queued || c.availableBytesLocked() != edgeFlowWorkingSet {
		t.Fatalf("retained queue allowance was lost or multiplied, limit=%d available=%d", c.queueLimit, c.availableBytesLocked())
	}
	if c.capacity != 1 {
		t.Fatalf("room for a single dispatch, got capacity %d", c.capacity)
	}
}

func TestEdgeFlowQueuedReadCannotConsumeNewUploadReserve(t *testing.T) {
	c := fixedFlowControl(1, 128)
	current := requireEdgeFlow(t, c, "client")
	queued := make(chan *edgeFlow, 1)
	go func() {
		f, _ := c.acquireRequest(t.Context(), "client", flowRequest{bytes: edgeStreamBytes, wait: 5 * time.Second, responseOnly: true})
		queued <- f
	}()
	waitForFlowQueue(t, c, 1)
	c.mu.Lock()
	// A fresh sample reduced the remaining working budget between
	// queuing and the first response. The old flow remains active.
	before := c.budgetBytes
	c.budgetBytes -= c.availableBytesLocked() - edgeLargeUploadBytes
	c.mu.Unlock()
	current.headers()
	upload, err := c.acquireRequest(t.Context(), "client", flowRequest{bytes: edgeLargeUploadBytes})
	if err != nil {
		t.Fatal("a queued long read consumed the space needed by an upload")
	}
	c.mu.Lock()
	c.budgetBytes = before
	c.mu.Unlock()
	upload.finish()
	if next := <-queued; next == nil {
		t.Fatal("the deferred read was not admitted when headroom returned")
	} else {
		next.finish()
	}
	current.finish()
	checkFlowDrained(t, c)
}
