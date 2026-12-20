package edge

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"runtime/debug"
	"runtime/metrics"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Only work up to the final response headers occupies the dispatch window.
// Streaming responses still count against process resources until completion.
// Queues are keyed by the route owner, never a client-supplied header or host.
type edgeFlowControl struct {
	// Per-stream proxy buffer, zero when the Worker owns the public socket.
	streamBytes                              int64
	transferPath, node                       string
	originReductions                         uint64
	recoverWindow                            bool
	dispatchLimit                            flowLimit
	mu                                       sync.Mutex
	owners                                   map[string]*edgeFlowOwner
	running                                  map[*edgeFlow]struct{}
	ready                                    list.List // owners with queued work, in round-robin order
	active, dispatching, queued              int
	window, capacity, queueLimit             int
	capacityLimit                            flowLimit
	nextSample                               time.Time
	wakeup                                   *time.Timer
	budgetBytes, activeBytes, idleBytes      int64
	cacheBytes                               int64
	copyBytes, pendingBytes                  atomic.Int64
	uploadReleased                           uint64
	rejections                               map[flowLimit]uint64
	cacheBypasses                            uint64
	sample                                   func() edgeFlowResources
	last                                     edgeFlowResources
	admitted, rejected, canceled, slowWrites uint64
	wait, blocked                            time.Duration
	protocols                                [4]uint64
}

type edgeFlowOwner struct {
	origins             map[string]*originPressure
	name                string
	active, dispatching int
	slowUploads         int
	waiters             list.List
	turn                *list.Element
}

type edgeFlow struct {
	originKey    string
	origin       *originPressure
	control      *edgeFlowControl
	owner        *edgeFlowOwner
	entry        *list.Element
	ready        chan struct{}
	queuedAt     time.Time
	wait         time.Duration
	dispatching  bool
	writeStarted atomic.Int64
	readStarted  atomic.Int64
	slowUpload   bool
	responseOnly bool
	pendingBytes int64
	cacheBytes   int64
	cost         int64
	steady       int64
}

type edgeFlowResources struct {
	pressure                                                 resourcePressure
	memoryLimit, memoryUsed, descriptorLimit, descriptorUsed int64
	nodeTotal, nodeAvailable                                 int64
	containerLimit, containerUsed                            int64
}

const (
	edgeFlowSampleInterval = time.Second
	edgeWaiterBytes        = 32 << 10
	edgeSlowWrite          = 250 * time.Millisecond
	// Minimum reservation for headers, transport buffers and proxy copy.
	// Disk-backed uploads and long streams need more room than bodyless reads.
	edgeFlowWorkingSet   = 64 << 10
	edgeStreamBytes      = 128 << 10
	edgeLargeUploadBytes = 256 << 10
)

var errEdgeBusy = errors.New("edge resource pressure")

// Monotonic stamps let the sampler detect writes that have not returned,
// without allocating a timer or a goroutine for each response chunk.
var edgeFlowEpoch = time.Now()

func (f *edgeFlow) beginWrite() {
	if f != nil {
		f.writeStarted.Store(int64(time.Since(edgeFlowEpoch)) + 1)
	}
}

func (c *edgeFlowControl) stalledLocked(now time.Time, apply bool) (reads, writes int) {
	cutoff := int64(now.Sub(edgeFlowEpoch)-edgeSlowWrite) + 1
	for f := range c.running {
		read := f.readStarted.Load()
		blocked := f.dispatching && read > 0 && read <= cutoff
		if blocked {
			reads++
		}
		if apply {
			f.setSlowUploadLocked(blocked)
		}
		if start := f.writeStarted.Load(); start > 0 && start <= cutoff {
			writes++
		}
	}
	return reads, writes
}

func (f *edgeFlow) setSlowUploadLocked(blocked bool) {
	if f.slowUpload == blocked {
		return
	}
	f.slowUpload = blocked
	if blocked {
		f.owner.slowUploads++
	} else {
		f.owner.slowUploads--
	}
}

// MemAvailable includes reclaimable pages. MemFree alone would throttle
// healthy machines after a large buffered upload. A missing pair is unknown.
func nodeMemory(info string) (total, available int64) {
	available = -1
	for line := range strings.SplitSeq(info, "\n") {
		key, raw, found := strings.Cut(line, ":")
		if !found || (key != "MemTotal" && key != "MemAvailable") {
			continue
		}
		fields := strings.Fields(raw)
		if len(fields) != 2 || fields[1] != "kB" {
			return 0, 0
		}
		n, err := strconv.ParseUint(fields[0], 10, 53)
		if err != nil {
			return 0, 0
		}
		if key == "MemTotal" {
			total = int64(n) << 10
		} else {
			available = int64(n) << 10
		}
	}
	if total <= 0 || available < 0 || available > total {
		return 0, 0
	}
	return total, available
}

// A container limit can exceed physical RAM. Leave an emergency margin
// for the node, then share remaining headroom with the TLS proxy and peers.
func (r edgeFlowResources) memoryBudget() (int64, flowLimit) {
	free := r.memoryLimit - r.memoryLimit/4 - r.memoryUsed
	// The Go soft limit does not include e.g. non-reclaimable kernel memory
	// in the cgroup. Both limits must have room, irrespective of their order.
	if r.containerLimit > 0 && r.containerUsed >= 0 {
		free = min(free, r.containerLimit-r.containerLimit/4-r.containerUsed)
	}
	if r.nodeTotal > 0 {
		margin := min(r.nodeTotal/16, 128<<20)
		if node := (r.nodeAvailable - margin) / 2; node < free {
			return max(0, node), flowNodeMemory
		}
	}
	return max(0, free), flowProcessMemory
}

func (r edgeFlowResources) memoryHeadroom() int64 {
	free, _ := r.memoryBudget()
	return free
}

func readResourceValue(path string) int64 {
	raw, err := os.ReadFile(path)
	if err != nil {
		return -1
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64)
	if err != nil {
		return -1
	}
	return v
}

func edgeWorkingMemory(used int64, stat, key string) int64 {
	for line := range strings.SplitSeq(stat, "\n") {
		if raw, ok := strings.CutPrefix(line, key+" "); ok {
			n, err := strconv.ParseInt(raw, 10, 64)
			if err == nil && n >= 0 && n <= used {
				return used - n
			}
		}
	}
	return used
}

func sampleEdgeFlowResources() edgeFlowResources {
	return sampleFlowResourcesAt("/sys/fs/cgroup", true)
}

func sampleFlowResourcesAt(group string, worker bool) edgeFlowResources {
	var r edgeFlowResources
	r.pressure.CPU = stallPercent(group+"/cpu.pressure", "some")
	r.pressure.Disk = stallPercent(group+"/io.pressure", "full")
	if info, err := os.ReadFile("/proc/meminfo"); err == nil {
		r.nodeTotal, r.nodeAvailable = nodeMemory(string(info))
	}
	r.memoryLimit = readResourceValue(group + "/memory.max")
	r.memoryUsed = readResourceValue(group + "/memory.current")
	stat, key := group+"/memory.stat", "inactive_file"
	if worker && (r.memoryLimit <= 0 || r.memoryUsed < 0) {
		r.memoryLimit = readResourceValue("/sys/fs/cgroup/memory/memory.limit_in_bytes")
		r.memoryUsed = readResourceValue("/sys/fs/cgroup/memory/memory.usage_in_bytes")
		stat, key = "/sys/fs/cgroup/memory/memory.stat", "total_inactive_file"
	}
	// Do not permanently close admission after sequential disk buffering
	// has populated reclaimable page cache.
	if r.memoryLimit > 0 && r.memoryUsed > 0 {
		if data, err := os.ReadFile(stat); err == nil {
			r.memoryUsed = edgeWorkingMemory(r.memoryUsed, string(data), key)
		}
	}
	r.containerLimit, r.containerUsed = r.memoryLimit, r.memoryUsed
	if limit := debug.SetMemoryLimit(-1); worker && (limit < math.MaxInt64 || r.memoryLimit <= 0 || r.memoryUsed < 0) {
		r.memoryLimit = limit
		samples := []metrics.Sample{{Name: "/memory/classes/total:bytes"}, {Name: "/memory/classes/heap/released:bytes"}}
		metrics.Read(samples)
		r.memoryUsed = int64(samples[0].Value.Uint64()) - int64(samples[1].Value.Uint64())
	}
	var files syscall.Rlimit
	if syscall.Getrlimit(syscall.RLIMIT_NOFILE, &files) == nil {
		r.descriptorLimit = int64(files.Cur)
		if dir, err := os.Open("/proc/self/fd"); err == nil {
			// Counting names needs neither a sorted listing nor a stat per fd.
			names, readErr := dir.Readdirnames(-1)
			_ = dir.Close()
			if readErr == nil {
				r.descriptorUsed = int64(len(names))
			}
		} else if errors.Is(err, syscall.EMFILE) || errors.Is(err, syscall.ENFILE) {
			r.descriptorUsed = r.descriptorLimit
		}
	}
	return r
}

// Leave a quarter of memory and descriptors for TLS and control traffic.
type flowLimit string

const (
	flowAvailable     flowLimit = ""
	flowNodeMemory    flowLimit = "node_memory"
	flowProcessMemory flowLimit = "process_memory"
	flowDescriptors   flowLimit = "file_descriptors"
	flowOccupied      flowLimit = "active_and_queued"
	flowBurstReserve  flowLimit = "upload_headroom"
	flowQueue         flowLimit = "queue_full"
	flowWait          flowLimit = "queue_deadline"
	flowTooLarge      flowLimit = "request_reservation"
	flowDispatch      flowLimit = "dispatch_window"
)

// Resource samples include allocations already made. Bound new reservations
// by the measured free bytes and all reservations by the process ceiling.
// An exhausted sample closes admission even when an old stream finishes.
func (c *edgeFlowControl) refreshLocked(now time.Time) {
	if now.Before(c.nextSample) {
		return
	}
	if c.sample == nil {
		c.sample = sampleEdgeFlowResources
	}
	r := c.sample()
	r.pressure.readTransfer(c.transferPath, c.node, now)
	for item := c.ready.Front(); item != nil; item = item.Next() {
		first := item.Value.(*edgeFlowOwner).waiters.Front().Value.(*edgeFlow)
		r.pressure.QueueAge = max(r.pressure.QueueAge, now.Sub(first.queuedAt).Milliseconds())
	}
	c.last = r
	c.nextSample = now.Add(edgeFlowSampleInterval)
	if until := r.pressure.expires; !until.IsZero() && until.Before(c.nextSample) {
		c.nextSample = until
	}
	free, limit := r.memoryBudget()
	ceiling := r.memoryLimit - r.memoryLimit/4
	if r.containerLimit > 0 && r.containerUsed >= 0 {
		ceiling = min(ceiling, r.containerLimit-r.containerLimit/4)
	}
	// Memory allocated by running requests is already included in the
	// sample. Do not add their full charge back to every later sample
	// when the observed usage has not actually grown.
	if c.active == 0 && c.queued == 0 {
		c.idleBytes = r.memoryUsed
	}
	usedByWork := min(c.reservedLocked(), max(0, r.memoryUsed-c.idleBytes))
	c.budgetBytes = min(ceiling, usedByWork+free)
	// Size the waiting area from free memory. The budget also includes
	// work already in the sample. Reserving a fraction of those live
	// streams again for empty slots can stall every new upload.
	c.queueLimit = int(min(free/16, 4<<20) / edgeWaiterBytes)
	c.capacity = int(max(0, c.budgetBytes-c.queueBudgetLocked()) / c.streamReservation())
	c.capacityLimit = flowAvailable
	if free < c.streamReservation() {
		c.capacityLimit = limit
		c.capacity = 0
	} else if r.descriptorLimit > 0 {
		files := r.descriptorLimit - r.descriptorLimit/4
		extra := (files - r.descriptorUsed) / 3
		if extra <= 0 {
			c.capacityLimit = flowDescriptors
			c.capacity = 0
		} else {
			c.capacity = min(c.capacity, int(files/3), c.active+int(extra))
		}
	}
	// A smaller sample may already be fully committed. Never promise
	// queue space at the expense of protected memory or existing work.
	c.queueLimit = min(c.queueLimit, c.capacity, int(max(0, c.budgetBytes-c.activeBytes-c.cacheBytes)/edgeWaiterBytes))
	_, slow := c.stalledLocked(now, true)
	c.tuneWindowLocked(slow)
}

func (c *edgeFlowControl) streamReservation() int64 {
	if c.streamBytes > 0 {
		return c.streamBytes
	}
	return edgeFlowWorkingSet
}

func (c *edgeFlowControl) reservedLocked() int64 {
	return c.activeBytes + c.cacheBytes + int64(c.queued)*edgeWaiterBytes
}

func (c *edgeFlowControl) queueBudgetLocked() int64 {
	// Previously queued work remains charged after a smaller sample.
	return int64(max(c.queueLimit, c.queued)) * edgeWaiterBytes
}

func (c *edgeFlowControl) availableBytesLocked() int64 {
	return c.budgetBytes - c.activeBytes - c.cacheBytes - c.queueBudgetLocked()
}

func (c *edgeFlowControl) canGrant(o *edgeFlowOwner) bool {
	if c.dispatching >= c.window || c.active >= c.capacity {
		return false
	}
	return o.slowUploads == 0 || o.dispatching < max(1, c.window-o.slowUploads)
}

// Bodyless event streams can stay open indefinitely. Leave a fraction
// of the current working budget for uploads and short requests, in addition
// to the queue and process safety margins. No request owns this reserve.
func (c *edgeFlowControl) needsHeadroomLocked(f *edgeFlow) bool {
	if !f.responseOnly || c.active == 0 {
		return false
	}
	return c.availableBytesLocked()-f.cost < c.budgetBytes/16
}

func (c *edgeFlowControl) fitsLocked(f *edgeFlow) bool {
	return c.canGrant(f.owner) && f.cost <= c.availableBytesLocked() && !c.originBusyLocked(f)
}

// Use the request's wire shape without reading or retaining the body. The
// waiting budget always leaves time for the origin on a bounded request.
type flowRequest struct {
	steady       int64
	originKey    string
	bytes        int64
	wait         time.Duration
	responseOnly bool
}

func requestFlow(r *http.Request) flowRequest {
	q := flowRequest{bytes: edgeFlowWorkingSet, wait: time.Second}
	sse := edgeRequestWantsSSE(r)
	if edgeRequestIsWebSocket(r) || r.ContentLength < 0 || r.ContentLength > edgeLargeUploadBytes {
		q.bytes = edgeLargeUploadBytes
		q.wait = 4 * time.Second
	} else if r.ContentLength > 0 || sse {
		q.bytes = edgeStreamBytes
		q.wait = 4 * time.Second
	}
	if sse {
		q.wait = 10 * time.Second
		q.responseOnly = r.ContentLength == 0 && !edgeRequestIsWebSocket(r)
	}
	return q
}

func (q flowRequest) waitUntil(ctx context.Context, start time.Time) time.Time {
	wait := q.wait
	if deadline, ok := ctx.Deadline(); ok {
		wait = min(wait, deadline.Sub(start)/4)
	}
	return start.Add(wait)
}

// Steering takes place while the ingress can still afford the client,
// outgoing socket and copy buffers. A hard stop also prohibits relay.
func (f *edgeFlow) preferPeer() bool {
	if f == nil {
		return false
	}
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshLocked(time.Now())
	return f.wait > 0 || c.queued != 0 || c.availableBytesLocked() < max(f.cost, c.budgetBytes/8) ||
		c.dispatching >= c.window || c.active >= c.capacity
}

func (c *edgeFlowControl) relayCapacity(now time.Time) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshLocked(now)
	if c.queued != 0 {
		return 0
	}
	return max(0, min(c.window-c.dispatching, c.capacity-c.active, int(c.availableBytesLocked()/edgeLargeUploadBytes)))
}

// Discovery is for new clients. It needs the global budget, without
// reserving a permit, entering a tenant queue or counting a request.
func (c *edgeFlowControl) admissionLimit(now time.Time) flowLimit {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshLocked(now)
	if c.hasSpaceLocked() {
		return flowAvailable
	}
	if c.capacityLimit != "" {
		return c.capacityLimit
	}
	return flowOccupied
}

func (c *edgeFlowControl) hasSpaceLocked() bool {
	return c.active < c.capacity && c.availableBytesLocked() >= c.streamReservation()
}

func (c *edgeFlowControl) acquire(ctx context.Context, tenant string) (*edgeFlow, error) {
	return c.acquireRequest(ctx, tenant, flowRequest{bytes: edgeFlowWorkingSet, wait: time.Second})
}

func (c *edgeFlowControl) acquireRequest(ctx context.Context, tenant string, q flowRequest) (*edgeFlow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	start := time.Now()
	c.mu.Lock()
	c.refreshLocked(start)
	c.dispatchLocked()
	if err := ctx.Err(); err != nil {
		c.canceled++
		c.mu.Unlock()
		return nil, err
	}
	owner := c.owners[tenant]
	if owner == nil {
		owner = &edgeFlowOwner{name: tenant}
	}
	// Direct streams already include the mux in both charges. A Worker
	// behind the mux needs both buffers until its response finishes,
	// even after the outbound reader releases the upload reservation.
	if q.steady == 0 {
		q.steady = edgeFlowWorkingSet + c.streamBytes
		q.bytes += c.streamBytes
	}
	flow := &edgeFlow{originKey: q.originKey, control: c, owner: owner, cost: q.bytes, responseOnly: q.responseOnly, steady: q.steady}
	// Waiting behind other long streams can fill a tenant's entire queue
	// without bringing admission closer. Leave that queue available.
	if c.needsHeadroomLocked(flow) {
		err := c.rejectLocked(flow, false, start)
		c.mu.Unlock()
		return nil, err
	}
	if c.fitsLocked(flow) && c.firstDispatchableLocked(owner) == nil {
		c.grantLocked(flow)
		c.admitted++
		c.mu.Unlock()
		return flow, nil
	}
	// Queue only work that can run after progress. Keep waiters bounded by
	// both retained memory and descriptors, even if no upstream responds.
	if c.queued >= c.queueLimit || q.wait <= 0 ||
		q.bytes > c.budgetBytes-c.queueBudgetLocked() {
		err := c.rejectLocked(flow, false, start)
		c.mu.Unlock()
		return nil, err
	}
	if owner.turn == nil {
		c.registerLocked(owner)
		owner.turn = c.ready.PushBack(owner)
	}
	flow.ready = make(chan struct{})
	flow.queuedAt = start
	flow.entry = owner.waiters.PushBack(flow)
	c.queued++
	c.scheduleLocked()
	c.mu.Unlock()

	timer := time.NewTimer(time.Until(q.waitUntil(ctx, start)))
	defer timer.Stop()
	var err error
	select {
	case <-flow.ready:
	case <-ctx.Done():
		err = ctx.Err()
	case <-timer.C:
		err = errEdgeBusy
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	flow.wait = time.Since(start)
	c.wait += flow.wait
	if ctx.Err() != nil {
		err = ctx.Err()
	}
	if err == nil {
		c.admitted++
		return flow, nil
	}
	if err == errEdgeBusy {
		err = c.rejectLocked(flow, true, start)
	} else {
		c.canceled++
	}
	if flow.entry != nil {
		c.dequeueLocked(flow)
	} else {
		// Grant raced cancellation. Return both permissions exactly once.
		c.releaseLocked(flow)
	}
	c.dispatchLocked()
	return nil, err
}

func (c *edgeFlowControl) dequeueLocked(f *edgeFlow) {
	o := f.owner
	o.waiters.Remove(f.entry)
	f.entry = nil
	c.queued--
	if o.waiters.Len() == 0 {
		c.ready.Remove(o.turn)
		o.turn = nil
		if o.active == 0 {
			delete(c.owners, o.name)
		}
	}
	if c.queued == 0 && c.wakeup != nil && c.wakeup.Stop() {
		c.wakeup = nil
	}
}

func (c *edgeFlowControl) registerLocked(o *edgeFlowOwner) {
	if c.owners == nil {
		c.owners = make(map[string]*edgeFlowOwner)
	}
	c.owners[o.name] = o
}

func (c *edgeFlowControl) grantLocked(f *edgeFlow) {
	c.registerLocked(f.owner)
	if c.running == nil {
		c.running = make(map[*edgeFlow]struct{})
	}
	c.running[f] = struct{}{}
	f.owner.active++
	f.owner.dispatching++
	c.active++
	c.activeBytes += f.cost
	c.dispatching++
	f.dispatching = true
	c.startOriginLocked(f)
}

// A single timer exists only while requests are queued. Even if every
// in-flight upload stalls, re-evaluate headroom before the queue deadline.
func (c *edgeFlowControl) scheduleLocked() {
	if c.wakeup != nil || c.queued == 0 {
		return
	}
	c.wakeup = time.AfterFunc(time.Until(c.nextSample), func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		c.wakeup = nil
		if c.queued == 0 {
			return
		}
		c.refreshLocked(time.Now())
		c.dispatchLocked()
		c.scheduleLocked()
	})
}

func (c *edgeFlowControl) dispatchLocked() {
	// Prefer the least occupied eligible tenant, rotating ties. An owner
	// whose head request cannot fit never prevents another from running.
	for c.ready.Len() != 0 && c.dispatching < c.window && c.active < c.capacity {
		var next *edgeFlow
		for item := c.ready.Front(); item != nil; item = item.Next() {
			o := item.Value.(*edgeFlowOwner)
			if !c.canGrant(o) || next != nil && o.active >= next.owner.active {
				continue
			}
			f := c.firstDispatchableLocked(o)
			if f != nil && f.cost <= c.availableBytesLocked() {
				next = f
				if o.active == 0 {
					break
				}
			}
		}
		if next == nil {
			return
		}
		c.ready.MoveToBack(next.owner.turn)
		c.dequeueLocked(next)
		c.grantLocked(next)
		close(next.ready)
	}
}

func (f *edgeFlow) headers() {
	if f == nil {
		return
	}
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if f.dispatching {
		if f.responseOnly {
			f.releaseUploadLocked()
		}
		f.endDispatchLocked()
		c.refreshLocked(time.Now())
		c.dispatchLocked()
	}
}

func (f *edgeFlow) finish() {
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	c.releaseLocked(f)
	c.refreshLocked(time.Now())
	c.dispatchLocked()
}

func (c *edgeFlowControl) releaseLocked(f *edgeFlow) {
	f.clearPending()
	f.endDispatchLocked()
	if f.origin != nil {
		f.origin.active--
		if f.origin.active == 0 {
			delete(f.owner.origins, f.originKey)
		}
	}
	delete(c.running, f)
	c.active--
	c.activeBytes -= f.cost
	c.cacheBytes -= f.cacheBytes
	f.owner.active--
	if f.owner.active == 0 && f.owner.turn == nil {
		delete(c.owners, f.owner.name)
	}
}

// Retain at most one quarter of memory for optional cache work, including
// transient allocations for buffer growth and JSON/base64 copies. Reserve
// before reading a file or growing a miss, and keep the charge until finish.
func (f *edgeFlow) reserveCache(bytes int64) bool {
	if f == nil || bytes <= f.cacheBytes {
		return true
	}
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	c.refreshLocked(time.Now())
	budget := min(c.last.memoryLimit/4, c.last.memoryHeadroom()/2)
	if bytes-f.cacheBytes > min(budget-c.cacheBytes, c.availableBytesLocked()) {
		c.cacheBypasses++
		return false
	}
	c.cacheBytes += bytes - f.cacheBytes
	f.cacheBytes = bytes
	return true
}

func (f *edgeFlow) recordWrite(d time.Duration) {
	if f == nil {
		return
	}
	f.writeStarted.Store(0)
	f.clearPending()
	if d < edgeSlowWrite {
		return
	}
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	c.slowWrites++
	c.blocked += d
}

func (c *edgeFlowControl) observeProtocol(proto string) {
	var index int
	switch proto {
	case "HTTP/1.0", "HTTP/1.1":
		index = 1
	case "HTTP/2.0":
		index = 2
	case "HTTP/3.0":
		index = 3
	}
	c.mu.Lock()
	c.protocols[index]++
	c.mu.Unlock()
}

func (c *edgeFlowControl) writeMetrics(w io.Writer) {
	c.mu.Lock()
	active, dispatching, queued, owners := c.active, c.dispatching, c.queued, c.ready.Len()
	uploads, slow := c.stalledLocked(time.Now(), false)
	capacity, window, limit, sample := c.capacity, c.window, c.queueLimit, c.last
	budget, reserved := c.budgetBytes, c.reservedLocked()
	admitted, rejected, canceled, slowWrites := c.admitted, c.rejected, c.canceled, c.slowWrites
	cacheBytes, cacheBypasses := c.cacheBytes, c.cacheBypasses
	wait, blocked, protocols := c.wait, c.blocked, c.protocols
	released, adjustments := c.uploadReleased, c.originReductions
	counts := make(map[flowLimit]uint64, len(c.rejections))
	for reason, count := range c.rejections {
		counts[reason] = count
	}
	c.mu.Unlock()
	for _, m := range []struct {
		name  string
		value any
	}{
		{"active", active}, {"dispatching", dispatching}, {"queued", queued}, {"queued_tenants", owners}, {"slow_responses", slow}, {"slow_uploads", uploads},
		{"node_memory_total_bytes", sample.nodeTotal}, {"node_memory_available_bytes", sample.nodeAvailable},
		{"memory_headroom_bytes", sample.memoryHeadroom()},
		{"cache_reserved_bytes", cacheBytes}, {"cache_bypasses_total", cacheBypasses},
		{"copy_buffer_bytes", c.copyBytes.Load()}, {"pending_write_bytes", c.pendingBytes.Load()},
		{"phase_released_bytes_total", released}, {"origin_window_reductions_total", adjustments},
		{"cpu_stall_percent", sample.pressure.CPU}, {"io_stall_percent", sample.pressure.Disk}, {"oldest_wait_ms", sample.pressure.QueueAge},
		{"container_limit_bytes", sample.containerLimit}, {"container_used_bytes", sample.containerUsed},
		{"admission_budget_bytes", budget}, {"reserved_bytes", reserved}, {"capacity", capacity}, {"dispatch_window", window}, {"queue_limit", limit}, {"memory_used_bytes", sample.memoryUsed}, {"open_descriptors", sample.descriptorUsed},
		{"memory_limit_bytes", sample.memoryLimit}, {"descriptor_limit", sample.descriptorLimit},
		{"admitted_total", admitted}, {"rejected_total", rejected}, {"canceled_total", canceled}, {"slow_writes_total", slowWrites},
		{"queue_seconds_total", wait.Seconds()}, {"slow_write_seconds_total", blocked.Seconds()},
	} {
		fmt.Fprintf(w, "fugue_edge_flow_%s %v\n", m.name, m.value)
	}
	if sample.pressure.LinkKnown {
		fmt.Fprintf(w, "fugue_edge_flow_link_utilization_percent %v\n", sample.pressure.Network)
	}
	if n := sample.pressure.Remaining; n != nil {
		fmt.Fprintf(w, "fugue_edge_flow_transfer_remaining_bytes %d\n", *n)
	}
	for i, p := range []string{"unknown", "h1", "h2", "h3"} {
		fmt.Fprintf(w, "fugue_edge_client_requests_total{protocol=%q} %d\n", p, protocols[i])
	}
	for reason, count := range counts {
		fmt.Fprintf(w, "fugue_edge_flow_rejections_total{reason=%q} %d\n", reason, count)
	}
}
