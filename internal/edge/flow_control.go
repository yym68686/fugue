package edge

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"runtime"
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
	mu                                       sync.Mutex
	owners                                   map[string]*edgeFlowOwner
	running                                  map[*edgeFlow]struct{}
	ready                                    list.List // owners with queued work, in round-robin order
	active, dispatching, queued              int
	window, capacity                         int
	capacityLimit                            flowLimit
	nextSample                               time.Time
	wakeup                                   *time.Timer
	cacheBytes                               int64
	cacheBypasses                            uint64
	sample                                   func() edgeFlowResources
	last                                     edgeFlowResources
	admitted, rejected, canceled, slowWrites uint64
	wait, blocked                            time.Duration
	protocols                                [4]uint64
}

type edgeFlowOwner struct {
	name                string
	active, dispatching int
	slowUploads         int
	waiters             list.List
	turn                *list.Element
}

type edgeFlow struct {
	control      *edgeFlowControl
	owner        *edgeFlowOwner
	entry        *list.Element
	ready        chan struct{}
	wait         time.Duration
	dispatching  bool
	writeStarted atomic.Int64
	readStarted  atomic.Int64
	slowUpload   bool
	cacheBytes   int64
}

type edgeFlowResources struct {
	memoryLimit, memoryUsed, descriptorLimit, descriptorUsed int64
	nodeTotal, nodeAvailable                                 int64
}

const (
	edgeFlowSampleInterval = time.Second
	edgeFlowMaxWait        = 2 * time.Second
	edgeSlowWrite          = 250 * time.Millisecond
	// Account for proxy copy buffers, request metadata and two network legs.
	edgeFlowWorkingSet = 256 << 10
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
	var r edgeFlowResources
	if info, err := os.ReadFile("/proc/meminfo"); err == nil {
		r.nodeTotal, r.nodeAvailable = nodeMemory(string(info))
	}
	r.memoryLimit = readResourceValue("/sys/fs/cgroup/memory.max")
	r.memoryUsed = readResourceValue("/sys/fs/cgroup/memory.current")
	stat, key := "/sys/fs/cgroup/memory.stat", "inactive_file"
	if r.memoryLimit <= 0 || r.memoryUsed < 0 {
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
	if limit := debug.SetMemoryLimit(-1); r.memoryLimit <= 0 || r.memoryUsed < 0 || limit < r.memoryLimit {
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

// Leave a quarter of memory and descriptors for TLS, cache, control traffic
// and other allocations. Recompute headroom as usage changes. Never evict
// existing streams just because a resource limit has fallen.
type flowLimit string

const (
	flowAvailable     flowLimit = ""
	flowNodeMemory    flowLimit = "node_memory"
	flowProcessMemory flowLimit = "process_memory"
	flowDescriptors   flowLimit = "file_descriptors"
	flowOccupied      flowLimit = "active_and_queued"
)

// Capacity and its limiting resource use the same sample and reservation.
// A stream finishing cannot reopen an exhausted budget before the next sample.
func (r edgeFlowResources) available(active int) (int, flowLimit) {
	free, limit := r.memoryBudget()
	headroom := free / edgeFlowWorkingSet
	ceiling := (r.memoryLimit - r.memoryLimit/4) / edgeFlowWorkingSet
	if r.descriptorLimit > 0 {
		files := r.descriptorLimit - r.descriptorLimit/4
		if n := (files - r.descriptorUsed) / 3; n < headroom {
			headroom, limit = n, flowDescriptors
		}
		ceiling = min(ceiling, files/3)
	}
	if headroom <= 0 {
		return 0, limit
	}
	return int(min(ceiling, int64(active)+headroom)), flowAvailable
}

func (c *edgeFlowControl) refreshLocked(now time.Time) {
	if now.Before(c.nextSample) {
		return
	}
	if c.sample == nil {
		c.sample = sampleEdgeFlowResources
	}
	c.last = c.sample()
	c.nextSample = now.Add(edgeFlowSampleInterval)
	c.capacity, c.capacityLimit = c.last.available(c.active)
	// Start with enough parallel I/O for the execution budget. Grow only
	// with demand, and contract when blocked consumers retain resources.
	base := runtime.GOMAXPROCS(0) * 16
	if c.window == 0 {
		c.window = base
	}
	_, slow := c.stalledLocked(now, true)
	if slow > 0 && slow*4 >= c.active {
		c.window = max(base/2, c.window/2)
	} else if c.queued > 0 || c.dispatching >= c.window-c.window/8 {
		c.window += max(1, c.window/4)
	} else if c.dispatching < c.window/2 {
		c.window = max(base, c.window*3/4)
	}
	c.window = min(c.window, c.capacity)
}

// Leave a small share of both budgets for other owners. A single
// upstream that never returns headers, or long-lived downloads from one
// tenant, must not strand unrelated requests. Tiny windows remain usable.
func (c *edgeFlowControl) canGrant(o *edgeFlowOwner) bool {
	if c.dispatching >= c.window || c.active >= c.capacity {
		return false
	}
	// Protect other tenants even when a single uploader has consumed
	// most of a small dispatch window. Slow uploads still hold both
	// permits. They cannot wake up and overcommit the origin.
	share := c.window - c.window/8
	if o.slowUploads > 0 {
		share = max(1, share-o.slowUploads)
	}
	return o.dispatching < share && o.active < c.capacity-c.capacity/8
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
	return c.active+c.queued < c.capacity
}

func (c *edgeFlowControl) acquire(ctx context.Context, tenant string) (*edgeFlow, error) {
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
	// Count each request once, whether it is active or waiting. The
	// dispatch window limits concurrent work, not the size of a burst
	// that can wait safely within the process resource budget.
	if !c.hasSpaceLocked() || owner.active+owner.waiters.Len() >= c.capacity-c.capacity/8 {
		c.rejected++
		c.mu.Unlock()
		return nil, errEdgeBusy
	}
	flow := &edgeFlow{control: c, owner: owner}
	if owner.waiters.Len() == 0 && c.canGrant(owner) {
		c.grantLocked(flow)
		c.admitted++
		c.mu.Unlock()
		return flow, nil
	}
	// Leave at least half of the process budget outside any one queue.
	if owner.waiters.Len() >= (c.capacity+1)/2 {
		c.rejected++
		c.mu.Unlock()
		return nil, errEdgeBusy
	}
	if owner.turn == nil {
		c.registerLocked(owner)
		owner.turn = c.ready.PushBack(owner)
	}
	flow.ready = make(chan struct{})
	flow.entry = owner.waiters.PushBack(flow)
	c.queued++
	c.scheduleLocked()
	c.mu.Unlock()

	timer := time.NewTimer(time.Until(start.Add(edgeFlowMaxWait)))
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
	if flow.entry != nil {
		c.dequeueLocked(flow)
	} else {
		// Grant raced cancellation. Return both permissions exactly once.
		c.releaseLocked(flow)
	}
	if err == errEdgeBusy {
		c.rejected++
	} else {
		c.canceled++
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
	c.dispatching++
	f.dispatching = true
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
	turns := c.ready.Len()
	for turns > 0 && c.dispatching < c.window && c.active < c.capacity {
		o := c.ready.Front().Value.(*edgeFlowOwner)
		c.ready.MoveToBack(o.turn)
		if !c.canGrant(o) {
			turns--
			continue
		}
		f := o.waiters.Front().Value.(*edgeFlow)
		c.dequeueLocked(f)
		c.grantLocked(f)
		close(f.ready)
		turns = c.ready.Len()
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
		f.dispatching = false
		f.owner.dispatching--
		c.dispatching--
		f.setSlowUploadLocked(false)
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
	if f.dispatching {
		c.dispatching--
		f.owner.dispatching--
	}
	f.setSlowUploadLocked(false)
	delete(c.running, f)
	c.active--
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
	budget := min(c.last.memoryLimit/4, c.last.memoryHeadroom()/2)
	if bytes-f.cacheBytes > budget-c.cacheBytes {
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
	capacity, window, limit, sample := c.capacity, c.window, max(0, c.capacity-c.active), c.last
	admitted, rejected, canceled, slowWrites := c.admitted, c.rejected, c.canceled, c.slowWrites
	cacheBytes, cacheBypasses := c.cacheBytes, c.cacheBypasses
	wait, blocked, protocols := c.wait, c.blocked, c.protocols
	c.mu.Unlock()
	for _, m := range []struct {
		name  string
		value any
	}{
		{"active", active}, {"dispatching", dispatching}, {"queued", queued}, {"queued_tenants", owners}, {"slow_responses", slow}, {"slow_uploads", uploads},
		{"node_memory_total_bytes", sample.nodeTotal}, {"node_memory_available_bytes", sample.nodeAvailable},
		{"memory_headroom_bytes", sample.memoryHeadroom()},
		{"cache_reserved_bytes", cacheBytes}, {"cache_bypasses_total", cacheBypasses},
		{"capacity", capacity}, {"dispatch_window", window}, {"queue_limit", limit}, {"memory_used_bytes", sample.memoryUsed}, {"open_descriptors", sample.descriptorUsed},
		{"memory_limit_bytes", sample.memoryLimit}, {"descriptor_limit", sample.descriptorLimit},
		{"admitted_total", admitted}, {"rejected_total", rejected}, {"canceled_total", canceled}, {"slow_writes_total", slowWrites},
		{"queue_seconds_total", wait.Seconds()}, {"slow_write_seconds_total", blocked.Seconds()},
	} {
		fmt.Fprintf(w, "fugue_edge_flow_%s %v\n", m.name, m.value)
	}
	for i, p := range []string{"unknown", "h1", "h2", "h3"} {
		fmt.Fprintf(w, "fugue_edge_client_requests_total{protocol=%q} %d\n", p, protocols[i])
	}
}
