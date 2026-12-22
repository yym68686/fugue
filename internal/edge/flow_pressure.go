package edge

import (
	"bytes"
	"encoding/json"
	"io"
	"math"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"
)

// Signals are sampled once per admission interval, never per chunk. PSI is
// lost runnable time, so a busy but uncongested CPU does not limit dispatch.
type resourcePressure struct {
	CPU              float64 `json:"cpu_stall_percent"`
	Disk             float64 `json:"io_stall_percent"`
	Network          float64 `json:"link_utilization_percent,omitempty"`
	LinkKnown        bool    `json:"link_observed"`
	QueueAge         int64   `json:"oldest_wait_ms"`
	expires          time.Time
	transferFraction float64
	Remaining        *int64    `json:"remaining_transfer_bytes,omitempty"`
	Constraint       flowLimit `json:"transfer_constraint,omitempty"`
}

const (
	flowCPU             flowLimit = "cpu_stall"
	flowDisk            flowLimit = "io_stall"
	flowNetwork         flowLimit = "bandwidth"
	flowNearQuota       flowLimit = "transfer_headroom"
	flowQuota           flowLimit = "transfer_exhausted"
	flowUnknownTransfer flowLimit = "transfer_sample_invalid"
	flowDownstream      flowLimit = "slow_download"
	flowOrigin          flowLimit = "origin_pressure"
)

func stallPercent(path, kind string) float64 {
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	return avgStall(string(data), kind)
}

func avgStall(data, kind string) float64 {
	for _, line := range strings.Split(data, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != kind {
			continue
		}
		for _, field := range fields[1:] {
			if val, ok := strings.CutPrefix(field, "avg10="); ok {
				if v, err := strconv.ParseFloat(val, 64); err == nil && v >= 0 && v <= 100 {
					return v
				}
			}
		}
	}
	return 0
}

// Optional read-only provider observation. Never infer a monthly allowance
// from this process's byte counters. The provider owns resets and metering.
type transferObservation struct {
	Node      string    `json:"node"`
	At        time.Time `json:"observed_at"`
	Expires   time.Time `json:"expires_at"`
	Remaining *int64    `json:"remaining_bytes"`
	Link      int64     `json:"link_bytes_per_second"`
	Used      int64     `json:"peak_direction_bytes_per_second"`
}

func (p *resourcePressure) readTransfer(path, node string, now time.Time) {
	if path == "" {
		return
	}
	p.Constraint = flowUnknownTransfer
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NONBLOCK, 0)
	if err != nil {
		return
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Size() > 4096 {
		return
	}
	data, err := io.ReadAll(io.LimitReader(file, 4097))
	if err != nil || len(data) > 4096 {
		return
	}
	var obs transferObservation
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if decoder.Decode(&obs) != nil || decoder.Decode(new(any)) != io.EOF || obs.Node != node || node == "" {
		return
	}
	if obs.At.IsZero() || obs.At.After(now) || !obs.Expires.After(now) || obs.Expires.Sub(obs.At) > 5*time.Minute {
		return
	}
	if obs.Link < 0 || obs.Used < 0 || obs.Link == 0 && (obs.Remaining == nil || obs.Used != 0) || obs.Remaining != nil && *obs.Remaining < 0 {
		return
	}
	p.Constraint = flowAvailable
	p.expires = obs.Expires
	p.Remaining = obs.Remaining
	if obs.Remaining != nil && *obs.Remaining == 0 {
		p.Constraint = flowQuota
	}
	// Pace new work if the observed rate would consume the remaining
	// allowance before the next provider update. Never evict existing work.
	if obs.Remaining != nil && obs.Used > 0 {
		p.transferFraction = float64(*obs.Remaining) / (float64(obs.Used) * obs.Expires.Sub(obs.At).Seconds())
	}
	if obs.Link > 0 {
		p.LinkKnown = true
		p.Network = math.Min(100, 100*float64(obs.Used)/float64(obs.Link))
	}
}

func (c *edgeFlowControl) tuneWindowLocked(slow int) {
	p := c.last.pressure
	c.dispatchLimit = flowAvailable
	if p.Constraint != "" {
		c.capacity, c.window, c.queueLimit = 0, 0, 0
		c.capacityLimit = p.Constraint
		return
	}
	if c.capacity <= 0 {
		c.window = 0
		return
	}
	// Never cancel a granted request. Start from the resource ceiling, cut
	// promptly on congestion and recover by a fraction of the prior window.
	limit := c.capacity
	apply := func(n int, reason flowLimit) {
		if n < limit {
			limit = max(1, n)
			c.dispatchLimit = reason
		}
	}
	if p.CPU >= 20 {
		apply(int(float64(c.capacity)*(100-p.CPU)/100), flowCPU)
	}
	if p.Network >= 85 {
		apply(int(math.Ceil(float64(c.capacity)*(100-p.Network)/15)), flowNetwork)
	}
	if p.transferFraction > 0 && p.transferFraction < 1 {
		apply(int(math.Ceil(float64(c.capacity)*p.transferFraction)), flowNearQuota)
	}
	if slow > 0 && slow*4 >= c.active {
		apply(c.capacity-slow, flowDownstream)
		if c.pendingBytes.Load() > 0 {
			apply(int(float64(c.capacity)*float64(c.active-slow)/float64(c.active)), flowDownstream)
		}
	}
	// Waiters may be blocked by one origin. Only reduce the global window
	// when queueing and a shared pressure signal occur together.
	if p.QueueAge >= edgeSlowWrite.Milliseconds() && c.dispatchLimit != "" && c.window > 0 {
		limit = min(limit, max(1, c.window*3/4))
	}
	if c.recoverWindow && c.window > 0 && limit > c.window {
		limit = min(limit, c.window+max(1, c.window/4))
	}
	c.recoverWindow = limit < c.capacity
	c.window = limit
}

// Congestion is scoped to an exact tenant, origin and rollout. Each entry
// exists only while its grant or a response from this origin is still live.
type originPressure struct {
	active, dispatching, uploading, window int
	recoverAt                              time.Time
	recovery                               *edgeFlow
}

func (f *edgeFlow) recordOrigin(status int, transportFailed bool) {
	if f == nil {
		return
	}
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	o := f.origin
	if !f.dispatching || o == nil {
		return
	}
	if transportFailed || status == 503 || status == 429 {
		now := time.Now()
		if !now.Before(o.recoverAt) {
			// A second failure can arrive while earlier grants are still
			// sending their bodies. It must never increase a reduced limit.
			reduced := max(1, o.dispatching/2)
			if o.window == 0 || reduced < o.window {
				o.window = reduced
			}
			o.recoverAt = now.Add(edgeFlowSampleInterval)
			c.originReductions++
		}
	} else if status >= 200 && status < 400 && o.window != 0 {
		if o.recovery == f {
			o.recovery = nil
		}
		o.window++
		if o.window >= c.window {
			o.window = 0
		}
	}
}

func (c *edgeFlowControl) originBusyLocked(f *edgeFlow) bool {
	if f.originKey == "" {
		return false
	}
	return busyOrigin(f.owner.origins[f.originKey])
}

func busyOrigin(o *originPressure) bool {
	if o == nil || o.window == 0 || o.dispatching < o.window {
		return false
	}
	// Uploads held across a reduction can outnumber the new window.
	// They cannot signal recovery until their bodies finish. Permit one
	// new request after cooldown only if every pending dispatch is still
	// uploading. The global, tenant and byte limits still apply.
	if o.recovery != nil || o.dispatching != o.uploading {
		return true
	}
	return time.Now().Before(o.recoverAt)
}

func (c *edgeFlowControl) startOriginLocked(f *edgeFlow) {
	if f.originKey == "" {
		return
	}
	if f.owner.origins == nil {
		f.owner.origins = make(map[string]*originPressure)
	}
	o := f.owner.origins[f.originKey]
	if o == nil {
		o = &originPressure{}
		f.owner.origins[f.originKey] = o
	}
	if o.window > 0 && o.dispatching >= o.window {
		o.recovery = f
	}
	o.active++
	o.dispatching++
	if f.uploading {
		o.uploading++
	}
	f.origin = o
}

func (f *edgeFlow) endOriginDispatchLocked() {
	if f.origin == nil {
		return
	}
	if f.origin.recovery == f {
		f.origin.recovery = nil
		// A cancellation or non-successful response is not evidence
		// of recovery. Rate-limit another attempt even without feedback.
		f.origin.recoverAt = time.Now().Add(edgeFlowSampleInterval)
	}
	f.origin.dispatching--
	if f.uploading {
		f.origin.uploading--
	}
}

// Transfer only the origin counters for an unsent, already admitted upload.
// The same tenant keeps its queue position, memory charge and upload budget.
func (f *edgeFlow) moveOrigin(key string) bool {
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if !f.dispatching || f.origin == nil || key == "" {
		return false
	}
	if f.originKey == key {
		return true
	}
	if busyOrigin(f.owner.origins[key]) {
		return false
	}
	f.endOriginDispatchLocked()
	f.releaseOriginLocked()
	f.originKey = key
	c.startOriginLocked(f)
	c.dispatchLocked()
	return true
}

func (f *edgeFlow) releaseOriginLocked() {
	if f.origin == nil {
		return
	}
	f.origin.active--
	if f.origin.active == 0 {
		delete(f.owner.origins, f.originKey)
	}
	f.origin = nil
}

func (f *edgeFlow) endDispatchLocked() {
	if !f.dispatching {
		return
	}
	f.dispatching = false
	f.owner.dispatching--
	f.control.dispatching--
	f.endOriginDispatchLocked()
	f.setSlowUploadLocked(false)
}

func (c *edgeFlowControl) diskCongested() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last.pressure.Disk >= 10
}

// A grant can become ineligible while queued due to origin pressure or
// the upload reserve. Preserve FIFO among the remaining requests.
func (c *edgeFlowControl) firstDispatchableLocked(o *edgeFlowOwner) *edgeFlow {
	for entry := o.waiters.Front(); entry != nil; entry = entry.Next() {
		f := entry.Value.(*edgeFlow)
		if !c.needsHeadroomLocked(f) && !c.originBusyLocked(f) {
			return f
		}
	}
	return nil
}
