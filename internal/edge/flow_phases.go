package edge

import (
	"io"
	"net/http"
	"net/http/httputil"
	"time"
)

// A bodyless event read only qualifies once the mTLS gateway actually
// returned an H2 event stream. Dedicated upload sockets, HTTP/1.1 and
// responses without event framing keep the full Worker charge. The smaller
// steady charge takes effect at final headers, never during dispatch.
func (f *edgeFlow) confirmGatewayStream(resp *http.Response) {
	if f == nil || !f.responseOnly || resp == nil || !gatewayRead(resp.Request) {
		return
	}
	if resp.ProtoMajor != 2 || resp.StatusCode != http.StatusOK || !edgeResponseIsSSE(resp) {
		return
	}
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if f.dispatching && c.streamBytes > 0 && f.steady == edgeFlowWorkingSet+c.streamBytes {
		// Measured stack reduction with the bounded routing and cache frames.
		// Keep the mux buffer, live copy charge and upload headroom intact.
		const workerEventBytes = 48 << 10
		f.steady = workerEventBytes + c.streamBytes
	}
}

// Called by the final outbound reader, never by the client-to-disk spool.
// The reverse proxy may receive a final response before finishing a POST,
// or close the body asynchronously after the handler has returned.
func (f *edgeFlow) uploadDone() {
	c := f.control
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, active := c.running[f]; active && f.cost > f.steady {
		f.releaseUploadLocked()
		c.refreshLocked(time.Now())
		c.dispatchLocked()
	}
}

func (f *edgeFlow) releaseUploadLocked() {
	if f.uploading {
		if f.dispatching && f.origin != nil {
			f.origin.uploading--
		}
		f.uploading = false
	}
	floor := f.steady
	if f.cost <= floor {
		return
	}
	delta := f.cost - floor
	f.cost = floor
	f.control.activeBytes -= delta
	f.control.uploadReleased += uint64(delta)
	f.setSlowUploadLocked(false)
}

type edgeUploadBody struct {
	io.ReadCloser
	flow      *edgeFlow
	remaining int64
	sawEOF    bool
}

func hasUploadBody(r *http.Request) bool {
	return r.Body != nil && r.Body != http.NoBody && r.ContentLength != 0 && !edgeRequestIsWebSocket(r)
}

func (f *edgeFlow) trackUpload(r *http.Request) {
	if !hasUploadBody(r) {
		return
	}
	r.Body = &edgeUploadBody{ReadCloser: r.Body, flow: f, remaining: r.ContentLength}
	r.GetBody = nil
}

func (b *edgeUploadBody) Read(buf []byte) (int, error) {
	// A response flush may close the inbound body after its final read.
	// The transport probes again after Content-Length. Preserve a real EOF
	// across that close, never infer it from the byte count.
	if b.sawEOF {
		return 0, io.EOF
	}
	n, err := b.ReadCloser.Read(buf)
	b.sawEOF = err == io.EOF
	if b.remaining > 0 {
		b.remaining -= int64(n)
	}
	if b.flow != nil && (b.sawEOF || (err == nil && b.remaining == 0)) {
		b.flow.uploadDone()
		b.flow = nil
	}
	return n, err
}

// Copy buffers and bytes blocked in Write are subsets of the stream grant.
// Count them separately for backpressure without reserving the same bytes
// twice. There is no asynchronous per-stream output queue.
const edgeEventBufferSize = 2 << 10

var eventBuffers = make(chan []byte, 8)

type responseBuffers struct {
	control *edgeFlowControl
	events  bool
}

func (f *edgeFlow) responseBuffers(events bool) httputil.BufferPool {
	if f == nil {
		return proxyBuffers
	}
	return responseBuffers{control: f.control, events: events}
}

func (p responseBuffers) Get() []byte {
	var b []byte
	if p.events {
		select {
		case b = <-eventBuffers:
		default:
			b = make([]byte, edgeEventBufferSize)
		}
	} else {
		b = proxyBuffers.Get()
	}
	p.control.copyBytes.Add(int64(cap(b)))
	return b
}

func (p responseBuffers) Put(b []byte) {
	p.control.copyBytes.Add(-int64(cap(b)))
	if !p.events {
		proxyBuffers.Put(b)
		return
	}
	if cap(b) == edgeEventBufferSize {
		b = b[:cap(b)]
		clear(b)
		select {
		case eventBuffers <- b:
		default:
		}
	}
}

func (f *edgeFlow) beginDataWrite(n int) {
	if f == nil {
		return
	}
	f.pendingBytes = int64(n)
	f.control.pendingBytes.Add(int64(n))
	f.beginWrite()
}

func (f *edgeFlow) clearPending() {
	if f.pendingBytes != 0 {
		f.control.pendingBytes.Add(-f.pendingBytes)
		f.pendingBytes = 0
	}
}

// Capture the decision under the same lock as admission. Re-reading capacity
// in the access logger races later samples and other tenants finishing.
type flowRejection struct {
	Pressure       resourcePressure `json:"pressure"`
	OriginWindow   int              `json:"origin_window,omitempty"`
	Reason         flowLimit        `json:"reason"`
	Limit          flowLimit        `json:"limit,omitempty"`
	SampleAgeMS    int64            `json:"sample_age_ms"`
	WaitMS         int64            `json:"wait_ms"`
	Request        int64            `json:"request_bytes"`
	Budget         int64            `json:"budget_bytes"`
	Reserved       int64            `json:"reserved_bytes"`
	Available      int64            `json:"available_bytes"`
	Cache          int64            `json:"cache_bytes"`
	Copy           int64            `json:"copy_bytes"`
	Pending        int64            `json:"pending_bytes"`
	MemoryUsed     int64            `json:"process_bytes"`
	MemoryLimit    int64            `json:"process_limit_bytes"`
	ContainerUsed  int64            `json:"container_bytes"`
	ContainerLimit int64            `json:"container_limit_bytes"`
	NodeAvailable  int64            `json:"node_available_bytes"`
	OpenFiles      int64            `json:"open_files"`
	FileLimit      int64            `json:"file_limit"`
	Active         int              `json:"active"`
	Capacity       int              `json:"capacity"`
	Queued         int              `json:"queued"`
	QueueLimit     int              `json:"queue_limit"`
	Dispatching    int              `json:"dispatching"`
	Window         int              `json:"dispatch_window"`
}

func (e *flowRejection) Error() string { return errEdgeBusy.Error() }
func (e *flowRejection) Unwrap() error { return errEdgeBusy }

func (c *edgeFlowControl) rejectLocked(f *edgeFlow, deadline bool, start time.Time) error {
	bytes := f.cost
	r := c.last
	originWindow := 0
	reason, limit := flowOccupied, c.capacityLimit
	if limit == flowAvailable {
		switch {
		case bytes > c.availableBytesLocked():
			_, limit = r.memoryBudget()
		case c.needsHeadroomLocked(f):
			limit = flowBurstReserve
		case c.originBusyLocked(f):
			limit = flowOrigin
			originWindow = f.owner.origins[f.originKey].window
		case c.dispatching >= c.window:
			limit = c.dispatchLimit
			if limit == flowAvailable {
				limit = flowDispatch
			}
		default:
			limit = flowOccupied
		}
	}
	switch {
	case deadline:
		reason = flowWait
	case c.capacityLimit != flowAvailable:
		reason = c.capacityLimit
	case bytes > c.budgetBytes-int64(c.queueLimit)*edgeWaiterBytes:
		reason = flowTooLarge
	case c.queued >= c.queueLimit:
		reason = flowQueue
	default:
		reason = limit
	}
	c.rejected++
	if c.rejections == nil {
		c.rejections = make(map[flowLimit]uint64)
	}
	c.rejections[reason]++
	now := time.Now()
	return &flowRejection{Pressure: r.pressure, OriginWindow: originWindow,
		Reason: reason, Limit: limit, SampleAgeMS: max(0, now.Sub(c.nextSample.Add(-edgeFlowSampleInterval)).Milliseconds()), WaitMS: now.Sub(start).Milliseconds(),
		Request: bytes, Budget: c.budgetBytes, Reserved: c.reservedLocked(), Available: c.availableBytesLocked(), Cache: c.cacheBytes, Copy: c.copyBytes.Load(), Pending: c.pendingBytes.Load(),
		MemoryUsed: r.memoryUsed, MemoryLimit: r.memoryLimit, ContainerUsed: r.containerUsed, ContainerLimit: r.containerLimit, NodeAvailable: r.nodeAvailable,
		OpenFiles: r.descriptorUsed, FileLimit: r.descriptorLimit, Active: c.active, Capacity: c.capacity, Queued: c.queued, QueueLimit: c.queueLimit, Dispatching: c.dispatching, Window: c.window,
	}
}
