package edge

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"time"
)

const factRecordBytes = factBodyLimit / factBatchLimit

type queuedFact struct {
	data      []byte
	completed time.Time
}

// One sender per authenticated projection. Application dispatch never waits
// for telemetry, and a retry has only a serialized array of measurements.
type factSender struct {
	session  atomic.Pointer[string]
	pending  chan queuedFact
	dropped  atomic.Uint64
	accepted atomic.Uint64
}

// A cohort of admitted streams can finish within a single receiver round
// trip. Size the queue at startup, using the same shared cgroup and node
// margins as admission. Slots retain only metadata until an offer arrives.
func newFactSender(r edgeFlowResources) *factSender {
	// One worst-case encoded record per Worker working set. Leave at
	// least seven eighths of measured headroom for traffic and recovery.
	slots := r.containerLimit / edgeFlowWorkingSet
	budget := min(slots*factRecordBytes, r.memoryHeadroom()/8)
	if r.containerUsed < 0 {
		budget = 0
	}
	// Bound a burst by one lifetime's share of receiver receipts. Keep
	// one queued and one sending batch on unknown or exhausted headroom.
	batches := min(budget/factBodyLimit, factReceiptLimit/factReceiptLifetimes)
	queued := max(1, batches-1) * factBatchLimit
	return &factSender{pending: make(chan queuedFact, queued)}
}

func (s *Service) acceptFactSession(h http.Header) {
	if s.gateway == nil || s.gateway.factsOut == nil {
		return
	}
	stream := s.gateway.factsOut
	v := h.Get(factSessionHeader)
	if len(h.Values(factSessionHeader)) != 1 || !eventID.MatchString(v) {
		stream.session.Store(nil)
		return
	}
	stream.session.Store(&v)
}

func (stream *factSender) offer(o edgeProxyObservation) {
	// Queue encoded bytes rather than retaining a reference to a live request.
	if len(stream.pending) == cap(stream.pending) || len(o.EdgeRequestID) > 128 || len(o.TraceID) > 128 || len(o.Method) > 32 {
		stream.dropped.Add(1)
		return
	}
	f := hostFactFor(o)
	data, err := json.Marshal(f)
	if err != nil || len(data) > factRecordBytes-2 {
		stream.dropped.Add(1)
		return
	}
	select {
	case stream.pending <- queuedFact{data: data, completed: f.Completed}:
	default:
		stream.dropped.Add(1)
	}
}

func (g *serviceGateway) startFacts(ctx context.Context) func() {
	if g.projection == nil {
		return func() {}
	}
	stream := newFactSender(hostResources())
	g.factsOut = stream
	// Never share a connection or follow a redirect to a different peer.
	tr := g.transport.Clone()
	tr.DisableKeepAlives = true
	tr.MaxResponseHeaderBytes = 8192
	life, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() {
		defer close(done)
		defer tr.CloseIdleConnections()
		stream.run(life, g, tr)
	}()
	return func() { stop(); <-done }
}

func (stream *factSender) run(ctx context.Context, g *serviceGateway, tr http.RoundTripper) {
	// A full batch goes immediately. A single record waits at most one tick
	// on an available link. Aggregate drop reporting prevents log storms.
	flush := time.NewTicker(time.Second)
	defer flush.Stop()
	report := time.NewTicker(time.Minute)
	defer report.Stop()
	var batch []queuedFact
	stats := func(queued int) {
		accepted, lost := stream.accepted.Swap(0), stream.dropped.Swap(0)
		if g.service.Logger != nil && (accepted > 0 || lost > 0 || queued > 0) {
			g.service.Logger.Printf("paired request facts accepted=%d dropped=%d queued=%d capacity=%d", accepted, lost, queued, cap(stream.pending)+factBatchLimit)
		}
	}
	defer stats(0)
	for {
		// A cold host can serve a signed checkpoint before its first
		// verified read. Pause consumption at one full unsent batch.
		input := stream.pending
		if len(batch) == factBatchLimit {
			input = nil
		}
		select {
		case <-ctx.Done():
			stream.dropped.Add(uint64(len(batch) + len(stream.pending)))
			return
		case <-report.C:
			stats(len(batch) + len(stream.pending))
			continue
		case message := <-input:
			batch = append(batch, message)
			if len(batch) < factBatchLimit {
				continue
			}
		case <-flush.C:
			if len(batch) == 0 {
				continue
			}
		}
		cutoff := time.Now().Add(-factLifetime)
		before := len(batch)
		batch = slices.DeleteFunc(batch, func(f queuedFact) bool { return f.completed.Before(cutoff) })
		stream.dropped.Add(uint64(before - len(batch)))
		if len(batch) == 0 || stream.session.Load() == nil {
			continue
		}
		var body bytes.Buffer
		body.WriteByte('[')
		for i, f := range batch {
			if i > 0 {
				body.WriteByte(',')
			}
			body.Write(f.data)
		}
		body.WriteByte(']')
		accepted := stream.deliver(ctx, g, tr, body.Bytes(), len(batch))
		stream.accepted.Add(uint64(accepted))
		stream.dropped.Add(uint64(len(batch) - accepted))
		clear(batch)
		batch = batch[:0]
	}
}

func (stream *factSender) deliver(ctx context.Context, g *serviceGateway, tr http.RoundTripper, body []byte, count int) int {
	id := rand.Text()
	session := stream.session.Load()
	if session == nil {
		return 0
	}
	for attempt := 0; attempt < 4; attempt++ {
		if attempt > 0 {
			select {
			case <-ctx.Done():
				return 0
			case <-time.After((250 * time.Millisecond) << (attempt - 1)):
			}
			if current := stream.session.Load(); current == nil || *current != *session {
				return 0
			}
		}
		budget, cancel := context.WithTimeout(ctx, 4*time.Second)
		req, err := http.NewRequestWithContext(budget, http.MethodPost, "https://"+g.address+factPath, bytes.NewReader(body))
		if err != nil {
			cancel()
			return 0
		}
		req.GetBody = nil
		req.Host = g.projection.authority
		req.Header.Set("Content-Type", factMedia)
		req.Header.Set(factSessionHeader, *session)
		req.Header.Set(factBatchHeader, id)
		res, err := tr.RoundTrip(req)
		if err != nil {
			cancel()
			continue
		}
		res.Body.Close()
		cancel()
		if res.StatusCode == http.StatusTooManyRequests || res.StatusCode == http.StatusServiceUnavailable {
			continue
		}
		n, err := strconv.Atoi(res.Header.Get(factAcceptedHeader))
		if res.StatusCode == http.StatusNoContent && res.Header.Get(factBatchHeader) == id && err == nil && n >= 0 && n <= count {
			return n
		}
		return 0
	}
	return 0
}
