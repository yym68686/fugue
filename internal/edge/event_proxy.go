package edge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/model"
)

// The private socket belongs to one proxy generation. It carries metadata
// only. A grant is never a dial address and cannot select an arbitrary pool.
type eventPlane struct {
	receipts    *usageJournal
	receiptMu   sync.Mutex
	listener    netip.AddrPort
	listenerTLS *atomic.Pointer[hostLeaves]
	// One count per request from admission through settlement. Includes
	// the private Worker handler and direct grants still waiting for disk.
	requests  int
	host      bool
	quic      bool
	service   *Service
	pools     map[string]*eventPool // immutable, keyed by signed route digest
	mu        sync.Mutex
	draining  bool
	suspended bool
	active    map[string]*eventStream
}

type eventStream struct {
	offer                                  *time.Timer // non-nil until the proxy claims dispatch authority under p.mu
	canceled                               bool        // a withdrawal fences claim even if its batch cannot commit
	flow                                   *edgeFlow
	pool                                   *eventPool
	start                                  time.Time
	client, method, path, protocol, bundle string
	length                                 int64
	status                                 int
	ttfb                                   time.Duration
	uploaded                               bool
	progressUp, progressDown               int64
	sequence                               int64
}

// A lease renewal can only prolong the exact installed set. A changed
// endpoint requires a fresh generation with a new connection pool.
func (p *eventPlane) refresh(next *eventPlane) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.draining || next.service != p.service || len(next.pools) != len(p.pools) {
		return false
	}
	for digest, old := range p.pools {
		current := next.pools[digest]
		if current == nil || current.name != old.name || current.endpoint.Issued.Before(old.endpoint.Issued) {
			return false
		}
	}
	p.pools = next.pools
	p.suspended = false
	return true
}

// Do not discard the installed pool identities on revocation. A later
// refresh may resume only the same installation, with a non-older lease.
// Existing streams hold their own grants and can still report receipts.
func (p *eventPlane) suspendDirect() {
	p.mu.Lock()
	p.suspended = true
	p.mu.Unlock()
}

// Caller holds p.mu through final selection and grant registration.
func (p *eventPlane) selectPool(host, uri string, now time.Time) (*eventPool, string) {
	s := p.service
	index := s.currentRouteIndex()
	if p.suspended || index == nil || !p.acceptsTLS(host, now) {
		return nil, ""
	}
	match, fallback, owner := index.match(host, uri)
	if match == nil || fallback || owner != index || index.publication.Candidate ||
		index.bundleVersion == "" || !index.validUntil.After(now) ||
		s.routeExcluded(match.route) || match.route.Status != model.EdgeRouteStatusActive {
		return nil, ""
	}
	pool := p.pools[match.proofDigest]
	if pool == nil || !pool.until.After(now) || pool.route.RouteGeneration != match.route.RouteGeneration ||
		pool.route.DecisionID != match.route.DecisionID {
		return nil, ""
	}
	return pool, index.bundleVersion
}

func (p *eventPlane) endRequest() {
	p.mu.Lock()
	p.requests--
	p.mu.Unlock()
}

func (p *eventPlane) admit(ctx context.Context, body string) (string, int) {
	fields := strings.Split(body, "\n")
	if len(fields) != 7 {
		return "", 400
	}
	sni, host, method, uri := fields[0], fields[1], fields[2], fields[3]
	length, err := strconv.ParseInt(fields[4], 10, 64)
	ip, addrErr := netip.ParseAddr(fields[5])
	if err != nil || addrErr != nil || ip.Zone() != "" || length < 0 || strconv.FormatInt(length, 10) != fields[4] ||
		sni == "" || sni != host || host != normalizeRouteHost(host) ||
		(method != "POST" && method != "GET") || (method == "GET" && length != 0) ||
		!strings.HasPrefix(uri, "/") || strings.ContainsAny(uri, "%\\?#\r\t ") || len(uri) > 1024 ||
		path.Clean(uri) != uri || strings.HasPrefix(uri, "/.well-known/") {
		return "", 400
	}
	proto := fields[6]
	switch proto {
	case "h3":
		proto = "HTTP/3.0"
	case "h2":
		proto = "HTTP/2.0"
	case "http/1.1":
		proto = "HTTP/1.1"
	default:
		return "", 400
	}
	now := time.Now()
	p.mu.Lock()
	if p.draining {
		p.mu.Unlock()
		return "", 503
	}
	pool, bundle := p.selectPool(host, uri, now)
	if pool != nil {
		p.requests++
	}
	compat := false
	if pool == nil && p.host {
		if idx := p.service.currentRouteIndex(); idx != nil {
			item, _, _ := idx.match(host, uri)
			compat = item != nil && p.pools[item.proofDigest] == nil
		}
	}
	p.mu.Unlock()
	if pool == nil {
		if compat {
			return "worker", 200
		}
		return "", 503
	}
	offered := false
	defer func() {
		if !offered {
			p.endRequest()
		}
	}()
	s := p.service
	s.flows.observeProtocol(proto)
	q := flowRequest{
		originKey: pool.name, bytes: eventBufferBytes, steady: eventBufferBytes,
		responseOnly: length == 0, wait: time.Second,
	}
	// Only the mux owns a request buffer. Retain the extra reservation
	// until its filter has observed EOM, including on an early response.
	if length > 0 {
		q.uploading = true
		q.bytes += eventBufferBytes
	}
	stream := &eventStream{pool: pool, start: now, client: fields[5], method: method, path: uri,
		protocol: proto, bundle: bundle, length: length}
	f, err := s.flows.acquireRequest(ctx, pool.route.TenantID, q)
	if err != nil {
		if errors.Is(err, errEdgeBusy) {
			obs := stream.observation("")
			obs.StatusCode, obs.FlowRejected = 503, true
			errors.As(err, &obs.Rejection)
			s.recordProxyObservation(obs)
			s.logProxyObservation(obs)
		}
		return "", 503
	}
	stream.flow = f
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		f.finish()
		return "", 503
	}
	token := hex.EncodeToString(nonce[:])
	reserveAt := time.Now()
	err = p.saveUsage([]eventUsage{p.usage(stream, token, "pending", 0, 0)})
	reserved := time.Now()
	if err != nil {
		f.finish()
		p.logAdmission(token, "journal_failed", now, reserveAt, reserved)
		return "", 503
	}
	p.mu.Lock()
	// A completed socket write does not mean Lua received the token.
	// Reserve capacity without giving the proxy a dispatchable pool.
	remaining := offerLifetime - time.Since(now)
	if ctx.Err() != nil || remaining <= 0 || p.draining {
		p.mu.Unlock()
		p.logAdmission(token, "withdrawn", now, reserveAt, reserved)
		p.withdrawOffer(stream, token)
		f.finish()
		return "", 503
	}
	stream.offer = time.AfterFunc(remaining, func() { p.expireOffer(token) })
	p.active[token] = stream
	offered = true
	atomic.AddInt64(&s.activeProxyRequests, 1)
	p.mu.Unlock()
	if time.Since(now) >= 250*time.Millisecond {
		p.logAdmission(token, "slow", now, reserveAt, reserved)
	}
	return token, 200
}

// Match the proxy's initial policy RPC timeout. This limit applies only
// before the proxy owns the token, never to a dispatched request.
const offerLifetime = 3 * time.Second

func (p *eventPlane) claim(token string) string {
	p.mu.Lock()
	defer p.mu.Unlock()
	st := p.active[token]
	if st == nil || st.offer == nil || st.canceled || p.draining || time.Since(st.start) >= offerLifetime {
		return ""
	}
	// Check the current authorization after all waiting, including fsync
	// and the handoff to the proxy. Only a lease renewal may keep the pool.
	current, version := p.selectPool(st.pool.route.Hostname, st.path, time.Now())
	if current == nil || current.name != st.pool.name || version != st.bundle || !st.offer.Stop() {
		return ""
	}
	st.offer = nil
	return current.name
}

func (p *eventPlane) expireOffer(token string) {
	// Expiry and a proxy withdrawal are competing terminal receipts. A
	// duplicate must not see a missing token before settlement completes.
	p.receiptMu.Lock()
	defer p.receiptMu.Unlock()
	p.mu.Lock()
	st := p.active[token]
	if st == nil || st.offer == nil {
		p.mu.Unlock()
		return
	}
	st.canceled = true
	p.mu.Unlock()
	p.withdrawOffer(st, token)
	p.finishStream(st, token, "withdrawn", 0, 0)
}

func (p *eventPlane) withdrawOffer(st *eventStream, token string) {
	// No pool was issued. On I/O failure the durable pending row remains
	// unresolved. It cannot be used as proof of dispatch or delivery.
	if err := p.saveUsage([]eventUsage{p.usage(st, token, "withdrawn", 0, 0)}); err != nil && p.service.Logger != nil {
		p.service.Logger.Printf("edge reservation withdrawal transaction=%s: %v", token, err)
	}
}

func (p *eventPlane) logAdmission(token, outcome string, began, queued, persisted time.Time) {
	if logger := p.service.Logger; logger != nil {
		writeEdgeStructuredLog(logger.Writer(), map[string]any{
			"event_type": "edge_transfer_admission", "transaction": token, "outcome": outcome,
			"acquire_ms": queued.Sub(began).Milliseconds(), "journal_ms": persisted.Sub(queued).Milliseconds(),
			"recheck_ms": time.Since(persisted).Milliseconds(), "observed_at": time.Now().UTC(),
		})
	}
}

func (st *eventStream) observation(token string) edgeProxyObservation {
	r := &st.pool.route
	u := r.Upstreams[0]
	return edgeProxyObservation{ReceivedAt: st.start.UTC(), Host: r.Hostname, Route: *r, NetworkRoute: r,
		BundleVersion: st.bundle, ReleaseID: u.ReleaseID, ReleaseRole: u.Role, TrafficWeight: u.Weight,
		Method: st.method, Path: st.path, Protocol: st.protocol, ProxyProtocol: st.protocol, ClientIP: st.client,
		TraceID: token, EdgeRequestID: token, StatusCode: st.status, TTFB: st.ttfb, RequestBytes: st.length,
		Duration: time.Since(st.start), Upload: st.length > 0, Streaming: true, SSE: true, CacheStatus: edgeCacheStatusBypass}
}

// HAProxy supplies an ordered batch. Validate against a private copy before
// fsync. Durability precedes every release, including early responses. Only
// receipt handlers serialize. New grants never hold the stream lock on I/O.
func (p *eventPlane) receipt(body string) bool {
	p.receiptMu.Lock()
	defer p.receiptMu.Unlock()
	type change struct {
		stream   *eventStream
		next     eventStream
		stage    string
		terminal bool
		up, down int64
	}
	changes := map[string]*change{}
	for line := range strings.SplitSeq(body, "\n") {
		fields := strings.Split(line, " ")
		if len(fields) != 4 || !relayValidID(fields[0]) {
			return false
		}
		key, stage := fields[0], fields[1]
		up, err := strconv.ParseInt(fields[2], 10, 64)
		down, err2 := strconv.ParseInt(fields[3], 10, 64)
		if err != nil || err2 != nil || up < 0 || down < 0 {
			return false
		}
		update := changes[key]
		if update == nil {
			p.mu.Lock()
			st := p.active[key]
			if st != nil && st.offer != nil {
				// A canceled proxy may report before its claim reaches us.
				// Fence the delayed claim before releasing the lock for I/O.
				if stage != "withdrawn" || up != 0 || down != 0 {
					p.mu.Unlock()
					return false
				}
				// Keep the expiry armed until commit. A malformed trailing
				// record or a failed fsync must not convert this into a claim.
				st.canceled = true
			}
			p.mu.Unlock()
			if st == nil {
				continue
			}
			update = &change{stream: st, next: *st}
			changes[key] = update
		}
		if update.terminal {
			continue
		}
		st := &update.next
		switch stage {
		case "withdrawn":
			if up != 0 || down != 0 || st.sequence != 1 || st.uploaded || st.status != 0 || st.progressUp != 0 || st.progressDown != 0 {
				return false
			}
			update.stage, update.terminal = stage, true
		case "headers":
			if up < 200 || up > maxObservedStatus || down != 0 {
				return false
			}
			if st.status == 0 {
				st.status, st.ttfb = int(up), time.Since(st.start)
			}
		case "upload":
			if up != st.length || down != 0 {
				return false
			}
			if !st.uploaded {
				st.uploaded = true
				if up > 0 {
					update.stage, update.up, update.down = "uploaded", up, st.progressDown
					st.progressUp = up
				}
			}
		case "progress":
			if up > st.length {
				return false
			}
			if up <= st.progressUp && down <= st.progressDown {
				continue
			}
			st.progressUp, st.progressDown = max(up, st.progressUp), max(down, st.progressDown)
			update.stage, update.up, update.down = "progress", st.progressUp, st.progressDown
		case "ok", "abort":
			if up > st.length || up < st.progressUp || down < st.progressDown {
				return false
			}
			update.stage, update.up, update.down = stage, up, down
			update.terminal = true
		default:
			return false
		}
	}
	var batch []eventUsage
	for token, c := range changes {
		if c.stage != "" {
			batch = append(batch, p.usage(&c.next, token, c.stage, c.up, c.down))
		}
	}
	if len(batch) != 0 && p.saveUsage(batch) != nil {
		return false
	}
	for token, c := range changes {
		st := c.stream
		st.sequence = c.next.sequence
		st.progressUp, st.progressDown = c.next.progressUp, c.next.progressDown
		if st.status == 0 && c.next.status != 0 {
			st.status, st.ttfb = c.next.status, c.next.ttfb
			st.flow.recordOrigin(st.status, false)
			st.flow.headers()
		}
		if c.next.uploaded && !st.uploaded {
			st.uploaded = true
			st.flow.uploadDone()
		}
		if c.terminal {
			p.finishStream(st, token, c.stage, c.up, c.down)
		}
	}
	return true
}

func (p *eventPlane) finishStream(st *eventStream, token, stage string, up, down int64) {
	p.mu.Lock()
	if st.offer != nil {
		st.offer.Stop()
	}
	delete(p.active, token)
	p.mu.Unlock()
	defer p.endRequest()
	s := p.service
	defer atomic.AddInt64(&s.activeProxyRequests, -1)
	defer st.flow.finish()
	if stage == "withdrawn" {
		return
	}
	obs := st.observation(token)
	obs.DispatchWait = st.flow.wait
	obs.RequestBodyReadBytes, obs.ResponseBytes = up, down
	obs.RequestBodyEOF = st.uploaded && up == st.length
	obs.Proxied, obs.OriginGotConn = st.status != 0, st.status != 0
	if st.status == 0 {
		obs.StatusCode = 502
		obs.UpstreamError = "proxy ended without origin headers"
		st.flow.recordOrigin(0, true)
	} else if stage != "ok" {
		obs.ResponseWriteErrorKind = "incomplete"
	} else if obs.RequestBodyEOF {
		s.recordBusinessSuccess(obs, st.start)
	}
	s.recordProxyObservation(obs)
	s.logProxyObservation(obs)
}

// This handler is private to the same-UID proxy over a mode-0600 Unix
// socket. It is never mounted on the public or management HTTP mux.
func (p *eventPlane) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != "POST" {
		w.WriteHeader(405)
		return
	}
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 8192))
	if err != nil {
		w.WriteHeader(413)
		return
	}
	switch r.URL.Path {
	case "/grant":
		out, code := p.admit(r.Context(), string(raw))
		w.WriteHeader(code)
		_, _ = io.WriteString(w, out)
	case "/claim":
		pool := p.claim(string(raw))
		if pool == "" {
			w.WriteHeader(503)
			return
		}
		_, _ = io.WriteString(w, pool)
	case "/announcements":
		_, _ = io.WriteString(w, p.announcements(time.Now()))
	case "/receipt":
		if !p.receipt(string(raw)) {
			w.WriteHeader(400)
			return
		}
		_, _ = fmt.Fprint(w, "ok")
	default:
		w.WriteHeader(404)
	}
}

// Checkpoints are best-effort cumulative evidence. The durable pending
// record remains unresolved without an ordered terminal receipt. Limit
// queued metadata regardless of disk latency and leave backpressure on
// the nonblocking sender when this queue fills.
func (p *eventPlane) collectProgress(conn *net.UnixConn) {
	frames := make(chan string, 1024)
	done := make(chan struct{})
	go func() {
		defer close(done)
		for line := range frames {
			batch := progressBatch(line, frames)
			if !p.receipt(strings.Join(batch, "\n")) && p.service.Logger != nil {
				p.service.Logger.Print("edge progress checkpoint not persisted")
			}
		}
	}()
	var buf [128]byte
	for {
		n, err := conn.Read(buf[:])
		if err != nil {
			break
		}
		if n > 42 && n < len(buf) && string(buf[32:42]) == " progress " {
			frames <- string(buf[:n])
		}
	}
	close(frames)
	<-done
}

// A checkpoint represents a minute of progress. Accumulate up to 100 ms
// of these snapshots before taking the receipt lock. Sparse streams would
// otherwise cause one fsync per frame on the same path as a new upload.
// Pending grants and terminal receipts never wait for this timer.
func progressBatch(first string, frames <-chan string) []string {
	batch := []string{first}
	timer := time.NewTimer(100 * time.Millisecond)
	defer timer.Stop()
	for len(batch) < 64 {
		select {
		case next, ok := <-frames:
			if !ok {
				return batch
			}
			batch = append(batch, next)
		case <-timer.C:
			return batch
		}
	}
	return batch
}
