package edge

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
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
	service  *Service
	pools    map[string]*eventPool // immutable, keyed by signed route digest
	mu       sync.Mutex
	draining bool
	active   map[string]*eventStream
}

type eventStream struct {
	flow                                   *edgeFlow
	pool                                   *eventPool
	start                                  time.Time
	client, method, path, protocol, bundle string
	length                                 int64
	status                                 int
	ttfb                                   time.Duration
	uploaded                               bool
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
	return true
}

// Caller holds p.mu through final selection and grant registration.
func (p *eventPlane) selectPool(host, uri string, now time.Time) (*eventPool, string) {
	s := p.service
	index := s.currentRouteIndex()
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
	p.mu.Unlock()
	if pool == nil {
		return "", 503
	}
	s := p.service
	s.flows.observeProtocol(proto)
	q := flowRequest{originKey: pool.name, bytes: s.flows.streamReservation(), wait: time.Second}
	// Only the mux owns a request buffer. Retain the extra reservation
	// until its filter has observed EOM, including on an early response.
	if length > 0 {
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
	p.mu.Lock()
	defer p.mu.Unlock()
	// Queuing must not authorize a retired endpoint or an old release.
	current, version := p.selectPool(host, uri, time.Now())
	if current == nil || current.name != pool.name || version != bundle || ctx.Err() != nil || p.draining {
		f.finish()
		return "", 503
	}
	stream.pool = current
	p.active[token] = stream
	atomic.AddInt64(&s.activeProxyRequests, 1)
	return token + " " + pool.name, 200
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

// Receipt delivery is at least once. Only the first transition for a live
// token can change its reservation, dispatch window or terminal usage.
func (p *eventPlane) receipt(line string) bool {
	fields := strings.Split(line, " ")
	if len(fields) != 4 || len(fields[0]) != 32 {
		return false
	}
	token, stage := fields[0], fields[1]
	up, err := strconv.ParseInt(fields[2], 10, 64)
	down, err2 := strconv.ParseInt(fields[3], 10, 64)
	if err != nil || err2 != nil || up < 0 || down < 0 {
		return false
	}
	p.mu.Lock()
	st := p.active[token]
	if st == nil {
		p.mu.Unlock()
		return true
	}
	if stage == "headers" || stage == "upload" {
		defer p.mu.Unlock()
		if stage == "headers" {
			if up < 200 || up > 599 {
				return false
			}
			if st.status == 0 {
				st.status, st.ttfb = int(up), time.Since(st.start)
				st.flow.recordOrigin(st.status, false)
				st.flow.headers()
			}
		} else if up == st.length && !st.uploaded {
			st.uploaded = true
			st.flow.uploadDone()
		}
		return true
	}
	if stage != "ok" && stage != "abort" {
		p.mu.Unlock()
		return false
	}
	delete(p.active, token)
	p.mu.Unlock()
	s := p.service
	defer atomic.AddInt64(&s.activeProxyRequests, -1)
	defer st.flow.finish()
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
	return true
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
	case "/receipt":
		for line := range strings.SplitSeq(string(raw), "\n") {
			if !p.receipt(line) {
				w.WriteHeader(400)
				return
			}
		}
		_, _ = fmt.Fprint(w, "ok")
	default:
		w.WriteHeader(404)
	}
}
