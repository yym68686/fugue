package edge

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"fugue/internal/config"
	"fugue/internal/model"
)

const (
	factPath             = "/v1/edge/peer-request-facts"
	factMedia            = "application/vnd.fugue.edge-request-facts+json"
	factSessionHeader    = "X-Fugue-Fact-Session"
	factBatchHeader      = "X-Fugue-Fact-Batch"
	factAcceptedHeader   = "X-Fugue-Fact-Accepted"
	factBodyLimit        = 256 << 10
	factBatchLimit       = 64
	factReceiptLimit     = 1024
	factReceiptLifetimes = 2
)

// Diagnostic evidence is independent of the index that permits dispatch.
// Retain one preceding snapshot for requests spanning an ordinary rollover.
type factScope struct {
	activation       uint64
	routes, previous *edgeRouteIndex
}

type factReceipt struct {
	at       time.Time
	digest   [32]byte
	accepted int
}

type factReceiver struct {
	session string
	scope   atomic.Pointer[factScope]
	mu      sync.Mutex
	recent  map[string]factReceipt
}

func newFactReceiver() *factReceiver {
	return &factReceiver{session: rand.Text(), recent: make(map[string]factReceipt)}
}

// A cold receiver may return a verified 304 without caching another
// projection. Only a byte-identical selected publication may stand in for it.
func (g *serviceGateway) advertiseFacts(w http.ResponseWriter, res *http.Response, gen uint64) {
	dst := g.factsIn
	if dst == nil {
		return
	}
	peer := g.published.Load()
	var idx *edgeRouteIndex
	if peer != nil {
		if peer.denied || peer.activation != gen {
			return
		}
		idx = peer.routes
	}
	if idx == nil {
		idx = g.service.currentRouteIndex()
	}
	if idx == nil || idx.publication.Candidate || !idx.validUntil.After(time.Now()) {
		return
	}
	b := model.EdgeRouteBundle{Version: idx.bundleVersion, Generation: idx.publication.Generation, EdgeGroupID: idx.edgeGroupID}
	p, err := routePublicationFromResponse(res.Header, b, idx.edgeGroupID)
	if err != nil || p.Generation != idx.publication.Generation || p.PublicationSequence != idx.publication.PublicationSequence || p.RecoveryEpoch != idx.publication.RecoveryEpoch {
		return
	}
	prior := dst.scope.Load()
	if prior == nil || prior.activation != gen || prior.routes != idx {
		next := &factScope{activation: gen, routes: idx}
		if prior != nil && prior.activation == gen {
			next.previous = prior.routes
			if prior.routes.bundleVersion == idx.bundleVersion {
				next.previous = prior.previous
			}
		}
		if !dst.scope.CompareAndSwap(prior, next) {
			return
		}
	}
	w.Header().Set(factSessionHeader, dst.session)
}

// Bound allocations by the record count as well as the wire size.
// Validate the entire frame before the first log write.
func decodeHostFacts(raw []byte) []hostRequestFact {
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if start, err := d.Token(); err != nil || start != json.Delim('[') {
		return nil
	}
	var facts []hostRequestFact
	for d.More() {
		var item hostRequestFact
		if len(facts) == factBatchLimit || d.Decode(&item) != nil {
			return nil
		}
		facts = append(facts, item)
	}
	if end, err := d.Token(); err != nil || end != json.Delim(']') {
		return nil
	}
	if _, err := d.Token(); err != io.EOF {
		return nil
	}
	return facts
}

func (g *serviceGateway) receiveFacts(w http.ResponseWriter, r *http.Request) {
	dst := g.factsIn
	if dst == nil || r.Method != http.MethodPost || r.URL.RawQuery != "" || r.URL.ForceQuery || r.URL.EscapedPath() != factPath ||
		len(r.Header.Values("Authorization")) != 0 || len(r.Header.Values(gatewayProof)) != 0 || r.Header.Get("Content-Type") != factMedia ||
		len(r.Header.Values(factSessionHeader)) != 1 || r.Header.Get(factSessionHeader) != dst.session {
		w.WriteHeader(http.StatusForbidden)
		return
	}
	batch := r.Header.Get(factBatchHeader)
	if len(r.Header.Values(factBatchHeader)) != 1 || !eventID.MatchString(batch) {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	if r.ContentLength <= 0 || r.ContentLength > factBodyLimit {
		w.WriteHeader(http.StatusRequestEntityTooLarge)
		return
	}
	if !dst.mu.TryLock() {
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	defer dst.mu.Unlock()
	c := http.NewResponseController(w)
	if c.SetReadDeadline(time.Now().Add(4*time.Second)) == nil {
		defer c.SetReadDeadline(time.Time{})
	}
	raw, err := io.ReadAll(io.LimitReader(r.Body, factBodyLimit+1))
	if err != nil || int64(len(raw)) != r.ContentLength {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	now := time.Now()
	s := g.service
	gen, active := s.cacheWarmupActivation()
	scope := dst.scope.Load()
	peer := g.published.Load()
	if !active || s.Config.Draining || s.Logger == nil || scope == nil || scope.activation != gen ||
		!scope.routes.validUntil.After(now) || peer != nil && peer.denied {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	for id, receipt := range dst.recent {
		if now.Sub(receipt.at) > factReceiptLifetimes*factLifetime {
			delete(dst.recent, id)
		}
	}
	digest := sha256.Sum256(raw)
	receipt, known := dst.recent[batch]
	if known && receipt.digest != digest {
		w.WriteHeader(http.StatusConflict)
		return
	}
	if !known {
		if len(dst.recent) >= factReceiptLimit {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		facts := decodeHostFacts(raw)
		if len(facts) == 0 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		cfg := config.EdgeConfig{EdgeID: g.peer, EdgeGroupID: s.Config.EdgeGroupID}
		receipt = factReceipt{at: now, digest: digest}
		for _, f := range facts {
			fields := f.fields(scope, cfg, now)
			if fields != nil && writeEdgeStructuredLog(s.Logger.Writer(), fields) {
				receipt.accepted++
			}
		}
		dst.recent[batch] = receipt
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set(factBatchHeader, batch)
	w.Header().Set(factAcceptedHeader, strconv.Itoa(receipt.accepted))
	w.WriteHeader(http.StatusNoContent)
}
