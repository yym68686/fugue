package edge

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/netip"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"fugue/internal/model"
	"fugue/internal/routeproof"
	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	observationMedia = "application/vnd.fugue.edge-public-h3+json"
	instanceHeader   = "X-Fugue-Host-Instance"
	epochHeader      = "X-Fugue-Host-Epoch"
	invocationHeader = "X-Fugue-Host-Invocation"
	listenerHeader   = "X-Fugue-Route-Listener"
)

// Only the paired control channel sees the launch identity. The public proof
// discloses a nonce-bound digest, so a response from a different invocation
// cannot renew discovery even when it has the same certificate and route.
func (p hostProbe) listener(nonce string) string {
	return eventHash([]byte(strings.Join([]string{"fugue.edge-listener/v1", p.Node, p.Group, p.Instance, p.Epoch, p.Invocation, nonce}, "\n")))
}

func (s *Service) probeIdentity() hostProbe {
	return hostProbe{Node: s.Config.EdgeID, Group: s.Config.EdgeGroupID, Instance: s.Config.EdgeInstanceUID,
		Epoch: s.Config.EdgeReleaseEpoch, Invocation: s.hostDiscovery.invocation}
}

// One approved peer address, taken from Fleet. Each round has a time budget
// and advances from the previous stopping point if a large set was slow.
type hostObserver struct {
	address netip.AddrPort
	roots   *x509.CertPool
	mu      sync.Mutex
	last    time.Time
	cursor  int
}

func newHostObserver(raw string) (*hostObserver, error) {
	ip, err := netip.ParseAddr(raw)
	if err != nil || !ip.IsGlobalUnicast() || ip.Is4In6() || ip.Zone() != "" || privateGatewayAddress(ip) {
		return nil, errors.New("public HTTP/3 observation requires a public peer address")
	}
	return &hostObserver{address: netip.AddrPortFrom(ip, 443)}, nil
}

func (g *serviceGateway) serveHostObservation(w http.ResponseWriter, r *http.Request, gen uint64) {
	o := g.observer
	if o == nil {
		w.WriteHeader(http.StatusNotFound)
		return
	}
	for _, key := range []string{instanceHeader, epochHeader, invocationHeader} {
		if len(r.Header.Values(key)) != 1 || !eventID.MatchString(r.Header.Get(key)) {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
	}
	if !o.mu.TryLock() {
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	defer o.mu.Unlock()
	now := time.Now().UTC()
	if now.Sub(o.last) < 15*time.Second {
		w.WriteHeader(http.StatusTooManyRequests)
		return
	}
	idx := g.service.currentRouteIndex()
	if idx == nil || idx.publication.Candidate || !idx.validUntil.After(now) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	o.last = now
	p := hostProbe{Node: g.peer, Group: g.service.Config.EdgeGroupID, Instance: r.Header.Get(instanceHeader),
		Epoch: r.Header.Get(epochHeader), Invocation: r.Header.Get(invocationHeader),
		Issued: now, Until: now.Add(100 * time.Second), Domains: make(map[string]domainProbe)}
	ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
	defer cancel()
	// The peer cannot supply a domain, path or origin. Only probe root
	// routes in this receiver's selected, currently authorized publication.
	hosts := make([]string, 0, len(idx.byHost))
	for name := range idx.byHost {
		item, fallback, owner := idx.match(name, "/")
		if item == nil || owner != idx || fallback || item.proofDigest == "" || item.route.Status != model.EdgeRouteStatusActive ||
			!g.service.routeAllowedForThisEdge(item.route) || g.service.routeExcluded(item.route) || len(validation.IsDNS1123Subdomain(name)) != 0 {
			continue
		}
		hosts = append(hosts, name)
	}
	sort.Strings(hosts)
	o.observe(ctx, idx, hosts, &p)
	current, active := g.service.cacheWarmupActivation()
	if !active || current != gen || g.service.Config.Draining || !idx.validUntil.After(time.Now()) || r.Context().Err() != nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	// Never sign an observation for a root whose authorization changed
	// during the round. A pure lease renewal can retain identical proofs.
	live := g.service.currentRouteIndex()
	if live == nil || live.publication.Candidate || !live.validUntil.After(time.Now()) {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	for host, proof := range p.Domains {
		item, fallback, owner := live.match(host, "/")
		if item == nil || fallback || owner != live || item.proofDigest != proof.Root ||
			item.route.Status != model.EdgeRouteStatusActive || !g.service.routeAllowedForThisEdge(item.route) || g.service.routeExcluded(item.route) {
			delete(p.Domains, host)
		}
	}
	p.Signature = ed25519.Sign(g.projection.signer, p.message())
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("Content-Type", observationMedia)
	_ = json.NewEncoder(w).Encode(p)
}

func (o *hostObserver) observe(ctx context.Context, idx *edgeRouteIndex, hosts []string, p *hostProbe) {
	if len(hosts) == 0 {
		return
	}
	var wg sync.WaitGroup
	work := make(chan string)
	var mu sync.Mutex
	for range min(6, len(hosts)) {
		wg.Go(func() {
			for host := range work {
				item, _, _ := idx.match(host, "/")
				leaf, err := publicHostLeaf(ctx, o.address, host, item.proofDigest, *p, o.roots)
				if err == nil {
					mu.Lock()
					p.Domains[host] = domainProbe{Root: item.proofDigest, Leaf: leaf}
					mu.Unlock()
				}
			}
		})
	}
	for range hosts {
		select {
		case <-ctx.Done():
			close(work)
			wg.Wait()
			return
		case work <- hosts[o.cursor%len(hosts)]:
			o.cursor = (o.cursor + 1) % len(hosts)
		}
	}
	close(work)
	wg.Wait()
}

func publicHostLeaf(parent context.Context, dest netip.AddrPort, host, root string, p hostProbe, roots *x509.CertPool) (string, error) {
	ctx, cancel := context.WithTimeout(parent, 4*time.Second)
	defer cancel()
	trust := &tls.Config{MinVersion: tls.VersionTLS13, RootCAs: roots, ServerName: host}
	transport := &http3.Transport{TLSClientConfig: trust, MaxResponseHeaderBytes: 32 << 10, Dial: func(ctx context.Context, _ string, c *tls.Config, q *quic.Config) (*quic.Conn, error) {
		return quic.DialAddrEarly(ctx, dest.String(), c, q)
	}}
	defer transport.Close()
	req, err := http.NewRequestWithContext(ctx, http.MethodHead, "https://"+host+"/", nil)
	if err != nil {
		return "", err
	}
	var n [16]byte
	if _, err = rand.Read(n[:]); err != nil {
		return "", err
	}
	nonce := hex.EncodeToString(n[:])
	req.Header.Set(routeproof.RequestHeader, "1")
	req.Header.Set(routeproof.NonceHeader, nonce)
	req.Header.Set("Cache-Control", "no-cache")
	res, err := transport.RoundTrip(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusNoContent || res.ProtoMajor != 3 || res.TLS == nil || res.TLS.NegotiatedProtocol != "h3" ||
		len(res.TLS.VerifiedChains) == 0 || len(res.TLS.PeerCertificates) == 0 {
		return "", errors.New("no public QUIC proof")
	}
	for header, want := range map[string]string{routeproof.NonceHeader: nonce, routeproof.DigestHeader: root,
		routeproof.EdgeHeader: p.Node, routeproof.GroupHeader: p.Group, listenerHeader: p.listener(nonce)} {
		if len(res.Header.Values(header)) != 1 || res.Header.Get(header) != want {
			return "", errors.New("different public listener or route")
		}
	}
	until, err := time.Parse(time.RFC3339Nano, res.Header.Get(routeproof.ExpiryHeader))
	if err != nil || !until.After(time.Now()) || len(res.Header.Values(routeproof.ExpiryHeader)) != 1 {
		return "", errors.New("expired public proof")
	}
	return eventHash(res.TLS.PeerCertificates[0].Raw), nil
}

// Fetch independently of the routing loop. A slow or disconnected verifier
// cannot delay dispatch, extend an expired receipt, or select a new route.
func (s *Service) refreshHostObservation(parent context.Context) error {
	p := s.probeIdentity()
	ctx, cancel := context.WithTimeout(parent, 35*time.Second)
	defer cancel()
	q := url.Values{"edge_id": {p.Node}, "edge_group_id": {p.Group}}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.RouteBundleSource.URL+"?"+q.Encode(), nil)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", observationMedia)
	req.Header.Set(instanceHeader, p.Instance)
	req.Header.Set(epochHeader, p.Epoch)
	req.Header.Set(invocationHeader, p.Invocation)
	res, err := s.RouteBundleHTTPClient.Transport.RoundTrip(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK || res.Header.Get("Content-Type") != observationMedia {
		return errors.New("public observation unavailable")
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
	if err != nil {
		return err
	}
	s.observeHostProbe(data, time.Now())
	if s.hostDiscovery.current.Load() == nil {
		return errors.New("invalid public observation")
	}
	return nil
}

func (s *Service) watchHostObservations(ctx context.Context) {
	timer := time.NewTimer(2 * time.Second)
	defer timer.Stop()
	unhealthy := false
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		// Each discovery round asks the peer to open new QUIC connections
		// back to this listener. Do not repopulate a drained host while
		// Fleet verifies that the current owner has no remaining clients.
		// A round already in progress has its own deadline.
		if s.draining() {
			timer.Reset(2 * time.Second)
			continue
		}
		err := s.refreshHostObservation(ctx)
		if ctx.Err() != nil {
			return
		}
		if err != nil && !unhealthy {
			s.Logger.Print("standalone HTTP/3 public proof unavailable")
		}
		if err == nil && unhealthy {
			s.Logger.Print("standalone HTTP/3 public proof reader recovered")
		}
		unhealthy = err != nil
		timer.Reset(25 * time.Second)
	}
}
