package edge

import (
	"context"
	"crypto/ed25519"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/model"
)

// The paired observer issues this statement only after an independent public
// QUIC probe has checked the leaf and HEAD / proof at the selected address.
// A restart requires new evidence even when the release did not change.
type hostProbe struct {
	Node       string                 `json:"node"`
	Group      string                 `json:"group"`
	Instance   string                 `json:"instance"`
	Epoch      string                 `json:"epoch"`
	Invocation string                 `json:"invocation"`
	Issued     time.Time              `json:"issued"`
	Until      time.Time              `json:"until"`
	Domains    map[string]domainProbe `json:"domains"`
	Signature  []byte                 `json:"signature,omitempty"`
}
type domainProbe struct {
	Root string `json:"root"`
	Leaf string `json:"leaf"`
}

func (p hostProbe) message() []byte {
	p.Signature = nil
	data, _ := json.Marshal(p)
	return append([]byte("fugue.edge-public-h3/v1\n"), data...)
}

type hostDiscovery struct {
	tcp, quic  atomic.Int64
	pub        ed25519.PublicKey
	invocation string
	current    atomic.Pointer[hostProbe]
	address    netip.AddrPort
	leaves     atomic.Pointer[map[string]*x509.Certificate]
}

func (d *hostDiscovery) setLeaves(certs map[string][]byte) error {
	if d == nil {
		return nil
	}
	parsed, err := parseWorkerCertificates(certs)
	if err != nil {
		return err
	}
	leaves := make(map[string]*x509.Certificate, len(certs))
	for domain, pair := range parsed {
		leaves[domain] = pair.Leaf
	}
	d.leaves.Store(&leaves)
	return nil
}

func (s *Service) observeHostProbe(data []byte, now time.Time) {
	d := s.hostDiscovery
	var p hostProbe
	if len(data) > 1<<20 || json.Unmarshal(data, &p) != nil || p.Node != s.Config.EdgeID || p.Group != s.Config.EdgeGroupID ||
		p.Instance != s.Config.EdgeInstanceUID || p.Epoch != s.Config.EdgeReleaseEpoch ||
		p.Invocation != d.invocation || p.Issued.After(now) || !p.Until.After(now) || p.Until.Sub(p.Issued) > 2*time.Minute ||
		!ed25519.Verify(d.pub, p.message(), p.Signature) {
		d.current.Store(nil)
		return
	}
	d.current.Store(&p)
}

func (s *Service) startHostDiscovery(ctx context.Context, root string, address netip.AddrPort, certs map[string][]byte) error {
	// A paired Worker already has a verifier pinned to this recipient.
	// The signed observation has a distinct message context and lifetime.
	paired := s.gateway != nil && s.gateway.projection != nil
	var key []byte
	var err error
	if paired {
		key = s.gateway.projection.verifier
	} else {
		path := filepath.Join(root, "public-probe.pub")
		if _, err := os.Lstat(path); os.IsNotExist(err) {
			return nil
		}
		key, err = readBoundedPrivateFile(path, ed25519.PublicKeySize)
	}
	id := os.Getenv("INVOCATION_ID")
	if err != nil || len(key) != ed25519.PublicKeySize || !eventID.MatchString(id) {
		return errors.New("invalid public probe verification key or missing service invocation")
	}
	s.hostDiscovery = &hostDiscovery{pub: key, invocation: id, address: address}
	if err := s.hostDiscovery.setLeaves(certs); err != nil {
		return err
	}
	if paired {
		go s.watchHostObservations(ctx)
		return nil
	}
	go func() {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		for {
			data, err := readBoundedPrivateFile("/run/fugue-host/public-h3.json", 1<<20)
			if err != nil {
				s.hostDiscovery.current.Store(nil)
			} else {
				s.observeHostProbe(data, time.Now())
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return nil
}

func (s *Service) hostListenerDecision(host string, now time.Time) discoveryDecision {
	d := s.hostDiscovery
	p, leaves := d.current.Load(), d.leaves.Load()
	if p == nil || leaves == nil {
		return discoveryDecision{reason: discoveryUnobserved}
	}
	if !p.Until.After(now) || now.Before(p.Issued) {
		return discoveryDecision{reason: listenerExpired}
	}
	domain, ok := p.Domains[host]
	idx := s.currentRouteIndex()
	if !ok || domain.Leaf == "" || (*leaves)[host] == nil || domain.Leaf != eventHash((*leaves)[host].Raw) || idx == nil || idx.publication.Candidate || !idx.validUntil.After(now) {
		return discoveryDecision{reason: routeUnconfirmed}
	}
	match, fallback, owner := idx.match(host, "/")
	if match == nil || fallback || owner != idx || domain.Root == "" || domain.Root != match.proofDigest ||
		!s.routeAllowedForThisEdge(match.route) || s.routeExcluded(match.route) {
		return discoveryDecision{reason: rootUnavailable}
	}
	return discoveryDecision{reason: discoveryAllowed, validUntil: p.Until}
}

// HAProxy cannot yield on some early responses. Share a short-lived
// snapshot per authorized pool rather than waiting on a response callback.
func (p *eventPlane) announcements(now time.Time) string {
	if !p.host || p.service.hostDiscovery == nil {
		return ""
	}
	p.mu.Lock()
	pools, disabled := p.pools, p.draining || p.suspended
	p.mu.Unlock()
	if disabled {
		return ""
	}
	idx := p.service.currentRouteIndex()
	if idx == nil {
		return ""
	}
	var lines strings.Builder
	for _, pool := range pools {
		if !pool.until.After(now) {
			continue
		}
		root, _, owner := idx.match(pool.route.Hostname, "/")
		if root == nil || owner != idx || root.proofDigest != pool.endpoint.Proof {
			continue
		}
		obs := edgeProxyObservation{Host: pool.route.Hostname, Route: pool.route, BundleVersion: idx.bundleVersion, Protocol: "HTTP/2.0"}
		d := p.service.responseDiscovery(&obs, now)
		if p.service.discoveryOutcome(d, now) != discoveryAllowed {
			continue
		}
		until := min(now.Add(3*time.Second).Unix(), d.validUntil.Unix(), pool.until.Unix())
		if until > now.Unix() {
			fmt.Fprintf(&lines, "%s %d\n", pool.name, until)
		}
	}
	return lines.String()
}

// DNS readiness is a TCP property. UDP proof and its domain-specific
// lifetime govern Alt-Svc independently. A sample handshake checks the
// active listener, while the snapshot must cover every eligible name.
func (s *Service) heartbeatTLS(ctx context.Context, status Status) (string, string, *time.Time) {
	d := s.hostDiscovery
	if d == nil {
		return s.edgeTLSHeartbeatStatus(status)
	}
	now := time.Now().UTC()
	index, leaves := s.currentRouteIndex(), d.leaves.Load()
	if leaves == nil || index == nil || index.publication.Candidate || !index.validUntil.After(now) {
		return model.EdgeTLSStatusPending, "waiting for current host publication", nil
	}
	sample := ""
	for name, entries := range index.byHost {
		for _, item := range entries {
			if !s.hostTLSAllowed(item.route, index) {
				continue
			}
			leaf := (*leaves)[name]
			if leaf == nil || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) || leaf.VerifyHostname(name) != nil {
				return model.EdgeTLSStatusPending, "incomplete host certificate coverage", nil
			}
			if sample == "" || name < sample {
				sample = name
			}
			break
		}
	}
	if sample == "" {
		return model.EdgeTLSStatusPending, "no authorized host certificate", nil
	}
	if probeTCP(ctx, d.address, sample, (*leaves)[sample]) != nil {
		return model.EdgeTLSStatusError, "host TLS listener check failed", nil
	}
	at := time.Now().UTC()
	if index != s.currentRouteIndex() || d.leaves.Load() != leaves || !index.validUntil.After(at) {
		return model.EdgeTLSStatusPending, "host selection changed during TLS check", nil
	}
	return model.EdgeTLSStatusReady, "host TLS listener and certificate coverage verified", &at
}

// Safe while the caller holds s.mu. Listener proofs additionally check the
// TLS leaf, invocation, bundle digest and durable route index.
func (s *Service) appliedListener(status Status, version string) bool {
	if s.hostDiscovery == nil {
		return s.Config.CaddyEnabled && status.CaddyAppliedVersion == version && status.CaddyLastError == ""
	}
	return s.appliedHostIndex(version) != nil
}

func (s *Service) appliedHostIndex(version string) *edgeRouteIndex {
	if s.hostDiscovery == nil || s.Config.CaddyEnabled || s.hostDiscovery.leaves.Load() == nil {
		return nil
	}
	index := s.routeIndex.Load()
	if version == "" || index == nil || index.bundleVersion != version ||
		index.publication.Candidate || !index.validUntil.After(time.Now()) {
		return nil
	}
	return index
}

func (s *Service) runHostServingObservations(ctx context.Context) {
	timer := time.NewTimer(0)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
		}
		attempt, cancel := context.WithTimeout(ctx, 75*time.Second)
		err := s.SyncPlatformServingOnce(attempt)
		cancel()
		if err != nil && s.Logger != nil && ctx.Err() == nil {
			s.Logger.Printf("host serving observation incomplete: %s", servingErrorClass(err))
		}
		timer.Reset(30 * time.Second)
	}
}
