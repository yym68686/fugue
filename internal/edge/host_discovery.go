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
	leaves     atomic.Pointer[hostLeaves]
	coverage   atomic.Pointer[hostTLSCoverage]
}

// Both readiness and serving proofs require a complete set. A route
// publication and the installed leaf table are independently immutable.
// Reuse a successful scan only while both and every lifetime still match.
type hostTLSCoverage struct {
	index          *edgeRouteIndex
	leaves         *hostLeaves
	sample         string
	checked, until time.Time
}

func (s *Service) coveredHostSample(index *edgeRouteIndex, leaves *hostLeaves, now time.Time) string {
	if index == nil || index.publication.Candidate || !index.validUntil.After(now) || leaves == nil {
		return ""
	}
	cache := &s.hostDiscovery.coverage
	if hit := cache.Load(); hit != nil && hit.index == index && hit.leaves == leaves && !now.Before(hit.checked) && now.Before(hit.until) {
		return hit.sample
	}
	check := hostTLSCoverage{index: index, leaves: leaves, checked: now, until: index.validUntil}
	for name, entries := range index.byHost {
		for _, item := range entries {
			if !s.hostTLSAllowed(item.route, index) {
				continue
			}
			leaf := leaves.current(name, now)
			if leaf == nil || leaf.VerifyHostname(name) != nil {
				return ""
			}
			check.until = minTime(check.until, leaf.NotAfter)
			if check.sample == "" || name < check.sample {
				check.sample = name
			}
			break
		}
	}
	if check.sample != "" {
		cache.Store(&check)
	}
	return check.sample
}

type hostLeaves map[string]*x509.Certificate

func (leaves *hostLeaves) current(host string, now time.Time) *x509.Certificate {
	if leaves == nil {
		return nil
	}
	leaf := (*leaves)[host]
	if leaf == nil || now.Before(leaf.NotBefore) || !now.Before(leaf.NotAfter) {
		return nil
	}
	return leaf
}

func (d *hostDiscovery) setLeaves(certs map[string][]byte) error {
	if d == nil {
		return nil
	}
	parsed, err := parseWorkerCertificates(certs)
	if err != nil {
		return err
	}
	d.leaves.Store(parsed.leaves())
	return nil
}

func (parsed workerCertificates) leaves() *hostLeaves {
	leaves := make(hostLeaves, len(parsed))
	for domain, pair := range parsed {
		leaves[domain] = pair.Leaf
	}
	return &leaves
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
	leaf := leaves.current(host, now)
	if !ok || domain.Leaf == "" || leaf == nil || domain.Leaf != eventHash(leaf.Raw) || idx == nil || idx.publication.Candidate || !idx.validUntil.After(now) {
		return discoveryDecision{reason: routeUnconfirmed}
	}
	match, fallback, owner := idx.match(host, "/")
	if match == nil || fallback || owner != idx || domain.Root == "" || domain.Root != match.proofDigest ||
		!s.routeAllowedForThisEdge(match.route) || s.routeExcluded(match.route) {
		return discoveryDecision{reason: rootUnavailable}
	}
	return discoveryDecision{reason: discoveryAllowed, validUntil: minTime(leaf.NotAfter, p.Until)}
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
	sample := s.coveredHostSample(index, leaves, now)
	if sample == "" {
		return model.EdgeTLSStatusPending, "incomplete host certificate coverage", nil
	}
	if probeTCP(ctx, d.address, sample, (*leaves)[sample]) != nil {
		return model.EdgeTLSStatusError, "host TLS listener check failed", nil
	}
	at := time.Now().UTC()
	if index != s.currentRouteIndex() || d.leaves.Load() != leaves || s.coveredHostSample(index, leaves, at) != sample {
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
	if s.hostDiscovery == nil || s.Config.CaddyEnabled {
		return nil
	}
	index := s.routeIndex.Load()
	if version == "" || index == nil || index.bundleVersion != version ||
		s.coveredHostSample(index, s.hostDiscovery.leaves.Load(), time.Now()) == "" {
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
			s.servingObservations.mu.Lock()
			last := s.servingObservations.latest
			s.servingObservations.mu.Unlock()
			s.Logger.Printf("host serving observation incomplete: %s stage=%s channel=%s fence=%d failed_routes=%d/%d failed_tls=%d/%d negative_reports=%d/%d",
				servingErrorClass(err), last.Stage, last.Applied.Channel, last.Applied.Fence,
				last.Routes.Failed, last.Routes.Total, last.TLS.Failed, last.TLS.Total, last.Negative.Accepted, last.Negative.Attempted)
		}
		timer.Reset(30 * time.Second)
	}
}
