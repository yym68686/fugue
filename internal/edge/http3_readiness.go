package edge

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync/atomic"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
	"fugue/internal/originbinding"
)

const externalHTTP3Announcement = `h3=":443"; ma=60`

var kubernetesDNSLabel = regexp.MustCompile("^[a-z0-9](?:[-a-z0-9]*[a-z0-9])?$")

type http3Readiness struct {
	Status      string    `json:"status"`
	Group       string    `json:"group"`
	Node        string    `json:"node"`
	Generation  uint64    `json:"generation"`
	Slot        string    `json:"slot"`
	Worker      string    `json:"worker"`
	Image       string    `json:"image"`
	Authorities bool      `json:"authorities"`
	ValidUntil  time.Time `json:"valid_until"`
}

func validateExternalHTTP3ReadyURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil || strings.TrimSpace(raw) != raw || u.Scheme != "http" || u.User != nil ||
		u.Opaque != "" || u.Path != "/readyz" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return errors.New("FUGUE_EDGE_CADDY_HTTP3_READY_URL must be an internal HTTP readiness URL")
	}
	host, port, err := net.SplitHostPort(u.Host)
	labels := strings.Split(host, ".")
	if err != nil || port != "7834" || len(labels) != 3 || labels[2] != "svc" ||
		!kubernetesDNSLabel.MatchString(labels[0]) || !kubernetesDNSLabel.MatchString(labels[1]) {
		return errors.New("FUGUE_EDGE_CADDY_HTTP3_READY_URL must address a Kubernetes service on port 7834")
	}
	return nil
}

// The listener probe and every attempted announcement expose their own
// evidence. Never use a prior response or a successful probe as admission.
type discoveryDecision struct {
	host       string
	reason     discoveryReason
	observedAt time.Time
	validUntil time.Time
}

type discoveryReason uint8

const (
	discoveryUnobserved discoveryReason = iota
	discoveryAllowed
	discoveryDisabled
	listenerURLInvalid
	listenerUnreachable
	listenerNotReady
	listenerInvalid
	listenerExpired
	listenerAuthoritiesUnavailable
	activationUnavailable
	activationMismatch
	responseIneligible
	responseFallback
	responseHTTP3
	routeExcluded
	routeUnconfirmed
	routeExpired
	routeChanged
	routeHosted
	rootUnavailable
	originUnproven
	originExpired
	nodeMemoryExhausted
	workerMemoryExhausted
	descriptorsExhausted
	permitsOccupied
	discoveryReasonCount
)

var discoveryNames = [discoveryReasonCount]string{
	discoveryUnobserved: "unobserved", discoveryAllowed: "allowed", discoveryDisabled: "disabled",
	listenerURLInvalid: "listener_url_invalid", listenerUnreachable: "listener_unreachable",
	listenerNotReady: "listener_not_ready", listenerInvalid: "listener_invalid", listenerExpired: "listener_expired",
	listenerAuthoritiesUnavailable: "listener_authorities_unavailable",
	activationUnavailable:          "activation_unavailable", activationMismatch: "activation_mismatch",
	responseIneligible: "response_ineligible", responseFallback: "fallback", responseHTTP3: "already_http3",
	routeExcluded: "route_excluded", routeUnconfirmed: "route_unconfirmed", routeExpired: "route_expired",
	routeChanged: "route_changed", routeHosted: "hosted_route", rootUnavailable: "root_unavailable",
	originUnproven: "origin_unproven", originExpired: "origin_expired",
	nodeMemoryExhausted: "node_memory", workerMemoryExhausted: "worker_memory",
	descriptorsExhausted: "worker_descriptors", permitsOccupied: "worker_permits",
}

type http3Discovery struct {
	listener          atomic.Pointer[discoveryDecision]
	responses, proofs discoveryCounts
}

type discoveryCounts [discoveryReasonCount]struct {
	total    atomic.Uint64
	observed atomic.Int64
}

// Keep one bounded series per path and outcome. A scrape cannot initiate a
// probe, sample resources, reserve admission or observe host/tenant identity.
func (s *Service) writeDiscoveryMetrics(w io.Writer, now time.Time) {
	d := s.listenerDecision(now)
	fmt.Fprintf(w, "fugue_edge_http3_listener{reason=%q} 1\n", discoveryNames[d.reason])
	if !d.observedAt.IsZero() {
		fmt.Fprintf(w, "fugue_edge_http3_listener_observed_timestamp_seconds %d\n", d.observedAt.Unix())
	}
	if !d.validUntil.IsZero() {
		fmt.Fprintf(w, "fugue_edge_http3_listener_valid_until_timestamp_seconds %d\n", d.validUntil.Unix())
	}
	s.discovery.responses.write(w, "response")
	s.discovery.proofs.write(w, "proof")
}

func (c *discoveryCounts) write(w io.Writer, path string) {
	for reason, name := range discoveryNames {
		n := c[reason].total.Load()
		if n == 0 {
			continue
		}
		fmt.Fprintf(w, "fugue_edge_http3_discovery_total{path=%q,reason=%q} %d\n", path, name, n)
		fmt.Fprintf(w, "fugue_edge_http3_discovery_last_timestamp_seconds{path=%q,reason=%q} %d\n", path, name, c[reason].observed.Load())
	}
}

// Refresh independently of route publication and forwarding.
func (s *Service) monitorHTTP3Readiness(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		d := s.checkExternalHTTP3Readiness(ctx)
		prev := s.discovery.listener.Swap(&d)
		if (prev == nil || prev.reason != d.reason) && s.Logger != nil {
			s.Logger.Printf("edge_http3_listener reason=%s observed_at=%s valid_until=%s group=%s node=%s", discoveryNames[d.reason], d.observedAt.UTC().Format(time.RFC3339Nano), d.validUntil.UTC().Format(time.RFC3339Nano), s.Config.EdgeGroupID, s.Config.EdgeID)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func (s *Service) listenerDecision(now time.Time) discoveryDecision {
	if !s.Config.CaddyHTTP3ExternalIngress {
		return discoveryDecision{reason: discoveryDisabled}
	}
	current := s.discovery.listener.Load()
	if current == nil {
		return discoveryDecision{reason: discoveryUnobserved}
	}
	d := *current
	if d.reason == discoveryAllowed && !d.validUntil.After(now) {
		d.reason = listenerExpired
	}
	return d
}

// The UDP ingress authenticates each SNI with an ordinary HEAD / proof.
// A path-specific success alone cannot authorize discovery for the host.
func (s *Service) responseDiscovery(obs *edgeProxyObservation, now time.Time) discoveryDecision {
	var host string
	if obs != nil {
		host = obs.Host
	}
	d := s.discoveryFor(host, now)
	if d.reason != discoveryAllowed {
		return d
	}
	index := s.currentRouteIndex()
	switch {
	case obs == nil:
		d.reason = responseIneligible
	case obs.FallbackHit || obs.PeerFallback:
		d.reason = responseFallback
	case obs.Protocol == "HTTP/3.0":
		d.reason = responseHTTP3
	case s.routeExcluded(obs.Route):
		d.reason = routeExcluded
	case index == nil || index.publication.Candidate:
		d.reason = routeUnconfirmed
	case !index.validUntil.After(now):
		d.reason = routeExpired
	case index.bundleVersion == "" || index.bundleVersion != obs.BundleVersion:
		d.reason = routeChanged
	}
	if d.reason != discoveryAllowed {
		return d
	}
	if _, hosted := index.hosted[obs.Host]; hosted {
		d.reason = routeHosted
		return d
	}
	route, found, fallback, _, _ := index.routeForRequest(obs.Host, "/")
	if !found || fallback || route.Status != model.EdgeRouteStatusActive || s.routeExcluded(route) {
		d.reason = rootUnavailable
		return d
	}
	until, err := s.originDialProofUntil(route, now, index.validUntil)
	switch {
	case errors.Is(err, originbinding.ErrExpired):
		d.reason = originExpired
	case err != nil:
		d.reason = originUnproven
	case !until.After(now):
		d.reason = originExpired
	case until.Before(d.validUntil):
		d.validUntil = until
	}
	return d
}

// The route proof already checked the exact signed route. Neither observation
// can reserve admission or change the behavior of an established connection.
func (s *Service) advertiseHTTP3Proof(h http.Header, now, until time.Time) {
	s.advertiseDomainProof(h, "", now, until)
}

func (s *Service) discoveryFor(host string, now time.Time) discoveryDecision {
	// Stop issuing discovery leases while existing requests and QUIC
	// connections finish. Both proofs and responses use this decision.
	if s.draining() {
		return discoveryDecision{reason: discoveryDisabled}
	}
	if s.hostDiscovery == nil {
		return s.listenerDecision(now)
	}
	d := s.hostListenerDecision(host, now)
	d.host = host
	return d
}

func (s *Service) advertiseDomainProof(h http.Header, host string, now, until time.Time) {
	d := s.discoveryFor(host, now)
	if until.Before(d.validUntil) {
		d.validUntil = until
	}
	s.discovery.proofs.record(h, s.discoveryOutcome(d, now), now)
}

func (s *Service) advertiseHTTP3Response(h http.Header, obs *edgeProxyObservation, now time.Time) {
	d := s.responseDiscovery(obs, now)
	s.discovery.responses.record(h, s.discoveryOutcome(d, now), now)
}

func (s *Service) discoveryOutcome(d discoveryDecision, now time.Time) discoveryReason {
	if d.reason != discoveryAllowed {
		return d.reason
	}
	if !d.validUntil.After(now) {
		return routeExpired
	}
	// The monitor can withdraw readiness during the origin check.
	if latest := s.discoveryFor(d.host, now); latest.reason != discoveryAllowed {
		return latest.reason
	}
	switch s.flows.admissionLimit(now) {
	case flowAvailable:
		return discoveryAllowed
	case flowNodeMemory:
		return nodeMemoryExhausted
	case flowProcessMemory:
		return workerMemoryExhausted
	case flowDescriptors:
		return descriptorsExhausted
	default:
		return permitsOccupied
	}
}

func (counts *discoveryCounts) record(h http.Header, reason discoveryReason, now time.Time) {
	if reason == discoveryAllowed {
		h.Set("Alt-Svc", externalHTTP3Announcement)
	}
	counts[reason].observed.Store(now.Unix())
	counts[reason].total.Add(1)
}

func (s *Service) checkExternalHTTP3Readiness(parent context.Context) discoveryDecision {
	blocked := func(reason discoveryReason) discoveryDecision {
		return discoveryDecision{reason: reason, observedAt: time.Now()}
	}
	if validateExternalHTTP3ReadyURL(s.Config.CaddyHTTP3ReadyURL) != nil {
		return blocked(listenerURLInvalid)
	}
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.Config.CaddyHTTP3ReadyURL, nil)
	if err != nil {
		return blocked(listenerURLInvalid)
	}
	client := &http.Client{
		Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		return blocked(listenerUnreachable)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return blocked(listenerNotReady)
	}
	var state http3Readiness
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(raw) > 4096 || json.Unmarshal(raw, &state) != nil {
		return blocked(listenerInvalid)
	}
	live, ok, err := edgegroupfront.ReadActivationState(s.RouteBundleSource.ActivationStateFile)
	if err != nil || !ok {
		return blocked(activationUnavailable)
	}
	return s.evaluateHTTP3Readiness(state, live, time.Now())
}

func (s *Service) evaluateHTTP3Readiness(state http3Readiness, live edgegroupfront.ActivationState, now time.Time) discoveryDecision {
	cfg := s.Config
	d := discoveryDecision{observedAt: now, validUntil: state.ValidUntil}
	switch {
	case state.Status != "ready":
		d.reason = listenerNotReady
	case !state.ValidUntil.After(now):
		d.reason = listenerExpired
	case state.Node != cfg.EdgeID || state.Group != cfg.EdgeGroupID || state.Slot != cfg.EdgeSlot ||
		state.Worker != cfg.EdgeReleaseEpoch || state.Generation == 0 || state.Generation != live.Generation ||
		state.Group != live.GroupID || state.Slot != live.ActiveSlot || state.Worker != live.WorkerSourceCommit ||
		state.Image != live.WorkerImageDigest || !s.matchesPreparedImage(state.Image):
		d.reason = activationMismatch
	case !state.Authorities:
		d.reason = listenerAuthoritiesUnavailable
	default:
		d.reason = discoveryAllowed
		if bound := now.Add(10 * time.Second); bound.Before(d.validUntil) {
			d.validUntil = bound
		}
	}
	return d
}
