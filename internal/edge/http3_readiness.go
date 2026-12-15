package edge

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"fugue/internal/edgegroupfront"
	"fugue/internal/model"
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

// Readiness is refreshed independently of route publication. Never block
// forwarding on a health probe or reload Caddy to change discovery state.
func (s *Service) monitorHTTP3Readiness(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		until := s.checkExternalHTTP3Readiness(ctx)
		prev := s.http3ReadyUntil.Swap(until)
		if (prev == 0) != (until == 0) && s.Logger != nil {
			s.Logger.Printf("edge HTTP/3 discovery readiness changed; ready=%t group=%s node=%s", until != 0, s.Config.EdgeGroupID, s.Config.EdgeID)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// The UDP ingress authenticates each SNI with an ordinary HEAD / proof.
// A path-specific success alone cannot authorize discovery for the host.
func (s *Service) advertiseHTTP3Response(h http.Header, obs *edgeProxyObservation, now time.Time) {
	if obs == nil || obs.FallbackHit || obs.PeerFallback || obs.Protocol == "HTTP/3.0" ||
		s.routeExcluded(obs.Route) || now.UnixNano() >= s.http3ReadyUntil.Load() {
		return
	}
	index := s.currentRouteIndex()
	if index == nil || index.publication.Candidate || !index.validUntil.After(now) ||
		index.bundleVersion == "" || index.bundleVersion != obs.BundleVersion {
		return
	}
	if _, hosted := index.hosted[obs.Host]; hosted {
		return
	}
	route, found, fallback, _, _ := index.routeForRequest(obs.Host, "/")
	if !found || fallback || route.Status != model.EdgeRouteStatusActive || s.routeExcluded(route) {
		return
	}
	until, err := s.originDialProofUntil(route, now, index.validUntil)
	if err == nil && until.After(now) {
		s.advertiseHTTP3(h, now)
	}
}

func (s *Service) advertiseHTTP3(h http.Header, now time.Time) {
	if !s.Config.CaddyHTTP3ExternalIngress || now.UnixNano() >= s.http3ReadyUntil.Load() {
		return
	}
	// The listener and the selected Worker have separate admission budgets.
	// A healthy UDP endpoint alone cannot accept an end-to-end request.
	if s.flows.hasAdmissionCapacity() {
		h.Set("Alt-Svc", externalHTTP3Announcement)
	}
}

func (s *Service) checkExternalHTTP3Readiness(parent context.Context) int64 {
	if validateExternalHTTP3ReadyURL(s.Config.CaddyHTTP3ReadyURL) != nil {
		return 0
	}
	ctx, cancel := context.WithTimeout(parent, time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.Config.CaddyHTTP3ReadyURL, nil)
	if err != nil {
		return 0
	}
	client := &http.Client{
		Transport:     &http.Transport{Proxy: nil, DisableKeepAlives: true},
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	defer client.CloseIdleConnections()
	resp, err := client.Do(req)
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return 0
	}
	var state http3Readiness
	if json.NewDecoder(io.LimitReader(resp.Body, 4096)).Decode(&state) != nil {
		return 0
	}
	live, ok, err := edgegroupfront.ReadActivationState(s.RouteBundleSource.ActivationStateFile)
	now := time.Now()
	if err != nil || !ok || !s.validHTTP3Readiness(state, live, now) {
		return 0
	}
	return min(state.ValidUntil.UnixNano(), now.Add(10*time.Second).UnixNano())
}

func (s *Service) validHTTP3Readiness(state http3Readiness, live edgegroupfront.ActivationState, now time.Time) bool {
	cfg := s.Config
	return state.Status == "ready" && state.Authorities && state.ValidUntil.After(now) &&
		state.Node == cfg.EdgeID && state.Group == cfg.EdgeGroupID && state.Slot == cfg.EdgeSlot &&
		state.Worker == cfg.EdgeReleaseEpoch && state.Generation > 0 && state.Generation == live.Generation &&
		state.Group == live.GroupID && state.Slot == live.ActiveSlot && state.Worker == live.WorkerSourceCommit &&
		state.Image == live.WorkerImageDigest && s.matchesPreparedImage(state.Image)
}
