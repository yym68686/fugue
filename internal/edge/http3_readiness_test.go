package edge

import (
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
)

func TestExternalHTTP3DiscoveryDoesNotOutliveReadinessOrEnterCache(t *testing.T) {
	cfg := recoveryConfig(t)
	cfg.CaddyHTTP3ExternalIngress = true
	cfg.EdgeID, cfg.EdgeGroupID = "local-edge", "edge-group-default"
	s, _ := recoveryService(t, cfg, "http://127.0.0.1:8888")
	b, _ := s.Bundle()
	b.ValidUntil = time.Now().Add(time.Hour)
	s.recordSyncSuccess(b, "fresh", time.Now(), false)
	obs := edgeProxyObservation{Host: b.Routes[0].Hostname, Route: b.Routes[0], BundleVersion: b.Version}
	for _, test := range []struct {
		proto    string
		lifetime time.Duration
		want     string
	}{
		{"HTTP/1.1", time.Minute, `h3=":443"; ma=60`},
		{"HTTP/2.0", time.Minute, `h3=":443"; ma=60`},
		{"HTTP/2.0", -time.Second, ""},
		{"HTTP/3.0", time.Minute, ""},
	} {
		s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, validUntil: time.Now().Add(test.lifetime)})
		rec := httptest.NewRecorder()
		obs.Protocol = test.proto
		w := newEdgeProxyObservationResponseWriter(rec, time.Now(), &obs)
		w.http3Discovery = s
		w.Header().Add("Alt-Svc", "stale")
		w.WriteHeader(200)
		if got := rec.Header().Get("Alt-Svc"); got != test.want || w.headerSnapshot.Get("Alt-Svc") != "" {
			t.Fatalf("%s readiness %s: got %q, want %q, cache %q", test.proto, test.lifetime, got, test.want, w.headerSnapshot.Get("Alt-Svc"))
		}
	}
	s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, validUntil: time.Now().Add(time.Minute)})
	obs.Protocol = "HTTP/2.0"
	for _, tc := range []struct {
		name   string
		change func(*edgeProxyObservation)
	}{
		{"peer", func(o *edgeProxyObservation) { o.PeerFallback = true }},
		{"fallback", func(o *edgeProxyObservation) { o.FallbackHit = true }},
		{"excluded node", func(o *edgeProxyObservation) { o.Route.ExcludedEdgeIDs = []string{cfg.EdgeID} }},
		{"excluded group", func(o *edgeProxyObservation) { o.Route.ExcludedEdgeGroupIDs = []string{cfg.EdgeGroupID} }},
		{"old bundle", func(o *edgeProxyObservation) { o.BundleVersion = "previous" }},
		{"missing root", func(o *edgeProxyObservation) { o.Host = "unknown.example.test" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			o := obs
			tc.change(&o)
			rec := httptest.NewRecorder()
			w := newEdgeProxyObservationResponseWriter(rec, time.Now(), &o)
			w.http3Discovery = s
			w.Header().Set("Alt-Svc", externalHTTP3Announcement)
			w.WriteHeader(200)
			if rec.Header().Get("Alt-Svc") != "" || w.headerSnapshot.Get("Alt-Svc") != "" {
				t.Fatal("ineligible response announced HTTP/3")
			}
		})
	}
}

func TestExternalHTTP3DiscoveryRequiresWorkerAdmission(t *testing.T) {
	s := &Service{}
	s.Config.CaddyHTTP3ExternalIngress = true
	now := time.Now()
	s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, validUntil: now.Add(time.Minute)})
	resources := edgeFlowResources{memoryLimit: 128 << 20, memoryUsed: 16 << 20, nodeTotal: 1 << 30, nodeAvailable: 32 << 20}
	s.flows.sample = func() edgeFlowResources { return resources }
	for _, tc := range []struct {
		available int64
		want      string
		reason    discoveryReason
	}{
		{32 << 20, "", nodeMemoryExhausted}, {128 << 20, externalHTTP3Announcement, discoveryAllowed}, {32 << 20, "", nodeMemoryExhausted},
	} {
		resources.nodeAvailable = tc.available
		s.flows.nextSample = time.Time{}
		rec := httptest.NewRecorder()
		previous := s.discovery.proofs[tc.reason].total.Load()
		s.advertiseHTTP3Proof(rec.Header(), now, now.Add(time.Second))
		if got := rec.Header().Get("Alt-Svc"); got != tc.want {
			t.Fatalf("node available=%d: expected Alt-Svc %q, got %q", tc.available, tc.want, got)
		}
		if got := s.discovery.proofs[tc.reason].total.Load(); got != previous+1 {
			t.Fatalf("admission explanation did not match response, reason=%s count=%d", discoveryNames[tc.reason], got)
		}
		if s.flows.admitted != 0 || s.flows.rejected != 0 || s.flows.queued != 0 {
			t.Fatal("discovery consumed request admission")
		}
	}
}

func TestExternalHTTP3ReadinessIsFreshAndBoundToWorker(t *testing.T) {
	now := time.Now()
	state := http3Readiness{
		Status: "ready", Group: "group-one", Node: "edge-one",
		Generation: 14, Slot: "b", Worker: "0123456789abcdef0123456789abcdef01234567",
		Authorities: true, Image: "sha256:" + strings.Repeat("c", 64), ValidUntil: now.Add(time.Second * 40),
	}
	s := &Service{}
	s.Config.EdgeGroupID, s.Config.EdgeID, s.Config.EdgeSlot, s.Config.EdgeReleaseEpoch = state.Group, state.Node, state.Slot, state.Worker
	live := edgegroupfront.ActivationState{GroupID: state.Group, Generation: state.Generation, ActiveSlot: state.Slot, WorkerSourceCommit: state.Worker, WorkerImageDigest: state.Image}
	if s.evaluateHTTP3Readiness(state, live, now).reason != discoveryAllowed {
		t.Fatal("fresh selected listener should permit Alt-Svc")
	}
	for name, mutate := range map[string]func(*http3Readiness){
		"wrong generation": func(v *http3Readiness) { v.Generation-- },
		"wrong image":      func(v *http3Readiness) { v.Image = "sha256:" + strings.Repeat("d", 64) },
		"single-host":      func(v *http3Readiness) { v.Authorities = false },
		"wrong group":      func(v *http3Readiness) { v.Group = "group-two" },
		"wrong node":       func(v *http3Readiness) { v.Node = "edge-two" },
		"wrong slot":       func(v *http3Readiness) { v.Slot = "a" },
		"wrong worker":     func(v *http3Readiness) { v.Worker = "abcdef0123456789abcdef0123456789abcdef01" },
		"unready":          func(v *http3Readiness) { v.Status = "starting" },
		"unknown slot":     func(v *http3Readiness) { v.Slot = "c" },
		"invalid revision": func(v *http3Readiness) { v.Worker = "not-a-revision" },
		"expired proof":    func(v *http3Readiness) { v.ValidUntil = now.Add(-time.Second) },
	} {
		t.Run(name, func(t *testing.T) {
			changed := state
			mutate(&changed)
			if s.evaluateHTTP3Readiness(changed, live, now).reason == discoveryAllowed {
				t.Fatal("invalid readiness must withhold HTTP/3 discovery")
			}
		})
	}
}

func TestExternalHTTP3ReadyURLIsClusterLocal(t *testing.T) {
	for _, raw := range []string{
		"http://edge-health.system.svc:7834/readyz",
		"https://edge-health.system.svc:7834/readyz",
		"http://127.0.0.1:7834/readyz",
		"http://edge-health.system.svc:80/readyz",
		"http://edge-health.system.svc:7834/readyz?x=1",
	} {
		err := validateExternalHTTP3ReadyURL(raw)
		if raw == "http://edge-health.system.svc:7834/readyz" {
			if err != nil {
				t.Fatalf("valid service URL rejected: %v", err)
			}
		} else if err == nil {
			t.Fatalf("invalid readiness URL accepted: %s", raw)
		}
	}
}

func TestExternalHTTP3DiscoveryReportsActualDecisionAndEvidenceLifetime(t *testing.T) {
	cfg := recoveryConfig(t)
	cfg.CaddyHTTP3ExternalIngress = true
	cfg.EdgeID, cfg.EdgeGroupID = "local-edge", "edge-group-default"
	s, _ := recoveryService(t, cfg, "http://127.0.0.1:8888")
	now := time.Now().UTC()
	b, _ := s.Bundle()
	b.ValidUntil = now.Add(4 * time.Second)
	s.recordSyncSuccess(b, "fresh", now, false)
	o := edgeProxyObservation{Host: b.Routes[0].Hostname, Route: b.Routes[0], BundleVersion: b.Version, Protocol: "HTTP/2.0"}
	s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, observedAt: now, validUntil: now.Add(10 * time.Second)})
	s.flows.sample = func() edgeFlowResources { return edgeFlowResources{memoryLimit: 128 << 20} }
	d := s.responseDiscovery(&o, now)
	if d.reason != discoveryAllowed || !d.validUntil.Equal(b.ValidUntil) {
		t.Fatalf("lifetime must be limited by the first evidence to expire: %+v", d)
	}
	for _, tc := range []struct {
		after  time.Duration
		reason discoveryReason
	}{
		{0, discoveryAllowed}, {4 * time.Second, routeExpired}, {10 * time.Second, listenerExpired},
	} {
		at := now.Add(tc.after)
		rec := httptest.NewRecorder()
		s.advertiseHTTP3Response(rec.Header(), &o, at)
		advertised := rec.Header().Get("Alt-Svc") == externalHTTP3Announcement
		if advertised != (tc.reason == discoveryAllowed) {
			t.Fatalf("unexpected header at %s: %v", tc.after, rec.Header())
		}
		var output strings.Builder
		s.writeDiscoveryMetrics(&output, at)
		for _, line := range []string{
			fmt.Sprintf("fugue_edge_http3_discovery_total{path=%q,reason=%q} 1\n", "response", discoveryNames[tc.reason]),
			fmt.Sprintf("fugue_edge_http3_discovery_last_timestamp_seconds{path=%q,reason=%q} %d\n", "response", discoveryNames[tc.reason], at.Unix()),
			fmt.Sprintf("fugue_edge_http3_listener_observed_timestamp_seconds %d\n", now.Unix()),
		} {
			if !strings.Contains(output.String(), line) {
				t.Fatalf("missing actual decision %q in %s", line, output.String())
			}
		}
		if strings.Contains(output.String(), o.Host) || strings.Contains(output.String(), b.Version) {
			t.Fatal("unbounded per-request identity escaped to a metric")
		}
	}
	if s.discovery.proofs[discoveryAllowed].total.Load() != 0 {
		t.Fatal("client response recorded as independent listener proof")
	}
}

func TestExternalHTTP3DiscoveryAdmissionReasonsDoNotReserveCapacity(t *testing.T) {
	for _, tc := range []struct {
		reason discoveryReason
		sample edgeFlowResources
		active int
	}{
		{nodeMemoryExhausted, edgeFlowResources{memoryLimit: 128 << 20, nodeTotal: 1 << 30, nodeAvailable: 1 << 20}, 0},
		{workerMemoryExhausted, edgeFlowResources{memoryLimit: 128 << 20, memoryUsed: 124 << 20}, 0},
		{descriptorsExhausted, edgeFlowResources{memoryLimit: 128 << 20, descriptorLimit: 128, descriptorUsed: 110}, 0},
		{permitsOccupied, edgeFlowResources{memoryLimit: 4 * edgeFlowWorkingSet}, 3},
	} {
		t.Run(discoveryNames[tc.reason], func(t *testing.T) {
			now := time.Now()
			s := &Service{}
			s.Config.CaddyHTTP3ExternalIngress = true
			s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, observedAt: now, validUntil: now.Add(time.Second)})
			s.flows.active = tc.active
			s.flows.sample = func() edgeFlowResources { return tc.sample }
			rec := httptest.NewRecorder()
			s.advertiseHTTP3Proof(rec.Header(), now, now.Add(time.Second))
			if s.discovery.proofs[tc.reason].total.Load() != 1 || rec.Header().Get("Alt-Svc") != "" || s.flows.active != tc.active {
				t.Fatalf("budget closed for %s without changing existing connections", discoveryNames[tc.reason])
			}
		})
	}
}

func TestExternalHTTP3DecisionLabelsAndProofExpiry(t *testing.T) {
	seen := map[string]bool{}
	for _, name := range discoveryNames {
		if name == "" || seen[name] {
			t.Fatalf("missing or ambiguous discovery label %q", name)
		}
		seen[name] = true
	}
	s := &Service{}
	now := time.Now()
	s.Config.CaddyHTTP3ExternalIngress = true
	s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, observedAt: now, validUntil: now.Add(time.Second)})
	s.flows.sample = func() edgeFlowResources { t.Fatal("expired proof sampled resources"); return edgeFlowResources{} }
	rec := httptest.NewRecorder()
	s.advertiseHTTP3Proof(rec.Header(), now, now)
	if rec.Header().Get("Alt-Svc") != "" || s.discovery.proofs[routeExpired].total.Load() != 1 {
		t.Fatal("an expired route proof must not advertise a healthy listener")
	}
}

func TestFleetV1WireContract(t *testing.T) {
	raw, err := os.ReadFile("../releasequery/edge_v1.json")
	if err != nil {
		t.Fatal(err)
	}
	var wire struct{ Announcement string }
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if wire.Announcement != externalHTTP3Announcement {
		t.Fatalf("runtime no longer implements the archived v1 contract %+v", wire)
	}
}

func TestDrainRevokesDiscoveryWithoutClearingValidListenerProof(t *testing.T) {
	cfg := recoveryConfig(t)
	cfg.CaddyHTTP3ExternalIngress = true
	cfg.EdgeID, cfg.EdgeGroupID = "edge-a", "group-a"
	s, _ := recoveryService(t, cfg, "http://127.0.0.1:8888")
	now := time.Now()
	until := now.Add(time.Minute)
	s.discovery.listener.Store(&discoveryDecision{reason: discoveryAllowed, validUntil: until})
	before := s.discoveryFor("", now)
	if before.reason != discoveryAllowed {
		t.Fatal("expected a live listener before withdrawal")
	}
	s.applyDesiredState(edgeDesiredState{EdgeGroupID: cfg.EdgeGroupID, Draining: true})
	if s.discoveryOutcome(before, now) != discoveryDisabled {
		t.Fatal("response started before withdrawal renewed discovery")
	}
	w := httptest.NewRecorder()
	s.advertiseHTTP3Proof(w.Header(), now, until)
	if w.Header().Get("Alt-Svc") != "" || s.listenerDecision(now).reason != discoveryAllowed {
		t.Fatal("drain must suppress discovery without invalidating the QUIC listener")
	}
	s.applyDesiredState(edgeDesiredState{EdgeGroupID: cfg.EdgeGroupID})
	if s.discoveryFor("", now).reason != discoveryAllowed || s.discoveryFor("", until).reason == discoveryAllowed {
		t.Fatal("readmission must honor the original proof expiry")
	}
}
