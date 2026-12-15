package edge

import (
	"net/http/httptest"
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
		s.http3ReadyUntil.Store(time.Now().Add(test.lifetime).UnixNano())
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
	s.http3ReadyUntil.Store(time.Now().Add(time.Minute).UnixNano())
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
	s.http3ReadyUntil.Store(now.Add(time.Minute).UnixNano())
	resources := edgeFlowResources{memoryLimit: 128 << 20, memoryUsed: 16 << 20, nodeTotal: 1 << 30, nodeAvailable: 32 << 20}
	s.flows.sample = func() edgeFlowResources { return resources }
	for _, tc := range []struct {
		available int64
		want      string
	}{
		{32 << 20, ""}, {128 << 20, externalHTTP3Announcement}, {32 << 20, ""},
	} {
		resources.nodeAvailable = tc.available
		s.flows.nextSample = time.Time{}
		rec := httptest.NewRecorder()
		s.advertiseHTTP3(rec.Header(), now)
		if got := rec.Header().Get("Alt-Svc"); got != tc.want {
			t.Fatalf("node available=%d: expected Alt-Svc %q, got %q", tc.available, tc.want, got)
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
	if !s.validHTTP3Readiness(state, live, now) {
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
			if s.validHTTP3Readiness(changed, live, now) {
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
