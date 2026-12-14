package edge

import (
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"fugue/internal/edgegroupfront"
)

func TestExternalHTTP3DiscoveryDoesNotOutliveReadinessOrEnterCache(t *testing.T) {
	s := &Service{}
	s.Config.CaddyHTTP3ExternalIngress = true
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
		w := newEdgeProxyObservationResponseWriter(rec, time.Now(), &edgeProxyObservation{Protocol: test.proto})
		w.http3Discovery = s
		w.Header().Add("Alt-Svc", "stale")
		w.WriteHeader(200)
		if got := rec.Header().Get("Alt-Svc"); got != test.want || w.headerSnapshot.Get("Alt-Svc") != "" {
			t.Fatalf("%s readiness %s: got %q, want %q, cache %q", test.proto, test.lifetime, got, test.want, w.headerSnapshot.Get("Alt-Svc"))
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
