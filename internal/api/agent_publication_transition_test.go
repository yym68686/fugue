package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/agentedge"
	"fugue/internal/model"
	"fugue/internal/routeprobe"
)

func TestAgentGrantRecapturesOnlyKnownPublicationWithinRequest(t *testing.T) {
	f := setupAgentAuthorityFixture(t, true)
	original := f.s.agentEdgeProbe
	_, gray, found, err := f.s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "gray")
	if err != nil || !found {
		t.Fatalf("missing gray release: %v", err)
	}
	for _, tc := range []struct {
		name        string
		want, calls int
	}{
		{"converges", 200, 6}, {"persistent", 503, 4}, {"unknown", 503, 2}, {"expired", 503, 2}, {"foreign", 503, 2}, {"short", 503, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// A publication becomes visible asynchronously, not in response
			// to another read of the same Worker.
			visibleAt := time.Now().Add(4 * time.Second)
			var probes atomic.Int32
			f.s.agentEdgeProbe = func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
				n := probes.Add(1)
				proof, err := original(ctx, host, path, address, state, timeout)
				if err != nil || (tc.name == "converges" && n > 2 && time.Now().After(visibleAt)) {
					return proof, err
				}
				b := *proof.TrafficRelease
				b.ReleaseID, b.ReleaseChannel, b.FencingToken = gray.ID, gray.ReleaseChannel, gray.FencingToken
				switch tc.name {
				case "unknown":
					b.ReleaseID = "unrecorded"
				case "expired":
					proof.CheckedAt = time.Now().Add(-3 * time.Minute)
				case "foreign":
					b.ScopeKey = "authority-cell:foreign"
				case "short":
					proof.ValidUntil = time.Now().Add(2 * time.Second)
				}
				proof.TrafficRelease = &b
				return proof, nil
			}
			r := performJSONRequest(t, f.s, http.MethodGet, "/v1/agent/edge-candidates", f.runtimeKey, nil)
			if r.Code != tc.want || int(probes.Load()) != tc.calls {
				t.Fatalf("response %d with %d probes, want %d with %d", r.Code, probes.Load(), tc.want, tc.calls)
			}
			if tc.want == 200 {
				signed, e := agentedge.Verify(r.Body.Bytes(), f.keys, f.runtimeID, f.policy.Origin, nil, time.Now())
				if e != nil || len(signed.View().Candidates) != 2 {
					t.Fatalf("missing fresh evidence: %v", e)
				}
				for _, candidate := range signed.View().Candidates {
					if candidate.Publication.Channel != "full" || len(candidate.RouteDigests) != 2 {
						t.Fatal("old publication or incomplete grant")
					}
				}
			}
		})
	}
}

func TestAgentTransitionCancellationAndAuthorityReplacement(t *testing.T) {
	f := setupAgentAuthorityFixture(t, true)
	original := f.s.agentEdgeProbe
	_, gray, found, err := f.s.store.GetActivePlatformArtifact(model.PlatformArtifactKindReleaseSet, "global", "gray")
	if err != nil || !found {
		t.Fatalf("gray release unavailable %v", err)
	}
	for i, name := range []string{"cancel", "change"} {
		t.Run(name, func(t *testing.T) {
			var probes atomic.Int32
			f.s.agentEdgeProbe = func(ctx context.Context, host, path, address, state string, timeout time.Duration) (routeprobe.Proof, error) {
				n := probes.Add(1)
				proof, e := original(ctx, host, path, address, state, timeout)
				if n <= 2 && e == nil {
					b := *proof.TrafficRelease
					b.ReleaseID, b.ReleaseChannel, b.FencingToken = gray.ID, gray.ReleaseChannel, gray.FencingToken
					proof.TrafficRelease = &b
				}
				return proof, e
			}
			ctx, cancel := context.WithCancel(context.WithValue(t.Context(), capturePurposeKey{}, "agent-request"))
			defer cancel()
			finished := make(chan error, 1)
			go func() { _, _, _, e := f.s.captureAgentEdgeGrant(ctx, f.runtimeID, ""); finished <- e }()
			deadline := time.After(5 * time.Second)
			for {
				value, e := f.s.operationObservations().Snapshot(t.Context())
				if e != nil {
					t.Fatal(e)
				}
				encoded, _ := json.Marshal(value)
				var counts struct {
					Stages []struct {
						Stage string
						Count int
					}
				}
				if e = json.Unmarshal(encoded, &counts); e != nil {
					t.Fatal(e)
				}
				started := false
				for _, counter := range counts.Stages {
					if counter.Stage == "agent-publication-recapture" && counter.Count == i+1 {
						started = true
					}
				}
				if started {
					break
				}
				select {
				case e := <-finished:
					t.Fatalf("no publication wait: %v", e)
				case <-deadline:
					t.Fatal("never observed publication wait")
				case <-time.After(5 * time.Millisecond):
				}
			}
			if name == "cancel" {
				cancel()
			} else {
				p := f.policy
				p.Generation = "replacement-policy"
				p.Mode = "active"
				f.publishPolicy(t, p)
			}
			select {
			case e := <-finished:
				if name == "cancel" && (!errors.Is(e, context.Canceled) || probes.Load() != 2) {
					t.Fatalf("cancellation returned %v after %d probes", e, probes.Load())
				}
				if name == "change" && (!errors.Is(e, errAgentEdgeUnavailable) || probes.Load() != 6) {
					t.Fatalf("authority change returned %v after %d probes", e, probes.Load())
				}
			case <-time.After(20 * time.Second):
				t.Fatal("grant did not finish")
			}
		})
	}
}
