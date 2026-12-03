package main

import (
	"context"
	"errors"
	"fmt"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/backendreader"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
)

type shadowStoreStub struct {
	inputs     observationstorage.PassiveASNInputs
	ready      bool
	err        error
	candidates func(context.Context, string) ([]evidence.DNSCandidate, error)
}

func (s shadowStoreStub) ReadPassiveASNInputs(context.Context) (observationstorage.PassiveASNInputs, bool, error) {
	return s.inputs, s.ready, s.err
}

func (s shadowStoreStub) ReadPassiveASNDNSCandidates(ctx context.Context, node string) ([]evidence.DNSCandidate, error) {
	return s.candidates(ctx, node)
}

type shadowBackendsStub struct {
	front func(context.Context, model.EdgeNode) (backendreader.FrontResult, error)
	dns   func(context.Context, string) (backendproof.DNSObservation, error)
}

func (s shadowBackendsStub) ReadFront(ctx context.Context, node model.EdgeNode) (backendreader.FrontResult, error) {
	return s.front(ctx, node)
}

func (s shadowBackendsStub) ReadDNS(ctx context.Context, node string, _ []evidence.DNSCandidate, _ time.Time) (backendproof.DNSObservation, error) {
	return s.dns(ctx, node)
}

func TestPassiveASNShadowRequiresAPIOwnershipAndFreshInputs(t *testing.T) {
	ctx := t.Context()
	now := time.Now().UTC()
	for _, tt := range []struct {
		name, owner string
		ready       bool
		err         error
		status      string
	}{
		{"worker already owns it", observationstorage.PassiveASNObservationWriter, true, nil, "writer_not_api"},
		{"missing projection", observationstorage.PassiveASNAPIWriter, false, nil, "input_stale"},
		{"missing connection", "", false, errors.New("private error"), "input_unavailable"},
		{"signed empty projection", observationstorage.PassiveASNAPIWriter, true, nil, "empty"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			shadow := &passiveASNShadow{
				store: shadowStoreStub{inputs: observationstorage.PassiveASNInputs{Owner: tt.owner}, ready: tt.ready, err: tt.err},
				connect: func() passiveShadowBackends {
					t.Fatal("no credential or backend read is permitted for this input state")
					return nil
				},
			}
			got := shadow.collect(ctx, now)
			if got != (passiveShadowResult{status: tt.status}) {
				t.Fatalf("result = %+v, want %s", got, tt.status)
			}
		})
	}
}

func shadowRoute(now time.Time, id string) evidence.RouteNode {
	return evidence.RouteNode{ID: id, GroupID: "test-group", IPv4: "192.0.2.10",
		RouteBundleVersion: "fixture", Healthy: true, LastHeartbeatAt: &now}
}

func TestPassiveASNShadowCountsReadsAndProofSeparately(t *testing.T) {
	now := time.Now().UTC()
	inputs := observationstorage.PassiveASNInputs{Owner: observationstorage.PassiveASNAPIWriter,
		Nodes: []evidence.RouteNode{shadowRoute(now, "private-front-a"), shadowRoute(now, "private-front-b"),
			shadowRoute(now.Add(-2*time.Minute), "private-stale-front")},
		Mappings: []platformconfig.DNSClientPolicy{
			{NodeID: "private-dns-asn"}, {NodeID: "private-dns-wire"}, {NodeID: "private-dns-read"}, {NodeID: "private-dns-denied"},
		}}
	store := shadowStoreStub{inputs: inputs, ready: true, candidates: func(_ context.Context, id string) ([]evidence.DNSCandidate, error) {
		if id == "private-dns-denied" {
			return nil, errors.New("private query details")
		}
		return []evidence.DNSCandidate{{}}, nil
	}}
	backend := shadowBackendsStub{
		front: func(_ context.Context, node model.EdgeNode) (backendreader.FrontResult, error) {
			switch node.ID {
			case "private-front-a":
				return backendreader.FrontResult{Status: "ready"}, nil
			case "private-front-b":
				return backendreader.FrontResult{Status: "batch_identity"}, nil
			default:
				t.Errorf("ineligible front was collected: %s", node.ID)
				return backendreader.FrontResult{}, errors.New("ineligible")
			}
		},
		dns: func(_ context.Context, id string) (backendproof.DNSObservation, error) {
			if id == "private-dns-denied" {
				t.Error("a missing DNS admission reached the backend")
			}
			return backendproof.DNSObservation{Proof: checkpoint.DNSProof{
				WireVerified: id == "private-dns-asn" || id == "private-dns-wire", Verified: id == "private-dns-asn",
			}}, nil
		},
	}
	shadow := &passiveASNShadow{store: store, connect: func() passiveShadowBackends { return backend }}
	got := shadow.collect(t.Context(), now)
	if want := (passiveShadowResult{status: "incomplete", frontExpected: 2, frontReady: 1,
		dnsExpected: 4, dnsReady: 3, dnsWire: 2, dnsASN: 1}); got != want {
		t.Fatalf("result = %+v, want %+v", got, want)
	}
	shadow.latest.Store(&got)
	w := httptest.NewRecorder()
	shadow.metrics(w, httptest.NewRequest("GET", "/passive-asn-shadow/metrics", nil))
	body := w.Body.String()
	if strings.Contains(body, "private") ||
		!strings.Contains(body, `fugue_passive_asn_shadow_status{status="incomplete"} 1`) ||
		!strings.Contains(body, `fugue_passive_asn_shadow_backends{role="dns",state="wire_verified"} 2`) ||
		!strings.Contains(body, `fugue_passive_asn_shadow_backends{role="dns",state="asn_verified"} 1`) {
		t.Fatalf("metrics confused collection with proof or disclosed a target: %s", body)
	}
}

func TestPassiveASNShadowBoundsConcurrentReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	now := time.Now().UTC()
	inputs := observationstorage.PassiveASNInputs{Owner: observationstorage.PassiveASNAPIWriter}
	for i := range 12 {
		inputs.Nodes = append(inputs.Nodes, shadowRoute(now, fmt.Sprintf("front-%d", i)))
	}
	initial := make(chan struct{}, len(inputs.Nodes))
	release := make(chan struct{})
	var inflight, peak atomic.Int32
	backend := shadowBackendsStub{front: func(ctx context.Context, _ model.EdgeNode) (backendreader.FrontResult, error) {
		count := inflight.Add(1)
		defer inflight.Add(-1)
		for previous := peak.Load(); previous < count && !peak.CompareAndSwap(previous, count); previous = peak.Load() {
		}
		initial <- struct{}{}
		select {
		case <-ctx.Done():
			return backendreader.FrontResult{}, ctx.Err()
		case <-release:
			return backendreader.FrontResult{Status: "ready"}, nil
		}
	}}
	shadow := &passiveASNShadow{store: shadowStoreStub{inputs: inputs, ready: true},
		connect: func() passiveShadowBackends { return backend }}
	finished := make(chan passiveShadowResult, 1)
	go func() { finished <- shadow.collect(ctx, now) }()
	for range 4 {
		select {
		case <-initial:
		case <-ctx.Done():
			t.Fatal("the first four independent reads did not start")
		}
	}
	close(release)
	got := <-finished
	if got.status != "complete" || got.frontReady != len(inputs.Nodes) || peak.Load() != 4 {
		t.Fatalf("unexpected saturation or partial result: %+v peak=%d", got, peak.Load())
	}
}
