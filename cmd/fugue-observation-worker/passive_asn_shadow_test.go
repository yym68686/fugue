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

	"fugue/internal/edgequality"
	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/backendreader"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

type shadowStoreStub struct {
	inputs     observationstorage.PassiveASNInputs
	windows    evidence.ClosedWindows
	ready      bool
	err        error
	candidates func(context.Context, string) ([]evidence.DNSCandidate, error)
}

func (s shadowStoreStub) ReadPassiveASNComparisonInputs(context.Context, time.Time) (observationstorage.PassiveASNInputs, evidence.ClosedWindows, bool, error) {
	return s.inputs, s.windows, s.ready, s.err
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
			want := passiveShadowResult{status: tt.status}
			if want.status == "empty" {
				want.classification = "reference_unavailable"
			}
			if got != want {
				t.Fatalf("result = %+v, want %s", got, tt.status)
			}
		})
	}
}

func TestPassiveASNShadowEnrollmentStatusDoesNotRequireDataGrants(t *testing.T) {
	now := time.Now().UTC()
	checks := 0
	shadow := &passiveASNShadow{
		store: shadowStoreStub{err: errors.New("test: database grant absent")},
		credentialUsable: func() bool {
			checks++
			return true
		},
		connect: func() passiveShadowBackends {
			t.Fatal("no backend reads are allowed without the data grant")
			return nil
		},
	}
	state := shadow.collectWithCredentialStatus(t.Context(), now)
	testkit.Requiref(t, !(checks != 1 || state.status != "input_unavailable" || !state.credentialUsable || state.credentialCheckedAt != now.Unix()), "missing data privilege obscured independent enrollment: %+v", state)
	var out strings.Builder
	writePassiveShadowMetrics(&out, &state)
	testkit.Requiref(t, !(!strings.Contains(out.String(), "fugue_passive_asn_shadow_credential_usable 1.000000\n") ||
		!strings.Contains(out.String(), fmt.Sprintf("fugue_passive_asn_shadow_credential_checked_timestamp_seconds %d.000000\n", now.Unix())) ||
		strings.Contains(out.String(), "grant absent")), "incorrect or unsafe enrollment metrics: %s", out.String())
}

func TestPassiveASNEnrollmentOnlyDoesNotRequireAnyDataPorts(t *testing.T) {
	now := time.Now().UTC()
	shadow := &passiveASNShadow{enrollmentOnly: true, credentialUsable: func() bool { return true }}
	state := shadow.collectWithCredentialStatus(t.Context(), now)
	testkit.Requiref(t, state == (passiveShadowResult{status: "enrollment_only", credentialUsable: true, credentialCheckedAt: now.Unix()}), "enrollment check must not produce any collection evidence: %+v", state)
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
			testkit.Check(t, id != "private-dns-denied", "a missing DNS admission reached the backend")
			return backendproof.DNSObservation{Proof: checkpoint.DNSProof{
				WireVerified: id == "private-dns-asn" || id == "private-dns-wire", Verified: id == "private-dns-asn",
			}}, nil
		},
	}
	shadow := &passiveASNShadow{store: store, connect: func() passiveShadowBackends { return backend }}
	got := shadow.collect(t.Context(), now)
	if want := (passiveShadowResult{status: "incomplete", classification: "reference_unavailable", frontExpected: 2, frontReady: 1,
		dnsExpected: 4, dnsReady: 3, dnsWire: 2, dnsASN: 1}); got != want {
		t.Fatalf("result = %+v, want %+v", got, want)
	}
	shadow.latest.Store(&got)
	w := httptest.NewRecorder()
	shadow.metrics(w, httptest.NewRequest("GET", "/passive-asn-shadow/metrics", nil))
	body := w.Body.String()
	testkit.Requiref(t, !(strings.Contains(body, "private") ||
		!strings.Contains(body, `fugue_passive_asn_shadow_status{status="incomplete"} 1`) ||
		!strings.Contains(body, `fugue_passive_asn_shadow_backends{role="dns",state="wire_verified"} 2`) ||
		!strings.Contains(body, `fugue_passive_asn_shadow_backends{role="dns",state="asn_verified"} 1`)), "metrics confused collection with proof or disclosed a target: %s", body)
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

func TestPassiveASNShadowClassifiesAlignedClosedWindowsWithoutWriting(t *testing.T) {
	observed := time.Date(2026, 12, 3, 0, 20, 0, 0, time.UTC)
	inputs := observationstorage.PassiveASNInputs{Owner: observationstorage.PassiveASNAPIWriter,
		Nodes:    []evidence.RouteNode{shadowRoute(observed, "private-front-a"), shadowRoute(observed, "private-front-b")},
		Mappings: []platformconfig.DNSClientPolicy{{NodeID: "private-dns", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "AS15169"}}}},
	}
	inputs.Nodes[1].IPv4 = "192.0.2.11"
	windows := evidence.ClosedWindows{CurrentEnd: observed, PriorEnd: observed.Add(-30 * time.Minute)}
	identities := map[string]edgequality.PassiveEdgeIdentity{}
	for i, node := range inputs.Nodes {
		identities[node.ID] = edgequality.PassiveEdgeIdentity{GroupID: node.GroupID, IPv4: node.IPv4, Bundle: node.RouteBundleVersion,
			Front: &edgequality.PassiveFrontIdentity{ProcessStartedAt: observed.Add(-time.Hour), IPv4: node.IPv4,
				Backend: model.EdgeClientNetworkBackend{PodUID: node.ID, PodVersion: "17"}}}
		for bucket := 1; bucket <= 3; bucket++ {
			for c := range 3 {
				at := observed.Add(-time.Duration(bucket) * 5 * time.Minute).Add(time.Second)
				id, rtt := fmt.Sprintf("%s-%d-%d", node.ID, bucket, c), 100-float64(i*40)
				windows.Current = append(windows.Current, model.EdgeNetworkSample{
					ID: id, EdgeID: node.ID, EdgeGroupID: node.GroupID, ObservedAt: at, Source: "public_front_tcp_info_v1",
					Hostname: "private.example.test", PathPrefix: "/", TrafficClass: "streaming",
					RouteDigest: "sha256:" + strings.Repeat("a", 64), BundleVersion: node.RouteBundleVersion,
					ClientNetwork: &model.EdgeClientNetworkSample{ConnectionID: id, Slot: "a", Scope: "tcp_peer:198.51.100.0/24",
						StartedAt: at.Add(-time.Second), ObservedAt: at, TCPInfoAvailable: true, RTTMS: &rtt},
				})
			}
		}
	}
	attribution, err := evidence.SelectAttribution(inputs.Mappings, observed, nil, time.Time{})
	testkit.NoErr(t, err)
	baseline := evidence.ClassifyClosedWindows(windows, identities, attribution, "", observed)
	if baseline.Witness == nil || !baseline.Witness.Meaningful || len(baseline.Current) != 1 || baseline.Current[0].Preferred != inputs.Nodes[1].ID {
		t.Fatalf("test must exercise a real classification: %+v", baseline.Current)
	}
	inputs.Witness = baseline.Witness
	for _, tc := range []struct {
		name, status string
		adjust       func(*observationstorage.PassiveASNInputs, *evidence.ClosedWindows)
	}{
		{"same inputs and output", "matched", func(*observationstorage.PassiveASNInputs, *evidence.ClosedWindows) {}},
		{"late samples are not a decision mismatch", "input_unaligned", func(_ *observationstorage.PassiveASNInputs, w *evidence.ClosedWindows) {
			w.Current = w.Current[1:]
		}},
		{"mapping moved", "mapping_unaligned", func(in *observationstorage.PassiveASNInputs, _ *evidence.ClosedWindows) {
			in.Mappings = []platformconfig.DNSClientPolicy{{NodeID: "private-dns", Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "AS3356"}}}}
		}},
		{"same input different decision", "decision_mismatch", func(in *observationstorage.PassiveASNInputs, _ *evidence.ClosedWindows) {
			in.Witness.Output = "sha256:" + strings.Repeat("f", 64)
		}},
		{"no pair is not parity evidence", "matched_without_comparison", func(in *observationstorage.PassiveASNInputs, w *evidence.ClosedWindows) {
			w.Current = nil
			in.Witness = evidence.ClassifyClosedWindows(*w, identities, attribution, "", observed).Witness
		}},
		{"sample cap cannot prove parity", "input_unavailable", func(_ *observationstorage.PassiveASNInputs, w *evidence.ClosedWindows) {
			w.CappedEdges = 1
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testInputs, testWindows, witnessCopy := inputs, windows, *baseline.Witness
			testInputs.Witness = &witnessCopy
			tc.adjust(&testInputs, &testWindows)
			store := shadowStoreStub{inputs: testInputs, windows: testWindows, ready: true, candidates: func(context.Context, string) ([]evidence.DNSCandidate, error) {
				return nil, errors.New("DNS transport not ready")
			}}
			backend := shadowBackendsStub{front: func(_ context.Context, node model.EdgeNode) (backendreader.FrontResult, error) {
				id := *identities[node.ID].Front
				id.Backend.PodVersion = "18" // Same serving process; ignored by the classifier.
				return backendreader.FrontResult{Identity: id, Status: "ready"}, nil
			}}
			shadow := &passiveASNShadow{store: store, connect: func() passiveShadowBackends { return backend }}
			got := shadow.collect(t.Context(), observed.Add(5*time.Minute))
			testkit.Requiref(t, !(got.status != "incomplete" || got.classification != tc.status || got.referenceAt != observed.Unix()), "did not separate transport and classification: %+v", got)
		})
	}
}
