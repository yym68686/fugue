package passiveasnwriter

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"
	"time"

	"fugue/internal/dnsserver"
	"fugue/internal/edgequality"
	"fugue/internal/frontnetwork"
	"fugue/internal/model"
	"fugue/internal/observationstorage"
	"fugue/internal/passiveasn/backendproof"
	"fugue/internal/passiveasn/backendreader"
	"fugue/internal/passiveasn/checkpoint"
	"fugue/internal/passiveasn/evidence"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

type passTestInputs struct {
	value observationstorage.PassiveASNInputs
	ready bool
	err   error
}

func (i passTestInputs) ReadPassiveASNInputs(context.Context) (observationstorage.PassiveASNInputs, bool, error) {
	return i.value, i.ready, i.err
}

func (i passTestInputs) ReadPassiveASNDNSCandidates(context.Context, string) ([]evidence.DNSCandidate, error) {
	return []evidence.DNSCandidate{{}}, nil
}

type passTestBackends struct {
	front func(model.EdgeNode) (backendreader.FrontResult, error)
	dns   func(string, time.Time) (backendproof.DNSObservation, error)
}

func (b passTestBackends) ReadFront(_ context.Context, node model.EdgeNode) (backendreader.FrontResult, error) {
	return b.front(node)
}

func (b passTestBackends) ReadDNS(_ context.Context, node string, _ []evidence.DNSCandidate, at time.Time) (backendproof.DNSObservation, error) {
	return b.dns(node, at)
}

type passTestCommitter func(context.Context, time.Time, []string, []model.EdgeNetworkSample, func([]byte, evidence.ClosedWindows) ([]byte, error)) (bool, error)

func (f passTestCommitter) CommitPassiveASNObservation(ctx context.Context, at time.Time, edges []string, samples []model.EdgeNetworkSample, next func([]byte, evidence.ClosedWindows) ([]byte, error)) (bool, error) {
	return f(ctx, at, edges, samples, next)
}

func TestRunPassDoesNotReadBackendsOrWriteWithoutWorkerOwnershipAndMapping(t *testing.T) {
	errInput := errors.New("projection unavailable")
	for _, test := range []struct {
		name, owner string
		ready       bool
		inputErr    error
		want        PassStatus
	}{
		{"api owns", observationstorage.PassiveASNAPIWriter, true, nil, PassInactive},
		{"missing projection", observationstorage.PassiveASNObservationWriter, false, nil, PassInputStale},
		{"no mapping", observationstorage.PassiveASNObservationWriter, true, nil, PassNoMapping},
		{"read failure", "", false, errInput, ""},
	} {
		t.Run(test.name, func(t *testing.T) {
			// The zero test ports panic if any backend or writer is called.
			got, err := RunPass(t.Context(), time.Now(), passTestInputs{value: observationstorage.PassiveASNInputs{Owner: test.owner},
				ready: test.ready, err: test.inputErr}, passTestBackends{}, passTestCommitter(nil), nil)
			testkit.Requiref(t, !(got != test.want || !errors.Is(err, test.inputErr)), "RunPass = %q, %v; want %q, %v", got, err, test.want, test.inputErr)
		})
	}
}

func TestRunPassCommitsClosedSamplesAndCarriesOnlyCurrentDNSIdentity(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 15, 1, 0, time.UTC)
	cutoff := at.Truncate(edgequality.PassiveASNInterval)
	closed, open := passiveASNFixtureSample(cutoff.Add(-time.Minute)), passiveASNFixtureSample(cutoff)
	node := func(id, address string, healthy bool) evidence.RouteNode {
		return evidence.RouteNode{ID: id, GroupID: "group-" + id, IPv4: address, Healthy: healthy,
			LastSeenAt: &at, RouteBundleVersion: "bundle"}
	}
	policy := func(id string) platformconfig.DNSClientPolicy {
		return platformconfig.DNSClientPolicy{NodeID: id, Rules: []platformconfig.DNSClientRule{{CIDR: "198.51.100.0/24", ASN: "64496"}}}
	}
	inputs := passTestInputs{ready: true, value: observationstorage.PassiveASNInputs{Owner: observationstorage.PassiveASNObservationWriter,
		Nodes:    []evidence.RouteNode{node("edge-b", "192.0.2.2", true), node("edge-a", "192.0.2.1", true), node("edge-c", "192.0.2.3", false)},
		Mappings: []platformconfig.DNSClientPolicy{policy("dns-a"), policy("dns-b"), policy("dns-c")}}}
	proof := checkpoint.DNSProof{Process: "old", PodUID: "pod", ScopeKey: "scope", Publication: dnsserver.DNSDecisionPublication{ArtifactID: "artifact"}}
	verified := proof
	verified.Verified = true
	previous, err := json.Marshal(checkpoint.State{ObservedAt: at.Add(-time.Minute), DNSProofs: map[string]checkpoint.DNSProof{
		"dns-a": verified, "dns-b": verified, "dns-c": verified}})
	testkit.NoErr(t, err)
	backends := passTestBackends{
		front: func(n model.EdgeNode) (backendreader.FrontResult, error) {
			if n.ID != "edge-a" {
				return backendreader.FrontResult{}, errors.New("front unavailable")
			}
			return backendreader.FrontResult{Identity: edgequality.PassiveFrontIdentity{Backend: *closed.ClientNetwork.Backend,
				ProcessStartedAt: at.Add(-time.Hour), IPv4: n.PublicIPv4}, Status: "ready", Stats: &frontnetwork.PassiveStats{},
				Samples: []model.EdgeNetworkSample{closed, open}}, nil
		},
		dns: func(node string, atRead time.Time) (backendproof.DNSObservation, error) {
			testkit.Check(t, atRead.Equal(at), "DNS proof did not use the observation reference time")
			got := proof
			switch node {
			case "dns-b":
				got.Process = "new"
			case "dns-c":
				return backendproof.DNSObservation{}, errors.New("journal unavailable")
			}
			return backendproof.DNSObservation{Proof: got}, nil
		},
	}
	writer := passTestCommitter(func(_ context.Context, when time.Time, edges []string, samples []model.EdgeNetworkSample, transition func([]byte, evidence.ClosedWindows) ([]byte, error)) (bool, error) {
		testkit.Requiref(t, !(!when.Equal(at) || !reflect.DeepEqual(edges, []string{"edge-a", "edge-b"}) || !reflect.DeepEqual(samples, []model.EdgeNetworkSample{closed})), "wrong pass source: at=%v edges=%v sample count=%d", when, edges, len(samples))
		windows := evidence.ClosedWindows{CurrentEnd: cutoff, PriorEnd: cutoff.Add(-edgequality.PassiveASNWindow), Current: samples}
		raw, err := transition(previous, windows)
		if err != nil {
			return false, err
		}
		var next checkpoint.State
		if err := json.Unmarshal(raw, &next); err != nil {
			return false, err
		}
		testkit.Requiref(t, reflect.DeepEqual(next.ExplorationHolds, []edgequality.PassiveEndpoint{{EdgeID: "edge-b", GroupID: "group-edge-b", Address: "192.0.2.2"}}), "wrong exploration holds: %v", next.ExplorationHolds)
		testkit.Requiref(t, !(len(next.DNSProofs) != 2 || !next.DNSProofs["dns-a"].Verified || !next.DNSProofs["dns-a"].WireVerified ||
			next.DNSProofs["dns-b"].Process != "new" || next.DNSProofs["dns-b"].Verified || next.DNSProofs["dns-b"].WireVerified), "DNS proof leaked across a process change or read failure: %+v", next.DNSProofs)
		return true, nil
	})
	if got, err := RunPass(t.Context(), at, inputs, backends, writer, nil); got != PassCommitted || err != nil {
		t.Fatalf("RunPass = %q, %v", got, err)
	}
	denied := passTestCommitter(func(context.Context, time.Time, []string, []model.EdgeNetworkSample, func([]byte, evidence.ClosedWindows) ([]byte, error)) (bool, error) {
		return false, nil // capture began before an ownership change or another pass won
	})
	if got, err := RunPass(t.Context(), at, inputs, backends, denied, nil); got != PassContended || err != nil {
		t.Fatalf("denied write reported as a completed pass: %q, %v", got, err)
	}
}
