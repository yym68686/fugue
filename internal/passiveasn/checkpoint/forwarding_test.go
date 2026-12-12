package checkpoint

import (
	"encoding/json"
	"fugue/internal/edgequality"
	"testing"
	"time"
)

func TestForwardingBetweenFullObservations(t *testing.T) {
	at := time.Now().UTC()
	endpoint := edgequality.PassiveEndpoint{EdgeID: "edge-a", GroupID: "group-a", Address: "192.0.2.1"}
	raw, err := json.Marshal(State{ObservedAt: at})
	if err != nil {
		t.Fatal(err)
	}
	failure := Observation{At: at.Add(time.Second), ForwardingFailures: []edgequality.PassiveEndpoint{endpoint}}
	raw, err = failure.ApplyForwarding(raw)
	if err != nil || raw == nil {
		t.Fatalf("missing failure: %v", err)
	}
	var failed State
	if json.Unmarshal(raw, &failed) != nil || len(failed.ExplorationHolds) != 1 || failed.ExplorationHolds[0] != endpoint {
		t.Fatal("failed endpoint still eligible for exploration")
	}
	recovery := Observation{At: at.Add(3 * time.Second), ForwardSuccess: map[string]time.Time{endpoint.EdgeID: at.Add(2 * time.Second)}}
	for _, identity := range []edgequality.PassiveEdgeIdentity{{}, {GroupID: endpoint.GroupID, IPv4: "192.0.2.2"}, {GroupID: "other", IPv4: endpoint.Address}} {
		recovery.Identities = map[string]edgequality.PassiveEdgeIdentity{endpoint.EdgeID: identity}
		if changed, err := recovery.ApplyForwarding(raw); err != nil || changed != nil {
			t.Fatalf("unrelated endpoint released failure: %v", err)
		}
	}
	recovery.Identities = map[string]edgequality.PassiveEdgeIdentity{endpoint.EdgeID: {GroupID: endpoint.GroupID, IPv4: endpoint.Address}}
	raw, err = recovery.ApplyForwarding(raw)
	if err != nil {
		t.Fatal(err)
	}
	var state State
	if json.Unmarshal(raw, &state) != nil || !state.ObservedAt.Equal(at) || len(state.ForwardingFailures) != 0 {
		t.Fatal("invalid recovery or renewed ASN evidence")
	}
	if stale, err := failure.ApplyForwarding(raw); err != nil || stale != nil {
		t.Fatal("replayed failure")
	}
}

func TestForwardFailureCheckpointWithoutComparisons(t *testing.T) {
	at := time.Now().UTC()
	endpoint := edgequality.PassiveEndpoint{EdgeID: "edge-a", GroupID: "group-a", Address: "192.0.2.1"}
	pass := Observation{At: at}
	pass.Identities = map[string]edgequality.PassiveEdgeIdentity{endpoint.EdgeID: {GroupID: endpoint.GroupID, IPv4: endpoint.Address}}
	pass.Attribution.Mapping = "signed"
	var raw []byte
	apply := func(wantWrite, wantFailure bool) {
		t.Helper()
		data, _, err := pass.Apply(raw)
		if err != nil || (data != nil) != wantWrite {
			t.Fatalf("write=%t err=%v", data != nil, err)
		}
		if data != nil {
			raw = data
		}
		var state State
		if err := json.Unmarshal(raw, &state); err != nil || (len(state.ForwardingFailures) > 0) != wantFailure {
			t.Fatalf("failures=%v err=%v", state.ForwardingFailures, err)
		}
	}
	apply(true, false)
	pass.Holds = []edgequality.PassiveEndpoint{endpoint}
	pass.ForwardingFailures = pass.Holds
	apply(true, true)
	apply(false, true)
	pass.Holds, pass.ForwardingFailures = nil, nil
	pass.At = at.Add(time.Minute)
	apply(true, true)
	pass.ForwardSuccess = map[string]time.Time{endpoint.EdgeID: at.Add(time.Second)}
	apply(true, false)
	pass.At = at
	pass.ForwardingFailures = []edgequality.PassiveEndpoint{endpoint}
	apply(false, false)
}

func TestForwardFailureSurvivesMissingPass(t *testing.T) {
	at := time.Now()
	endpoint := edgequality.PassiveEndpoint{EdgeID: "edge-a", GroupID: "group-a", Address: "192.0.2.1"}
	last := State{ObservedAt: at, ForwardingFailures: []edgequality.PassiveEndpoint{endpoint}}
	for i, success := range []time.Time{{}, at, at.Add(time.Hour), at.Add(time.Second)} {
		obs := Observation{At: at.Add(time.Minute), ForwardSuccess: map[string]time.Time{endpoint.EdgeID: success}}
		obs.Identities = map[string]edgequality.PassiveEdgeIdentity{endpoint.EdgeID: {GroupID: endpoint.GroupID, IPv4: endpoint.Address}}
		var next State
		obs.mergeFailures(last, &next)
		if (len(next.ForwardingFailures) == 1) != (i < 3) || len(next.ExplorationHolds) != len(next.ForwardingFailures) {
			t.Fatalf("pass %d: %+v", i, next)
		}
		last = next
	}
}
