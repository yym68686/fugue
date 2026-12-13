package checkpoint

import (
	"encoding/json"
	"testing"
	"time"

	"fugue/internal/edgequality"
)

func TestCoolingEndpointReentersWithoutNewTraffic(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	endpoint := edgequality.PassiveEndpoint{EdgeID: "edge-a", GroupID: "group-a", Address: "192.0.2.1"}
	identity := edgequality.PassiveEdgeIdentity{GroupID: endpoint.GroupID, IPv4: endpoint.Address, Front: &edgequality.PassiveFrontIdentity{ProcessStartedAt: start.Add(-time.Hour)}}
	identity.Front.Backend.PodUID = "front-a"
	observation := Observation{At: start, Identities: map[string]edgequality.PassiveEdgeIdentity{endpoint.EdgeID: identity}, ForwardingFailures: []edgequality.PassiveEndpoint{endpoint}, FailureEvents: map[string]time.Time{endpoint.EdgeID: start}}
	raw, err := json.Marshal(State{ObservedAt: start})
	if err != nil {
		t.Fatal(err)
	}
	apply := func(delay time.Duration, wantWrite, wantBlocked bool) {
		t.Helper()
		observation.At = start.Add(delay)
		data, err := observation.ApplyForwarding(raw)
		if err != nil || (data != nil) != wantWrite {
			t.Fatalf("delay=%s write=%t err=%v", delay, data != nil, err)
		}
		if data != nil {
			raw = data
		}
		var state State
		if json.Unmarshal(raw, &state) != nil || !state.ObservedAt.Equal(start) || (len(state.ForwardingFailures) > 0) != wantBlocked || (len(state.ExplorationHolds) > 0) != wantBlocked {
			t.Fatalf("delay=%s: %s", delay, raw)
		}
	}
	apply(time.Second, true, true)
	for repeat := 2; repeat <= 101; repeat++ {
		apply(time.Duration(repeat)*time.Second/2, false, true)
	}
	apply(time.Minute, true, false)
	apply(2*time.Minute, false, false)
	observation.FailureEvents[endpoint.EdgeID] = start.Add(3 * time.Minute)
	apply(3*time.Minute, true, true)
	observation.ForwardingFailures = nil
	observation.FailureEvents = map[string]time.Time{endpoint.EdgeID: {}}
	apply(7*time.Minute, false, true)
	apply(8*time.Minute, true, false)
	apply(31*24*time.Hour, false, false)
}
