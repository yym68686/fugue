package platformproducer

import (
	"testing"
	"time"
)

func TestPassiveRecoveryDeclarationDigest(t *testing.T) {
	hold := OfflineEdge{EdgeID: "edge-a", EdgeGroupID: "edge-group-a", PublicIPv4: "8.8.8.8", Reason: "quota_exhausted",
		Recovery: &OfflineEdgeRecoveryPolicy{PassiveSince: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), SuccessThreshold: 2, FailureThreshold: 1}}
	if got := OfflineRecoveryDigest(hold); got != "sha256:d0f39425e91255fd25bf4deda99483fefb74c105e8c2d88d3da97cc4b9936762" {
		t.Fatalf("passive declaration differs from release script: %s", got)
	}
}

func TestPassiveRecoveryRequiresDistinctPostFailureTraffic(t *testing.T) {
	hold, previous, at := singleRecoveryFixture(t)
	code := previous.Capacity.Code
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: at, SuccessThreshold: 2, FailureThreshold: 1}
	var state OfflineRecoveryObservation
	state = state.RecordPassive(hold, code, time.Time{}, time.Time{}, at)
	for i, step := range []struct {
		failure, success int
		ready            bool
	}{
		{0, 0, false}, {0, 1, false}, {0, 1, false}, {0, 2, true},
		{3, 2, false}, {0, 2, false}, {3, 4, false}, {3, 5, true},
	} {
		now := at.Add(time.Duration(i+1) * time.Minute)
		state = state.RecordPassive(hold, code, at.Add(time.Duration(step.failure)*time.Second), at.Add(time.Duration(step.success)*time.Second), now)
		if state.Ready(hold, now.Add(24*time.Hour)) != step.ready {
			t.Fatalf("step %d: %+v", i, state)
		}
	}
}

func TestPassiveAdmissionWithoutExternalObservations(t *testing.T) {
	hold, prior, start := singleRecoveryFixture(t)
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1}
	code := prior.Capacity.Code
	var state OfflineRecoveryObservation
	state = state.RecordPassive(hold, code, time.Time{}, time.Time{}, start)
	success := start.Add(time.Second)
	state = state.RecordPassive(hold, code, time.Time{}, success, success)
	idle := start.Add(7 * 24 * time.Hour)
	if !state.Ready(hold, idle) {
		t.Fatal("healthy admission expired without external observations")
	}
	if state.ReviewOverdue(hold, idle) {
		t.Fatal("passive recovery has no scheduled capacity review")
	}
	failure := idle.Add(time.Second)
	state = state.RecordPassive(hold, code, failure, success, failure)
	if state.Ready(hold, failure) {
		t.Fatal("confirmed forwarding failure did not immediately withdraw admission")
	}
	later := failure.Add(24 * time.Hour)
	state = state.RecordPassive(hold, code, time.Time{}, success, later)
	if state.Ready(hold, later) {
		t.Fatal("idle time or replayed traffic restored admission")
	}
	fresh := later.Add(time.Second)
	state = state.RecordPassive(hold, code, failure, fresh, fresh)
	if !state.Ready(hold, fresh) {
		t.Fatal("new traffic failed to restore admission without external observations")
	}
}

func TestReplacementCannotReusePassiveSuccess(t *testing.T) {
	hold, prior, at := singleRecoveryFixture(t)
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: at, SuccessThreshold: 1, FailureThreshold: 1}
	code := prior.Capacity.Code
	var state OfflineRecoveryObservation
	state = state.RecordPassive(hold, code, time.Time{}, time.Time{}, at)
	old := at.Add(time.Second)
	state = state.RecordPassive(hold, code, time.Time{}, old, old)
	if !state.Ready(hold, old) {
		t.Fatal("initial worker did not recover")
	}
	code.WorkerPodUID = "replacement"
	for _, elapsed := range []time.Duration{2 * time.Second, 3 * time.Second} {
		now := at.Add(elapsed)
		state = state.RecordPassive(hold, code, time.Time{}, old, now)
		if state.Ready(hold, now) {
			t.Fatal("replacement inherited old connection")
		}
	}
	fresh := at.Add(4 * time.Second)
	state = state.RecordPassive(hold, code, time.Time{}, fresh, fresh)
	if !state.Ready(hold, fresh) {
		t.Fatal("fresh connection rejected")
	}
}

func TestPassiveRecoveryExcludesActiveSettings(t *testing.T) {
	p := OfflineEdgeRecoveryPolicy{PassiveSince: time.Now().UTC(), SuccessThreshold: 2, FailureThreshold: 1}
	if err := p.Validate(); err != nil {
		t.Fatal(err)
	}
	for _, change := range []func(*OfflineEdgeRecoveryPolicy){
		func(v *OfflineEdgeRecoveryPolicy) { v.Hostname = "app.example.test" },
		func(v *OfflineEdgeRecoveryPolicy) { v.ProbeIntervalSeconds = 300 },
		func(v *OfflineEdgeRecoveryPolicy) { v.FreshnessSeconds = 1800 },
		func(v *OfflineEdgeRecoveryPolicy) { v.FailureThreshold = 2 },
		func(v *OfflineEdgeRecoveryPolicy) { v.SuccessThreshold = 0 },
	} {
		candidate := p
		change(&candidate)
		if candidate.Validate() == nil {
			t.Fatalf("unexpected passive policy accepted: %+v", candidate)
		}
	}
}
