package edgeadmission

import (
	"testing"
	"time"
)

func TestFailureRoundsAndRealRecovery(t *testing.T) {
	at := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	var state Penalty
	for index, minutes := range []time.Duration{1, 5, 15, 30, 60, 60} {
		state = state.Observe(at, time.Time{}, at)
		if state.Streak != min(index+1, 5) || !state.Until.Equal(at.Add(minutes*time.Minute)) {
			t.Fatalf("round %d: %+v", index, state)
		}
		latest := state.Until.Add(-time.Second)
		repeat := state.Observe(latest, time.Time{}, latest)
		if repeat.Streak != state.Streak || repeat.Until != state.Until {
			t.Fatal("failure while suspended extended cooldown")
		}
		at, state = state.Until, repeat
	}
	if state.Observe(time.Time{}, at.Add(time.Hour), at) != state {
		t.Fatal("future success cleared failure")
	}
	state = state.Observe(state.Failure, at, at)
	if state.Streak != 0 || !state.Until.IsZero() || state.Success != at {
		t.Fatal(state)
	}
	if state.Observe(state.Failure, at.Add(time.Second), at.Add(time.Second)) != state {
		t.Fatal("healthy traffic rewrote checkpoint")
	}
	at = at.Add(time.Minute)
	if next := state.Observe(at, time.Time{}, at); next.Streak != 1 {
		t.Fatal(next)
	}
}
