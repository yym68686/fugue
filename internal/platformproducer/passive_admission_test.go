package platformproducer

import (
	"testing"
	"time"
)

func TestMonthlyResetFollowsLastExhaustionAndCivilTime(t *testing.T) {
	hold, _, start := singleRecoveryFixture(t)
	hold.Reason = "quota_exhausted"
	reset := &QuotaReset{Mode: "scheduled_reset", MonthlyDay: 31, TimeZone: "Asia/Shanghai"}
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1, QuotaReset: reset}
	hold.Recovery.PassiveSince = time.Date(2028, 2, 1, 0, 0, 0, 0, time.UTC)
	when := time.Date(2028, 2, 28, 16, 0, 0, 0, time.UTC)
	if hold.TrialAuthorized(when.Add(-time.Second)) || !hold.TrialAuthorized(when) {
		t.Fatal("not the local leap-year month end")
	}
	hold.Recovery.PassiveSince = when
	next := time.Date(2028, 3, 30, 16, 0, 0, 0, time.UTC)
	if hold.TrialAuthorized(when) || !hold.TrialAuthorized(next) {
		t.Fatal("new exhaustion must win even when simultaneous")
	}
	for _, bad := range []QuotaReset{{Mode: "provider_reported"}, {Mode: "manual"}, {Mode: "scheduled_reset", TimeZone: "Local", MonthlyDay: 1}, {Mode: "scheduled_reset", TimeZone: "UTC", MonthlyDay: 32}, {Mode: "scheduled_reset", MonthlyDay: 1, TimeZone: "UTC", ResetAt: next}} {
		hold.Recovery.QuotaReset = &bad
		if hold.TrialAuthorized(next) {
			t.Fatalf("unverified grant: %+v", bad)
		}
	}
}

func TestPassiveIdentityChangeAndHardRestriction(t *testing.T) {
	hold, prior, start := singleRecoveryFixture(t)
	hold.Reason = "network_unavailable"
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1}
	code := prior.Capacity.Code
	zero := time.Time{}
	observation := (OfflineRecoveryObservation{}).RecordPassive(hold, code, zero, zero, start)
	failed := start.Add(2 * time.Minute)
	observation = observation.RecordPassive(hold, code, failed, zero, failed)
	code.WorkerPodUID = "replacement"
	now := failed.Add(10 * time.Second)
	observation = observation.RecordPassive(hold, code, failed, now.Add(-time.Second), now)
	if observation.ForPublication(hold, now).Ready(hold, now) || observation.Admitted || !observation.LastSuccess.IsZero() {
		t.Fatal("new identity bypassed suspension")
	}
	at := failed.Add(time.Minute)
	trial := observation.ForPublication(hold, at)
	if !trial.Ready(hold, at) || trial.Ready(hold, now) || trial.Admitted {
		t.Fatal("trial not bound to capture time")
	}
	malformed := *trial.Penalty
	malformed.Until = malformed.Until.Add(-time.Second)
	trial.Penalty = &malformed
	if trial.Ready(hold, at) {
		t.Fatal("shortened cooldown accepted")
	}
	for _, reason := range []string{"quota_exhausted", "maintenance"} {
		hold.Reason = reason
		observation = observation.RecordPassive(hold, code, zero, zero, start)
		observation = observation.RecordPassive(hold, code, zero, at, at)
		if observation.ForPublication(hold, at).Ready(hold, at) {
			t.Fatal("real traffic overrode " + reason)
		}
	}
}

func TestPassiveTrialRequiresRuntimeAndAuthorization(t *testing.T) {
	hold, prior, start := singleRecoveryFixture(t)
	hold.Reason = "network_unavailable"
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1}
	code := prior.Capacity.Code
	var observation OfflineRecoveryObservation
	observation = observation.RecordPassive(hold, code, time.Time{}, time.Time{}, start)
	check := func(at time.Time, allowed bool) {
		t.Helper()
		decision := observation.ForPublication(hold, at)
		if decision.Ready(hold, at) != allowed || decision.Admitted || !decision.LastSuccess.IsZero() {
			t.Fatalf("at=%v want trial=%v: %+v", at, allowed, decision)
		}
	}
	check(start.Add(59*time.Second), false)
	check(start.Add(time.Minute), true)
	failure := start.Add(2 * time.Minute)
	observation = observation.RecordPassive(hold, code, failure, time.Time{}, failure)
	check(failure, false)
	observation = observation.RecordPassive(hold, code, failure, time.Time{}, failure.Add(time.Minute))
	check(failure.Add(time.Minute), true)
	check(failure.Add(31*24*time.Hour), true)
	for _, reason := range []string{"maintenance", "quota_exhausted"} {
		hold.Reason = reason
		hold.ExpectedRecoveryDate = start.Format(time.DateOnly)
		observation = observation.RecordPassive(hold, code, time.Time{}, time.Time{}, start)
		check(start.Add(31*24*time.Hour), false)
	}
	hold.Recovery.QuotaReset = &QuotaReset{Mode: "scheduled_reset", ResetAt: start.Add(24 * time.Hour)}
	observation = observation.RecordPassive(hold, code, time.Time{}, time.Time{}, start)
	check(start.Add(time.Hour), false)
	check(start.Add(24*time.Hour), true)
	observation.RouteCode = nil
	check(start.Add(24*time.Hour), false)
}
