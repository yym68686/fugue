package platformproducer

import (
	"crypto/ed25519"
	"encoding/hex"
	"testing"
	"time"
)

func TestProviderResetNeedsPinnedKeyAndExactExhaustion(t *testing.T) {
	hold, prior, start := singleRecoveryFixture(t)
	public, private, err := ed25519.GenerateKey(nil)
	if err != nil {
		t.Fatal(err)
	}
	reset := &QuotaReset{Mode: "provider_reported", ProviderPublicKey: hex.EncodeToString(public)}
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1, QuotaReset: reset}
	pending := hold.pendingProviderHold()
	before := ProjectionPolicyInput{OfflineEdges: []OfflineEdge{pending}}
	after := ProjectionPolicyInput{OfflineEdges: []OfflineEdge{hold}}
	code := prior.Capacity.Code
	state := (OfflineRecoveryObservation{}).RecordPassive(pending, code, time.Time{}, time.Time{}, start)
	when := start.Add(time.Hour)
	failed := when.Add(-time.Second)
	state = state.RecordPassive(pending, code, failed, time.Time{}, failed)
	if pending.TrialAuthorized(when) || ValidateOfflineEdges(before.OfflineEdges) != nil {
		t.Fatal("pinned key without report must remain pending")
	}
	reset.ResetAt = when
	message := "fugue.edge-quota-reset/v1\n" + OfflineRecoveryDigest(pending) + "\n" + when.Format(time.RFC3339)
	reset.ProviderSignature = hex.EncodeToString(ed25519.Sign(private, []byte(message)))
	if err := validateOfflinePolicyDelta(before, after); err != nil {
		t.Fatal(err)
	}
	if validateOfflinePolicyDelta(ProjectionPolicyInput{}, after) == nil || hold.TrialAuthorized(failed) || !hold.TrialAuthorized(when) {
		t.Fatal("grant must follow the pinned hold and reset time")
	}
	if OfflineRecoveryKey(hold) != OfflineRecoveryKey(pending) || state.ForPublication(hold, when).Ready(hold, when) {
		t.Fatal("report bypassed the existing suspension")
	}
	trialAt := failed.Add(time.Minute)
	trial := state.ForPublication(hold, trialAt)
	if !trial.Trial || trial.Admitted || !trial.Ready(hold, trialAt) || trial.Ready(pending, trialAt) {
		t.Fatal("zero-traffic recovery requires the verified report")
	}
	for _, change := range []func(*OfflineEdge){
		func(other *OfflineEdge) { other.EdgeID = "edge-c" },
		func(other *OfflineEdge) { other.Recovery.PassiveSince = start.Add(time.Second) },
		func(other *OfflineEdge) { other.Recovery.QuotaReset.ResetAt = when.Add(-time.Second) },
		func(other *OfflineEdge) { other.Recovery.QuotaReset.Mode = "scheduled_reset" },
		func(other *OfflineEdge) { other.Recovery.QuotaReset.ProviderSignature = "00" },
	} {
		other := hold.pendingProviderHold()
		*other.Recovery.QuotaReset = *reset
		change(&other)
		if ValidateOfflineEdges([]OfflineEdge{other}) == nil || other.TrialAuthorized(trialAt) {
			t.Fatal("invalid or replayed provider evidence accepted")
		}
	}
}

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

func TestPassiveRecoveryNeverReusesSuccessFromBeforeQuotaReset(t *testing.T) {
	hold, prior, start := singleRecoveryFixture(t)
	hold.Reason = "quota_exhausted"
	reset := start.Add(time.Hour)
	hold.Recovery = &OfflineEdgeRecoveryPolicy{PassiveSince: start, SuccessThreshold: 1, FailureThreshold: 1, QuotaReset: &QuotaReset{Mode: "scheduled_reset", ResetAt: reset}}
	code, zero := prior.Capacity.Code, time.Time{}
	state := (OfflineRecoveryObservation{}).RecordPassive(hold, code, zero, zero, start)
	old := reset.Add(-time.Second)
	state = state.RecordPassive(hold, code, zero, old, reset)
	if state.Admitted || state.Successes != 0 || state.ForPublication(hold, old).Trial {
		t.Fatalf("credited pre-reset request: %+v", state)
	}
	state.FirstSuccess, state.LastSuccess, state.LastAttempt = old, old, old
	state.Admitted, state.Successes, state.LastResult = true, 1, "passive_forward_verified"
	if state.Ready(hold, reset) {
		t.Fatal("legacy quorum bypassed reset")
	}
	if stale := state.ForPublication(hold, reset); stale.Trial || stale.Admitted || stale.Ready(hold, reset) {
		t.Fatal("invalid quorum was converted into trial without a fresh observation")
	}
	state = state.RecordPassive(hold, code, zero, old, reset)
	trial := state.ForPublication(hold, reset)
	if !trial.Ready(hold, reset) || !trial.Trial || trial.Admitted || !trial.LastSuccess.IsZero() {
		t.Fatalf("wanted trial only: %+v", trial)
	}
	state = state.RecordPassive(hold, code, zero, reset, reset)
	if !state.Admitted || !state.ForPublication(hold, reset).Ready(hold, reset) {
		t.Fatalf("new window success rejected: %+v", state)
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
