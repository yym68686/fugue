package dnsserver

import (
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"fugue/internal/platformconfig"
	"fugue/internal/routeprobe"
	"fugue/internal/testkit"
)

func TestRecoveryHistoryOrdersDelayedFailuresByPhysicalProbe(t *testing.T) {
	_, plan, policy, facts, now := queryExecutionFixture()
	policy.FactFreshnessSeconds = 120
	start := now.Add(-time.Minute)
	history := &dnsProbeHistoryStore{}
	serving := (&dnsReadinessScheduler{}).shareHistory(history)
	retained := (&dnsReadinessScheduler{}).shareHistory(history)
	probe := plan.Probes[0]
	success := func(seconds int) dnsReadinessFact {
		at := start.Add(time.Duration(seconds) * time.Second)
		fact := facts[0]
		fact.ProbeID = probe.ID
		fact.Proof.CheckedAt, fact.Proof.ValidUntil = at, now.Add(time.Minute)
		serving.observeProbeHistory(&fact, &policy, now)
		return fact
	}
	for _, second := range []int{5, 20, 30, 40} {
		success(second)
	}
	// The retained worker publishes its batch after the serving worker, but
	// actually saw the failure at t=15. A later batch must not re-date it.
	failedAt := start.Add(15 * time.Second)
	failed := evaluateDNSReadinessFact(probe, &policy, routeprobe.Proof{}, errors.New("test probe failed"), failedAt)
	retained.observeProbeHistory(&failed, &policy, now)
	testkit.Require(t, !(failed.Ready || len(failed.ProbeHistory) != 0 || failed.HistoryObservation == nil || !failed.HistoryObservation.ResetAt.Equal(failedAt) || failed.HistoryObservation.PreviousSuccessCount != 1), "delayed failure was treated like a new failure or a success", failed)
	if got := success(10); len(got.ProbeHistory) != 0 {
		t.Fatal("late pre-failure proof crossed the barrier", got.ProbeHistory)
	}
	want := []time.Time{start.Add(20 * time.Second), start.Add(30 * time.Second), start.Add(40 * time.Second), start.Add(50 * time.Second)}
	if got := success(50); !slices.Equal(got.ProbeHistory, want) {
		t.Fatal("delayed failure erased real post-failure recovery", got.ProbeHistory)
	}
	// A result with no trustworthy completion time still fails closed at
	// processing time. No older proof can then reestablish continuity.
	retained.observeProbeHistory(&dnsReadinessFact{ProbeID: probe.ID, Reason: "probe_failed"}, &policy, now)
	if got := success(55); len(got.ProbeHistory) != 0 {
		t.Fatal("missing local completion time weakened the failure barrier", got.ProbeHistory)
	}
}

func TestRecoveryHistoryObservationExplainsResetWithoutRenewingProof(t *testing.T) {
	scheduler := &dnsReadinessScheduler{}
	policy := &platformconfig.DNSReadinessPolicy{FactFreshnessSeconds: 60}
	start := time.Now().UTC()
	observe := func(delta time.Duration, ready bool, reason string) dnsReadinessFact {
		at := start.Add(delta)
		fact := dnsReadinessFact{ProbeID: "probe", Ready: ready, Reason: reason, Proof: routeprobe.Proof{CheckedAt: at, ValidUntil: at.Add(time.Minute)}}
		scheduler.observeProbeHistoryKey("authorized-history", &fact, policy, at)
		testkit.Require(t, !(!fact.Proof.CheckedAt.Equal(at) || !fact.Proof.ValidUntil.Equal(at.Add(time.Minute)) || fact.Ready != ready), "observation changed proof or readiness")
		return fact
	}
	first := observe(0, true, "")
	testkit.Require(t, !(first.HistoryObservation == nil || first.HistoryObservation.ResetReason != "history_started" || first.HistoryObservation.PreviousSuccessCount != 0 || len(first.ProbeHistory) != 1), "new history provenance missing", first)
	key := first.HistoryObservation.KeyDigest
	testkit.Require(t, !(!strings.HasPrefix(key, "sha256:") || len(key) != 71), "history key leaked or lost digest")
	second := observe(10*time.Second, true, "")
	testkit.Require(t, !(second.HistoryObservation.ResetReason != "history_started" || !second.HistoryObservation.ResetAt.Equal(start) || len(second.ProbeHistory) != 2), "success rewrote reset history")
	second.HistoryObservation.ResetReason = "caller-mutation"
	failed := observe(20*time.Second, false, "traffic_release_mismatch")
	testkit.Require(t, !(failed.HistoryObservation.ResetReason != "negative_observation" || failed.HistoryObservation.ObservationReason != "traffic_release_mismatch" || failed.HistoryObservation.PreviousSuccessCount != 2 || failed.HistoryObservation.PreviousSuccessAt != start.Add(10*time.Second).Format(time.RFC3339Nano) || len(failed.ProbeHistory) != 0), "negative observation cause was lost", failed.HistoryObservation)
	repeated := observe(25*time.Second, false, "probe_unavailable")
	testkit.Require(t, !(!repeated.HistoryObservation.ResetAt.Equal(start.Add(20*time.Second)) || repeated.HistoryObservation.PreviousSuccessCount != 2), "repeated failure erased original reset cause")
	recovered := observe(30*time.Second, true, "")
	testkit.Require(t, !(recovered.HistoryObservation.ResetReason != "negative_observation" || len(recovered.ProbeHistory) != 1), "first new success hid its failure barrier")
	gap := observe(100*time.Second, true, "")
	testkit.Require(t, !(gap.HistoryObservation.ResetReason != "observation_gap" || gap.HistoryObservation.PreviousSuccessCount != 1 || gap.HistoryObservation.PreviousSuccessAt != start.Add(30*time.Second).Format(time.RFC3339Nano) || len(gap.ProbeHistory) != 1 || gap.HistoryObservation.KeyDigest != key), "observation gap was not distinguished", gap.HistoryObservation)
	other := dnsReadinessFact{ProbeID: "probe", Ready: true, Proof: gap.Proof}
	scheduler.observeProbeHistoryKey("different-authority-history", &other, policy, start.Add(100*time.Second))
	testkit.Require(t, !(other.HistoryObservation.KeyDigest == key || other.HistoryObservation.ResetReason != "history_started"), "new authority inherited prior reset provenance")
}

func TestRecoveryHistoryObservationCannotGrantAvailability(t *testing.T) {
	now := time.Now().UTC()
	fact := dnsReadinessFact{Ready: true, Proof: routeprobe.Proof{CheckedAt: now, ValidUntil: now.Add(time.Minute)}, ProbeHistory: []time.Time{now}, HistoryObservation: &dnsProbeHistoryObservation{ResetReason: "history_started", ResetAt: now.Add(-time.Hour), PreviousSuccessCount: 16}}
	testkit.Require(t, !dnsAvailabilityRecovered(availabilityTestPolicy(), fact, time.Minute, now), "diagnostic history granted missing actual recovery")
	fact.ProbeHistory = []time.Time{now.Add(-10 * time.Second), now}
	testkit.Require(t, dnsAvailabilityRecovered(availabilityTestPolicy(), fact, time.Minute, now), "diagnostic history changed valid recovery")
	fact.Ready = false
	testkit.Require(t, !dnsAvailabilityRecovered(availabilityTestPolicy(), fact, time.Minute, now), "diagnostics overrode negative proof")
}
