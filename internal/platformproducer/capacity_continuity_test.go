package platformproducer

import (
	"encoding/json"
	"fugue/internal/testkit"
	"testing"
	"time"
)

func continuityRecoveryFixture() (OfflineEdge, OfflineRecoveryObservation, time.Time) {
	h := capacityHold()
	h.Recovery.Capacity.Version = CapacityContinuityVersion
	h.Recovery.Capacity.RetainAdmissionSeconds = 86400
	base := time.Date(2030, 1, 1, 0, 0, 0, 0, time.UTC)
	o := OfflineRecoveryObservation{}
	for i := 0; i < 3; i++ {
		at := base.Add(time.Duration(i) * 5 * time.Minute)
		e := capacityEvidence(at)
		o = o.RecordCapacity(h, at, true, at.Add(10*time.Minute), &e, "capacity_verified")
	}
	return h, o, base.Add(10 * time.Minute)
}

func TestRecoveryContinuitySurvivesObservationGapAndCheckpointRestart(t *testing.T) {
	h, original, success := continuityRecoveryFixture()
	testkit.Require(t, original.Ready(h, success), "recovery fixture did not complete", original)
	for _, result := range []string{"reference_unavailable", "evidence_unavailable", "code_observation_unavailable"} {
		at := success.Add(2 * time.Hour)
		o := original.RecordCapacity(h, at, false, time.Time{}, nil, result)
		raw, _ := json.Marshal(o)
		var restarted OfflineRecoveryObservation
		testkit.NoErr(t, json.Unmarshal(raw, &restarted))
		testkit.Require(t, !(!restarted.Ready(h, at) || !restarted.ReviewOverdue(h, at) || !restarted.LastSuccess.Equal(success) || !restarted.ProofValidUntil.Equal(original.ProofValidUntil)), "collector failure erased recovery or renewed old evidence", result, restarted)
		testkit.Require(t, !restarted.Ready(h, success.Add(24*time.Hour+time.Nanosecond)), "recovered admission exceeded explicit retention")
	}
}

func TestRecoveryContinuityRetractsForNewNegativeOrChangedIdentity(t *testing.T) {
	h, original, success := continuityRecoveryFixture()
	for _, result := range []string{"capacity_unavailable", "capacity_below_policy", "code_identity_conflict", "route_not_verified", ""} {
		at := success.Add(time.Hour)
		o := original.RecordCapacity(h, at, false, time.Time{}, nil, result)
		testkit.Require(t, !(o.Ready(h, at) || o.Admitted || o.Successes != 0), "new negative hidden by last good evidence", result, o)
	}
	at := success.Add(time.Hour)
	e := capacityEvidence(at)
	e.Code.WorkerPodUID = "replacement"
	o := original.RecordCapacity(h, at, true, at.Add(time.Hour), &e, "capacity_verified")
	testkit.Require(t, !(o.Admitted || o.Successes != 1), "replacement inherited completed recovery", o)
	partial := OfflineRecoveryObservation{}.RecordCapacity(h, at, true, at.Add(time.Hour), &e, "capacity_verified")
	partial = partial.RecordCapacity(h, at.Add(time.Hour), false, time.Time{}, nil, "reference_unavailable")
	testkit.Require(t, !(partial.Admitted || partial.Successes != 0), "incomplete recovery gained continuity", partial)
}

func TestRecoveryContinuityCannotExtendUndeclaredOrMalformedState(t *testing.T) {
	h, original, success := continuityRecoveryFixture()
	changed := h
	copy := *h.Recovery
	capacity := *copy.Capacity
	copy.Capacity, changed.Recovery = &capacity, &copy
	capacity.RetainAdmissionSeconds++
	testkit.Require(t, !original.Ready(changed, success), "changed signed policy reused earlier admission")
	for _, result := range []string{"", "capacity_below_policy"} {
		o := original
		o.LastResult = result
		testkit.Require(t, !o.Ready(h, success), "malformed retained checkpoint accepted")
	}
	h.Recovery.Capacity.RetainAdmissionSeconds = h.Recovery.FreshnessSeconds - 1
	testkit.Require(t, h.Recovery.Validate() != nil, "retention below freshness accepted")
}
