package platformproducer

import (
	"time"

	"fugue/internal/model/edgeadmission"
)

type QuotaReset struct {
	Mode    string    `json:"mode"`
	ResetAt time.Time `json:"reset_at,omitzero"`
}

func (reset QuotaReset) valid(since time.Time) bool {
	switch reset.Mode {
	case "manual", "provider_reported":
		return reset.ResetAt.IsZero()
	case "scheduled_reset":
		return reset.ResetAt.After(since) && reset.ResetAt.Location() == time.UTC && reset.ResetAt.Nanosecond() == 0
	}
	return false
}

func (hold OfflineEdge) TrialAuthorized(at time.Time) bool {
	policy := hold.Recovery
	if policy == nil || policy.PassiveSince.IsZero() || policy.Validate() != nil || at.Before(policy.PassiveSince) {
		return false
	}
	if hold.Reason == "network_unavailable" {
		return policy.QuotaReset == nil
	}
	reset := policy.QuotaReset
	return hold.Reason == "quota_exhausted" && reset != nil && reset.Mode == "scheduled_reset" && !at.Before(reset.ResetAt)
}

func (observation OfflineRecoveryObservation) trialReady(hold OfflineEdge, at time.Time) bool {
	if !hold.TrialAuthorized(at) || observation.EdgeID != hold.EdgeID || observation.DeclarationDigest != OfflineRecoveryDigest(hold) || observation.RouteCode == nil || !observation.RouteCode.Valid() || observation.Capacity != nil || observation.PassiveIdentitySince.Before(hold.Recovery.PassiveSince) || observation.LastAttempt.Before(observation.PassiveIdentitySince) || observation.LastAttempt.After(at) {
		return false
	}
	if hold.WorkerEnrollment != nil && hold.WorkerEnrollment.NodeUID != observation.RouteCode.NodeUID || hold.Recovery.WorkerTarget != nil && !hold.Recovery.WorkerTarget.Matches(*observation.RouteCode) {
		return false
	}
	if observation.PassiveFailure.IsZero() {
		return observation.Penalty == nil && !at.Before(hold.Recovery.PassiveSince.Add(edgeadmission.Backoff(1)))
	}
	penalty := observation.Penalty
	return penalty != nil && penalty.Failure.Equal(observation.PassiveFailure) && !penalty.Failure.After(observation.LastAttempt) &&
		penalty.Streak >= 1 && penalty.Streak <= edgeadmission.MaxRounds && penalty.Started.After(hold.Recovery.PassiveSince) &&
		!penalty.Started.After(penalty.Failure) && penalty.Failure.Before(penalty.Until) &&
		penalty.Until.Equal(penalty.Started.Add(edgeadmission.Backoff(penalty.Streak))) && !penalty.Suspended(at)
}

func (observation OfflineRecoveryObservation) ForPublication(hold OfflineEdge, at time.Time) OfflineRecoveryObservation {
	if hold.Recovery == nil || hold.Recovery.PassiveSince.IsZero() {
		return observation
	}
	observation.Trial = false
	if !hold.TrialAuthorized(at) {
		observation.Admitted = false
		return observation
	}
	if !observation.Admitted && observation.trialReady(hold, at) {
		observation.Trial = true
	}
	return observation
}
