package platformproducer

import (
	"time"
	_ "time/tzdata"

	"fugue/internal/model/edgeadmission"
)

type QuotaReset struct {
	Mode       string    `json:"mode"`
	ResetAt    time.Time `json:"reset_at,omitzero"`
	MonthlyDay int       `json:"monthly_day,omitempty"`
	TimeZone   string    `json:"time_zone,omitempty"`
}

func (reset QuotaReset) valid(since time.Time) bool {
	if reset.MonthlyDay != 0 || reset.TimeZone != "" {
		_, ok := reset.monthlyBoundary(since)
		return ok
	}
	switch reset.Mode {
	case "manual", "provider_reported":
		return reset.ResetAt.IsZero()
	case "scheduled_reset":
		return reset.ResetAt.After(since) && reset.ResetAt.Location() == time.UTC && reset.ResetAt.Nanosecond() == 0
	}
	return false
}

func (reset QuotaReset) monthlyBoundary(since time.Time) (time.Time, bool) {
	if reset.Mode != "scheduled_reset" || !reset.ResetAt.IsZero() || reset.MonthlyDay < 1 || reset.MonthlyDay > 31 || reset.TimeZone == "" || reset.TimeZone == "Local" || len(reset.TimeZone) > 128 {
		return time.Time{}, false
	}
	location, err := time.LoadLocation(reset.TimeZone)
	if err != nil {
		return time.Time{}, false
	}
	local := since.In(location)
	for offset := 0; offset < 2; offset++ {
		last := time.Date(local.Year(), local.Month()+time.Month(offset)+1, 0, 12, 0, 0, 0, location)
		day := min(reset.MonthlyDay, last.Day())
		boundary := time.Date(last.Year(), last.Month(), day, 0, 0, 0, 0, location)
		if boundary.Day() != day || boundary.Hour() != 0 || boundary.Minute() != 0 || boundary.Second() != 0 {
			return time.Time{}, false
		}
		_, offsetBefore := boundary.Add(-time.Second).Zone()
		_, offsetAfter := boundary.Add(time.Second).Zone()
		_, offsetLater := boundary.Add(time.Hour).Zone()
		if offsetBefore > offsetAfter || offsetAfter > offsetLater && boundary.Add(time.Duration(offsetAfter-offsetLater)*time.Second).Hour() == 0 {
			return time.Time{}, false
		}
		if boundary.After(since) {
			return boundary.UTC(), true
		}
	}
	return time.Time{}, false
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
	if hold.Reason != "quota_exhausted" || reset == nil || reset.Mode != "scheduled_reset" {
		return false
	}
	if !reset.ResetAt.IsZero() {
		return !at.Before(reset.ResetAt)
	}
	boundary, ok := reset.monthlyBoundary(policy.PassiveSince)
	return ok && !at.Before(boundary)
}

func (o OfflineRecoveryObservation) passiveIdentityBound(hold OfflineEdge, at time.Time) bool {
	p := hold.Recovery
	return p != nil && !p.PassiveSince.IsZero() && p.Capacity == nil && o.Capacity == nil &&
		o.EdgeID == hold.EdgeID && o.DeclarationDigest == OfflineRecoveryDigest(hold) &&
		!o.PassiveIdentitySince.Before(p.PassiveSince) && !o.LastAttempt.Before(o.PassiveIdentitySince) && !o.LastAttempt.After(at) &&
		o.RouteCode != nil && o.RouteCode.Valid() && (p.WorkerTarget == nil || p.WorkerTarget.Matches(*o.RouteCode)) &&
		(hold.WorkerEnrollment == nil || hold.WorkerEnrollment.NodeUID == o.RouteCode.NodeUID)
}

func (observation OfflineRecoveryObservation) trialReady(hold OfflineEdge, at time.Time) bool {
	if !hold.TrialAuthorized(at) || !observation.passiveIdentityBound(hold, at) {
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
	if observation.Admitted {
		// Only a fresh observation can discard a contradictory or expired quorum.
		observation.Admitted = hold.TrialAuthorized(at) && observation.Ready(hold, at)
		observation.Trial = false
		return observation
	}
	observation.Trial = observation.trialReady(hold, at)
	return observation
}
