package edgeadmission

import "time"

type Penalty struct {
	Failure time.Time `json:"failure,omitzero"`
	Started time.Time `json:"started,omitzero"`
	Success time.Time `json:"success,omitzero"`
	Until   time.Time `json:"until,omitzero"`
	Streak  int       `json:"streak,omitempty"`
}

const MaxRounds = 5

func Backoff(round int) time.Duration {
	minutes := [...]time.Duration{1, 5, 15, 30, 60}
	return minutes[min(max(round, 1), len(minutes))-1] * time.Minute
}

func (penalty Penalty) Suspended(at time.Time) bool {
	return at.Before(penalty.Until)
}

func (penalty Penalty) Observe(failure, success, at time.Time) Penalty {
	if at.IsZero() {
		return penalty
	}
	if failure.After(at) {
		failure = time.Time{}
	}
	if success.After(at) {
		success = time.Time{}
	}
	if success.Before(failure) {
		penalty = penalty.succeed(success)
	}
	if failure.After(penalty.Failure) && !failure.Before(penalty.Success) && !failure.IsZero() {
		penalty.Failure = failure.UTC()
		if !penalty.Suspended(failure) {
			penalty.Started = failure.UTC()
			penalty.Streak = min(penalty.Streak+1, MaxRounds)
			penalty.Until = failure.UTC().Add(Backoff(penalty.Streak))
		}
	}
	return penalty.succeed(success)
}

func (penalty Penalty) succeed(success time.Time) Penalty {
	if penalty.Streak > 0 && success.After(penalty.Failure) && success.After(penalty.Success) && !penalty.Suspended(success) {
		penalty.Success = success.UTC()
		penalty.Started = time.Time{}
		penalty.Streak = 0
		penalty.Until = time.Time{}
	}
	return penalty
}
