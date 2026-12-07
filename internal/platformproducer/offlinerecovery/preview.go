package offlinerecovery

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"time"

	"fugue/internal/platformproducer"
)

// SchedulePreview is a point-in-time decision before the pass budget. It
// neither authorizes a probe nor predicts that a later claim will succeed.
type SchedulePreview struct {
	Declarations int    `json:"declarations"`
	Due          int    `json:"due"`
	InputDigest  string `json:"input_digest"`
	DueDigest    string `json:"due_digest"`
}

// PreviewAPIRoutes derives authorized declarations from the API scheduler's
// pinned artifacts, independently of the Guardian's signed projection.
// Require independent capacity scheduling: otherwise route decisions share
// the same pass and attempt budget with capacity tasks.
func (r Reconciler) PreviewAPIRoutes(ctx context.Context, gate platformproducer.Policy, at time.Time,
	read func(context.Context, string) ([]byte, error)) (SchedulePreview, error) {
	if !r.ExternalCapacity || read == nil {
		return SchedulePreview{}, errUnconfigured
	}
	var holds []platformproducer.OfflineEdge
	if gate.Mode != "paused" {
		_, selected, err := r.loadRecoveryInputs(ctx, gate)
		if err != nil {
			return SchedulePreview{}, err
		}
		holds = selected
	}
	return PreviewVerifiedRoutes(ctx, at, holds, func(ctx context.Context, key string) (time.Time, error) {
		raw, err := read(ctx, key)
		if err != nil {
			return time.Time{}, err
		}
		observation, err := decodeObservation(raw)
		return observation.LastAttempt, err
	})
}

// PreviewVerifiedRoutes uses the scheduler's ordering and retry predicate.
// Only the last-attempt field is needed. A missing or unreadable observation
// must not be silently dropped from the evidence; a legitimate empty
// checkpoint is represented by a zero time.
func PreviewVerifiedRoutes(ctx context.Context, at time.Time, holds []platformproducer.OfflineEdge,
	readLastAttempt func(context.Context, string) (time.Time, error)) (SchedulePreview, error) {
	if readLastAttempt == nil || at.IsZero() {
		return SchedulePreview{}, errUnconfigured
	}
	if err := validateRouteOnlyHolds(holds); err != nil {
		return SchedulePreview{}, err
	}
	type input struct {
		Key         string    `json:"key"`
		LastAttempt time.Time `json:"last_attempt"`
	}
	tasks := make([]recoveryTask, 0, len(holds))
	inputs := make([]input, 0, len(holds))
	for _, hold := range holds {
		key := platformproducer.OfflineRecoveryKey(hold)
		last, err := readLastAttempt(ctx, key)
		if err != nil {
			return SchedulePreview{}, err
		}
		tasks = append(tasks, recoveryTask{hold, platformproducer.OfflineRecoveryObservation{LastAttempt: last}})
		inputs = append(inputs, input{key, last.UTC()})
	}
	if err := ctx.Err(); err != nil {
		return SchedulePreview{}, err
	}
	sortRecoveryTasks(tasks)
	due := make([]string, 0, len(tasks))
	for _, task := range tasks {
		if recoveryDue(task, at) {
			due = append(due, platformproducer.OfflineRecoveryKey(task.hold))
		}
	}
	raw, err := json.Marshal(inputs)
	if err != nil {
		return SchedulePreview{}, err
	}
	ready, err := json.Marshal(due)
	if err != nil {
		return SchedulePreview{}, err
	}
	return SchedulePreview{len(holds), len(due), fmt.Sprintf("sha256:%x", sha256.Sum256(raw)),
		fmt.Sprintf("sha256:%x", sha256.Sum256(ready))}, nil
}
