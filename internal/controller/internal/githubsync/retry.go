// Package githubsync owns the retry policy for revisions tracked by the Controller.
package githubsync

import (
	"strings"
	"time"

	"fugue/internal/model"
)

func trackedGitHubCommitForOperation(op model.Operation) string {
	switch op.Type {
	case model.OperationTypeImport, model.OperationTypeDeploy:
	default:
		return ""
	}
	if op.DesiredOriginSource != nil && model.IsGitHubAppSourceType(op.DesiredOriginSource.Type) {
		return strings.TrimSpace(op.DesiredOriginSource.CommitSHA)
	}
	if op.DesiredSource != nil && model.IsGitHubAppSourceType(op.DesiredSource.Type) {
		return strings.TrimSpace(op.DesiredSource.CommitSHA)
	}
	return ""
}

type RetryState struct {
	ConsecutiveFailures int
	LastFailure         model.Operation
	LastManual          model.Operation
}

const (
	MaxAutomaticFailures       = 3
	transientFailureRetryDelay = 30 * time.Second
)

type RetryHistory struct {
	states map[string]RetryState
}

// ForCommit returns the retry decisions for a previously tracked revision.
func (h RetryHistory) ForCommit(appID, commit string) (RetryState, bool) {
	state, ok := h.states[retryKey(appID, commit)]
	return state, ok
}

// CollectRetryStates folds the operation history in chronological order.
func CollectRetryStates(ops []model.Operation) RetryHistory {
	states := make(map[string]RetryState)
	for _, op := range ops {
		appID := strings.TrimSpace(op.AppID)
		commit := trackedGitHubCommitForOperation(op)
		if appID == "" || commit == "" {
			continue
		}

		key := retryKey(appID, commit)
		state := states[key]
		if gitHubTrackedCommitResetOperation(op) {
			state.ConsecutiveFailures = 0
			state.LastFailure = model.Operation{}
		}
		if gitHubTrackedCommitManualOperation(op) {
			state.LastManual = op
		}
		if gitHubTrackedCommitAutomaticFailure(op) {
			state.ConsecutiveFailures++
			state.LastFailure = op
		}
		states[key] = state
	}
	return RetryHistory{states: states}
}

func retryKey(appID, commit string) string {
	return strings.TrimSpace(appID) + "\x00" + strings.TrimSpace(commit)
}

func gitHubReleaseSucceeded(op model.Operation) bool {
	return op.Type == model.OperationTypeDeploy && op.Status == model.OperationStatusCompleted
}

func gitHubTrackedCommitResetOperation(op model.Operation) bool {
	if trackedGitHubCommitForOperation(op) == "" {
		return false
	}
	if gitHubReleaseSucceeded(op) {
		return true
	}
	return gitHubTrackedCommitManualOperation(op)
}

func gitHubTrackedCommitAutomaticFailure(op model.Operation) bool {
	return trackedGitHubCommitForOperation(op) != "" &&
		Requested(op) &&
		op.Status == model.OperationStatusFailed
}

func gitHubTrackedCommitManualOperation(op model.Operation) bool {
	if trackedGitHubCommitForOperation(op) == "" || Requested(op) {
		return false
	}
	return op.RequestedByType != model.ActorTypeSystem && !strings.HasPrefix(op.RequestedByID, "fugue-controller/")
}

func BillingFailure(op model.Operation) bool {
	return strings.Contains(strings.ToLower(op.ErrorMessage), "billing balance depleted")
}

func Requested(op model.Operation) bool {
	return strings.TrimSpace(op.RequestedByID) == model.OperationRequestedByGitHubSyncController
}

func RetryReady(
	state RetryState,
	now time.Time,
	baseDelay time.Duration,
	maxDelay time.Duration,
) bool {
	if state.ConsecutiveFailures >= MaxAutomaticFailures {
		return false
	}
	if state.LastFailure.ID == "" {
		return true
	}

	retryDelay := Backoff(baseDelay, maxDelay, state.ConsecutiveFailures)
	if gitHubTrackedCommitTransientFailure(state.LastFailure) &&
		retryDelay > transientFailureRetryDelay {
		retryDelay = transientFailureRetryDelay
	}
	if retryDelay <= 0 {
		return true
	}

	retryAnchor := state.LastFailure.UpdatedAt
	if state.LastFailure.CompletedAt != nil {
		retryAnchor = *state.LastFailure.CompletedAt
	}
	return !now.Before(retryAnchor.Add(retryDelay))
}

func Backoff(baseDelay, maxDelay time.Duration, consecutiveFailures int) time.Duration {
	if consecutiveFailures <= 0 {
		return 0
	}
	if baseDelay <= 0 {
		baseDelay = 5 * time.Minute
	}
	if maxDelay <= 0 {
		maxDelay = time.Hour
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}

	delay := baseDelay
	for failures := 1; failures < consecutiveFailures; failures++ {
		if delay >= maxDelay {
			return maxDelay
		}
		if delay > maxDelay/2 {
			return maxDelay
		}
		delay *= 2
	}
	if delay > maxDelay {
		return maxDelay
	}
	return delay
}

func gitHubTrackedCommitTransientFailure(op model.Operation) bool {
	if op.ID == "" {
		return false
	}
	message := strings.ToLower(strings.TrimSpace(op.ErrorMessage + " " + op.ResultMessage))
	for _, marker := range []string{
		"check active app operations",
		"context deadline exceeded",
		"iterate operations",
		"store timeout",
		"connection reset",
		"connection refused",
	} {
		if strings.Contains(message, marker) {
			return true
		}
	}
	return false
}
