package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"fugue/internal/controller/internal/githubsync"
	"fugue/internal/model"
	"fugue/internal/store"
)

const gitHubSourceSyncMaxUserActionFailures = 3

type gitHubSourceSyncErrorClass struct {
	Code            string
	NeedsUserAction bool
}

func gitHubSourceSyncCheckReady(status *model.AppSourceSyncStatus, now time.Time) bool {
	if status == nil {
		return true
	}
	if strings.TrimSpace(status.Phase) == model.AppSourceSyncPhaseSuspended {
		return false
	}
	if status.NextCheckAt != nil && now.Before(*status.NextCheckAt) {
		return false
	}
	return true
}

func (s *Service) recordGitHubSourceSyncFailure(ctx context.Context, app model.App, source model.AppSource, checkErr error, now time.Time) {
	if checkErr == nil {
		return
	}

	previous := model.CloneAppSourceSyncStatus(app.Status.SourceSync)
	class := classifyGitHubSourceSyncError(checkErr)
	failures := 1
	if previous != nil && strings.TrimSpace(previous.Provider) == model.AppSourceSyncProviderGitHub {
		failures = previous.ConsecutiveFailures + 1
	}

	lastCheckedAt := now
	lastErrorAt := now
	status := &model.AppSourceSyncStatus{
		Provider:            model.AppSourceSyncProviderGitHub,
		Phase:               model.AppSourceSyncPhaseDegraded,
		ConsecutiveFailures: failures,
		LastCheckedAt:       &lastCheckedAt,
		LastErrorAt:         &lastErrorAt,
		LastErrorCode:       class.Code,
		LastErrorMessage:    sanitizeGitHubSourceSyncError(checkErr),
		NeedsUserAction:     class.NeedsUserAction,
	}

	if previous != nil {
		status.LastSuccessAt = previous.LastSuccessAt
	}
	if class.NeedsUserAction && failures >= gitHubSourceSyncMaxUserActionFailures {
		suspendedAt := now
		status.Phase = model.AppSourceSyncPhaseSuspended
		status.SuspendedAt = &suspendedAt
	} else {
		nextCheckAt := now.Add(gitHubSourceSyncRetryDelay(
			s.Config.GitHubSyncCheckRetryBaseDelay,
			s.Config.GitHubSyncCheckRetryMaxDelay,
			failures,
		))
		status.NextCheckAt = &nextCheckAt
	}

	recorded, err := s.Store.RecordAppSourceSyncCheck(ctx, app, status)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) && s.Logger != nil {
			s.Logger.Printf("github sync source status update failed for app=%s: %v", app.ID, err)
		}
		return
	}
	if !recorded || s.Logger == nil {
		return
	}

	repo := strings.TrimSpace(source.RepoURL)
	branch := strings.TrimSpace(source.RepoBranch)
	if status.Phase == model.AppSourceSyncPhaseSuspended {
		if previous == nil || strings.TrimSpace(previous.Phase) != model.AppSourceSyncPhaseSuspended {
			s.Logger.Printf(
				"github sync suspended for app=%s repo=%s branch=%s code=%s failures=%d: %s",
				app.ID,
				repo,
				branch,
				status.LastErrorCode,
				status.ConsecutiveFailures,
				status.LastErrorMessage,
			)
		}
		return
	}

	nextCheckAt := ""
	if status.NextCheckAt != nil {
		nextCheckAt = status.NextCheckAt.Format(time.RFC3339)
	}
	s.Logger.Printf(
		"github sync check failed for app=%s repo=%s branch=%s code=%s failures=%d next_check_at=%s: %s",
		app.ID,
		repo,
		branch,
		status.LastErrorCode,
		status.ConsecutiveFailures,
		nextCheckAt,
		status.LastErrorMessage,
	)
}

func (s *Service) recordGitHubSourceSyncSuccess(ctx context.Context, app model.App, now time.Time, commit string) bool {
	var preview *model.AppSourceTopologyPreview
	if app.Status.SourceSync != nil {
		preview = app.Status.SourceSync.Topology
	}
	return s.recordGitHubSourceSyncWithTopology(ctx, app, now, commit, preview)
}

func (s *Service) recordGitHubSourceSyncWithTopology(ctx context.Context, app model.App, now time.Time, commit string, preview *model.AppSourceTopologyPreview) bool {
	status := &model.AppSourceSyncStatus{Provider: model.AppSourceSyncProviderGitHub, Phase: model.AppSourceSyncPhaseOK, LastCheckedAt: &now, LastSuccessAt: &now, LastCheckedCommitSHA: commit}
	status.Topology = preview
	if preview != nil && (preview.Phase == "needs_confirmation" || preview.Phase == "retrying") {
		status.Phase = model.AppSourceSyncPhaseDegraded
		status.LastErrorCode = "github_topology_blocked"
		status.LastErrorMessage = preview.Message
		status.NeedsUserAction = preview.Phase == "needs_confirmation"
		status.LastErrorAt = &now
		if !status.NeedsUserAction {
			next := now.Add(gitHubSourceSyncRetryDelay(s.Config.GitHubSyncCheckRetryBaseDelay, s.Config.GitHubSyncCheckRetryMaxDelay, 1))
			status.NextCheckAt = &next
		}
	}
	recorded, err := s.Store.RecordAppSourceSyncCheck(ctx, app, status)
	if err != nil {
		if !errors.Is(err, store.ErrNotFound) && !errors.Is(err, context.Canceled) && s.Logger != nil {
			s.Logger.Printf("github sync check fact update failed for app=%s: %v", app.ID, err)
		}
		return false
	}
	if recorded && status.Phase == model.AppSourceSyncPhaseOK && app.Status.SourceSync != nil && app.Status.SourceSync.Phase != model.AppSourceSyncPhaseOK && app.Status.SourceSync.LastErrorCode != "builder_memory_not_increased" && s.Logger != nil {
		s.Logger.Printf("github sync source recovered for app=%s", app.ID)
	}
	return recorded
}

func gitHubSourceSyncRetryDelay(baseDelay, maxDelay time.Duration, consecutiveFailures int) time.Duration {
	if baseDelay <= 0 {
		baseDelay = 5 * time.Minute
	}
	if maxDelay <= 0 {
		maxDelay = 6 * time.Hour
	}
	if maxDelay < baseDelay {
		maxDelay = baseDelay
	}
	return githubsync.Backoff(baseDelay, maxDelay, consecutiveFailures)
}

func classifyGitHubSourceSyncError(err error) gitHubSourceSyncErrorClass {
	message := strings.ToLower(strings.TrimSpace(fmt.Sprint(err)))
	switch {
	case strings.Contains(message, "branch ") && strings.Contains(message, " was not found"):
		return gitHubSourceSyncErrorClass{Code: "branch_not_found", NeedsUserAction: true}
	case strings.Contains(message, "invalid github repository url"):
		return gitHubSourceSyncErrorClass{Code: "invalid_repo_url", NeedsUserAction: true}
	case strings.Contains(message, "could not read username") ||
		strings.Contains(message, "authentication failed") ||
		strings.Contains(message, "permission denied") ||
		strings.Contains(message, "support for password authentication was removed"):
		return gitHubSourceSyncErrorClass{Code: "auth_required", NeedsUserAction: true}
	case strings.Contains(message, "repository not found") ||
		strings.Contains(message, "not found"):
		return gitHubSourceSyncErrorClass{Code: "repo_not_found", NeedsUserAction: true}
	case strings.Contains(message, "rate limit"):
		return gitHubSourceSyncErrorClass{Code: "rate_limited"}
	case errors.Is(err, context.DeadlineExceeded) ||
		strings.Contains(message, "context deadline exceeded") ||
		strings.Contains(message, "operation timed out") ||
		strings.Contains(message, "i/o timeout"):
		return gitHubSourceSyncErrorClass{Code: "timeout"}
	case strings.Contains(message, "could not resolve host") ||
		strings.Contains(message, "connection refused") ||
		strings.Contains(message, "connection reset") ||
		strings.Contains(message, "temporary failure"):
		return gitHubSourceSyncErrorClass{Code: "network"}
	default:
		return gitHubSourceSyncErrorClass{Code: "unknown"}
	}
}

func sanitizeGitHubSourceSyncError(err error) string {
	message := strings.Join(strings.Fields(strings.TrimSpace(fmt.Sprint(err))), " ")
	if len(message) > 500 {
		return strings.TrimSpace(message[:500]) + "..."
	}
	return message
}
