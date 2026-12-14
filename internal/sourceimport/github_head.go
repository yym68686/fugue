package sourceimport

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
)

type GitHubHeadError struct {
	Code            string
	NeedsUserAction bool
	cause           error
}

func (e *GitHubHeadError) Error() string {
	if e == nil || e.cause == nil {
		return "GitHub source check failed"
	}
	return e.cause.Error()
}

func (e *GitHubHeadError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

func NewGitHubHeadError(code string, needsUserAction bool, cause error) error {
	return &GitHubHeadError{Code: strings.TrimSpace(code), NeedsUserAction: needsUserAction, cause: cause}
}

func LatestGitHubCommit(ctx context.Context, repoURL, repoAuthToken, branch string) (string, string, error) {
	if _, _, err := parseGitHubRepoURL(repoURL); err != nil {
		return "", "", NewGitHubHeadError("invalid_repo_url", true, err)
	}

	branch = strings.TrimSpace(branch)
	if branch == "" {
		output, err := runCombinedOutputWithEnv(
			ctx,
			"",
			gitCommandEnv(),
			"git",
			gitCommandArgsWithGitHubAuth(repoAuthToken, "ls-remote", "--symref", strings.TrimSpace(repoURL), "HEAD")...,
		)
		if err != nil {
			return "", "", newGitHubHeadCommandError(ctx, "git ls-remote HEAD", err, output)
		}
		resolvedBranch, commitSHA, err := parseGitRemoteHeadOutput(string(output))
		if err != nil {
			return "", "", NewGitHubHeadError("unknown", false, err)
		}
		return commitSHA, resolvedBranch, nil
	}

	output, err := runCombinedOutputWithEnv(
		ctx,
		"",
		gitCommandEnv(),
		"git",
		gitCommandArgsWithGitHubAuth(repoAuthToken, "ls-remote", "--heads", strings.TrimSpace(repoURL), "refs/heads/"+branch)...,
	)
	if err != nil {
		return "", "", newGitHubHeadCommandError(ctx, "git ls-remote branch", err, output)
	}
	commitSHA, err := parseGitRemoteBranchOutput(string(output), branch)
	if err != nil {
		return "", "", err
	}
	return commitSHA, branch, nil
}

func newGitHubHeadCommandError(ctx context.Context, command string, err error, output []byte) error {
	if ctx.Err() != nil {
		return fmt.Errorf("%s: %w", command, ctx.Err())
	}
	detail := strings.TrimSpace(string(output))
	wrapped := fmt.Errorf("%s: %w", command, err)
	if detail != "" {
		wrapped = fmt.Errorf("%w: %s", wrapped, detail)
	}
	code, needsUserAction := classifyGitHubHeadCommandError(err, detail)
	return NewGitHubHeadError(code, needsUserAction, wrapped)
}

func classifyGitHubHeadCommandError(err error, output string) (string, bool) {
	if errors.Is(err, context.DeadlineExceeded) {
		return "timeout", false
	}
	var networkError net.Error
	if errors.As(err, &networkError) && networkError.Timeout() {
		return "timeout", false
	}
	message := strings.ToLower(output)
	switch {
	case strings.Contains(message, "could not read username"),
		strings.Contains(message, "authentication failed"),
		strings.Contains(message, "permission denied"),
		strings.Contains(message, "support for password authentication was removed"):
		return "auth_required", true
	case strings.Contains(message, "repository not found"):
		return "repo_not_found", true
	case strings.Contains(message, "rate limit"):
		return "rate_limited", false
	case strings.Contains(message, "context deadline exceeded"),
		strings.Contains(message, "operation timed out"),
		strings.Contains(message, "i/o timeout"):
		return "timeout", false
	case strings.Contains(message, "could not resolve host"),
		strings.Contains(message, "connection refused"),
		strings.Contains(message, "connection reset"),
		strings.Contains(message, "temporary failure"):
		return "network", false
	default:
		return "unknown", false
	}
}

func parseGitRemoteHeadOutput(raw string) (string, string, error) {
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	var branch string
	var commitSHA string
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "ref:") {
			fields := strings.Fields(line)
			if len(fields) >= 3 && strings.TrimSpace(fields[2]) == "HEAD" {
				branch = strings.TrimPrefix(strings.TrimSpace(fields[1]), "refs/heads/")
			}
			continue
		}
		fields := strings.Fields(line)
		if len(fields) >= 2 && strings.TrimSpace(fields[1]) == "HEAD" {
			commitSHA = strings.TrimSpace(fields[0])
		}
	}
	if branch == "" || commitSHA == "" {
		return "", "", fmt.Errorf("parse git ls-remote HEAD output")
	}
	return branch, commitSHA, nil
}

func parseGitRemoteBranchOutput(raw, branch string) (string, error) {
	ref := "refs/heads/" + strings.TrimSpace(branch)
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	for _, line := range lines {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) < 2 {
			continue
		}
		if strings.TrimSpace(fields[1]) != ref {
			continue
		}
		commitSHA := strings.TrimSpace(fields[0])
		if commitSHA == "" {
			break
		}
		return commitSHA, nil
	}
	return "", NewGitHubHeadError("branch_not_found", true, fmt.Errorf("branch %q was not found", strings.TrimSpace(branch)))
}
