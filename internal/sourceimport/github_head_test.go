package sourceimport

import (
	"context"
	"errors"
	"testing"

	"fugue/internal/testkit"
)

func TestParseGitRemoteHeadOutput(t *testing.T) {
	t.Parallel()
	branch, commitSHA := testkit.Must2(parseGitRemoteHeadOutput("ref: refs/heads/main HEAD\nabcdef1234567890\tHEAD\n"))(t)
	testkit.Requiref(t, branch == "main", "expected branch main, got %q", branch)
	testkit.Requiref(t, commitSHA == "abcdef1234567890", "expected commit abcdef1234567890, got %q", commitSHA)
}

func TestParseGitRemoteBranchOutput(t *testing.T) {
	t.Parallel()
	commitSHA := testkit.Must(parseGitRemoteBranchOutput("abcdef1234567890\trefs/heads/release\n", "release"))(t)
	testkit.Requiref(t, commitSHA == "abcdef1234567890", "expected commit abcdef1234567890, got %q", commitSHA)
}

func TestParseGitRemoteBranchOutputRejectsMissingBranch(t *testing.T) {
	t.Parallel()
	testkit.WantErr(t, testkit.Err(parseGitRemoteBranchOutput("abcdef1234567890\trefs/heads/main\n", "release")), "expected missing branch to return an error")
}

func TestClassifyGitHubHeadCommandErrorFromProviderEvidence(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name            string
		err             error
		output          string
		wantCode        string
		needsUserAction bool
	}{
		{name: "authentication", output: "fatal: Authentication failed", wantCode: "auth_required", needsUserAction: true},
		{name: "missing repository", output: "remote: Repository not found.", wantCode: "repo_not_found", needsUserAction: true},
		{name: "rate limit", output: "API rate limit exceeded", wantCode: "rate_limited"},
		{name: "network", output: "Could not resolve host: github.com", wantCode: "network"},
		{name: "timeout identity", err: context.DeadlineExceeded, wantCode: "timeout"},
		{name: "unknown", err: errors.New("exit status 128"), output: "fatal: command failed", wantCode: "unknown"},
	} {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()
			code, needsUserAction := classifyGitHubHeadCommandError(test.err, test.output)
			if code != test.wantCode || needsUserAction != test.needsUserAction {
				t.Fatalf("classification = %q user_action=%t, want %q user_action=%t", code, needsUserAction, test.wantCode, test.needsUserAction)
			}
		})
	}
}
