package sourceimport

import "testing"
import "fugue/internal/testkit"

func TestParseGitRemoteHeadOutput(t *testing.T) {
	t.Parallel()

	branch, commitSHA, err := parseGitRemoteHeadOutput("ref: refs/heads/main HEAD\nabcdef1234567890\tHEAD\n")
	mustNoErr(t, err)
	testkit.Requiref(t, branch == "main", "expected branch main, got %q", branch)
	testkit.Requiref(t, commitSHA == "abcdef1234567890", "expected commit abcdef1234567890, got %q", commitSHA)
}

func TestParseGitRemoteBranchOutput(t *testing.T) {
	t.Parallel()

	commitSHA, err := parseGitRemoteBranchOutput("abcdef1234567890\trefs/heads/release\n", "release")
	mustNoErr(t, err)
	testkit.Requiref(t, commitSHA == "abcdef1234567890", "expected commit abcdef1234567890, got %q", commitSHA)
}

func TestParseGitRemoteBranchOutputRejectsMissingBranch(t *testing.T) {
	t.Parallel()

	if _, err := parseGitRemoteBranchOutput("abcdef1234567890\trefs/heads/main\n", "release"); err == nil {
		t.Fatal("expected missing branch to return an error")
	}
}
