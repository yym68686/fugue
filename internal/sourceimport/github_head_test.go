package sourceimport

import "testing"
import "fugue/internal/testkit"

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
