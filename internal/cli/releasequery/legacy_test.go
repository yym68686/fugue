//go:build !windows

package releasequery

import (
	"strings"
	"testing"

	"fugue/internal/releaseguardian"
)

func TestLegacyEvidenceRequiresOneExactPrecommitRejection(t *testing.T) {
	digest := "sha256:" + strings.Repeat("f", 64)
	line := "job declarative-release: Guardian release restored its LKG; candidate " + digest + " failed (" + digest + "): forward-apply-rejected-before-commit: " + releaseguardian.ErrNodeWorkerGroupMode.Error() + "\n"
	view := Explanation{Attempt: Attempt{Outcome: "unknown", CommitState: "unknown"}}
	for _, raw := range []string{"", line + line, strings.Replace(line, digest, "sha256:"+strings.Repeat("c", 64), 1), strings.Replace(line, "forward-apply-rejected-before-commit", "timeout", 1)} {
		if got := legacyFailure(view, digest, []byte(raw)); got.Attempt.CommitState != "unknown" {
			t.Fatal(got)
		}
	}
	if got := legacyFailure(view, digest, []byte(line)); got.Attempt.CommitState != "not_committed" || !strings.Contains(got.Attempt.Next, "node-scoped") {
		t.Fatal(got)
	}
}
