package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/cli/releasequery"
	"fugue/internal/testkit"
)

func TestExplainReleaseOutsideCheckout(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("FUGUE_INSTALL_REPO", "example/releases")
	t.Setenv("GH_REPO", "example/unrelated")
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("REV", strings.Repeat("a", 40))
	stub := `#!/bin/sh
set -eu
test "$1" = run
test "$3" = 73
case "$2" in
 view)
  test "$6" = --repo && test "$7" = example/releases || exit 1
  printf '{"headSha":"%s","attempt":2}' "$REV" ;;
 download)
  test "$8" = --repo && test "$9" = example/releases || exit 1
  test "$5" = fugue-worker-terminal-73-2 || exit 1
  printf '{"attempt":{"component":"worker","revision":"%s","outcome":"rejected","commitState":"not_committed","intentGeneration":7,"reason":"blocked token=private-value","next":"fix input"},"guardianStatus":{"state":"stable"},"observedRevision":"%s"}' "$REV" "$PREV" > "$7/fugue-worker-terminal-report.json" ;;
 *) exit 1 ;;
esac
`
	t.Setenv("PREV", strings.Repeat("b", 40))
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(stub), 0700); err != nil {
		t.Fatal(err)
	}
	out, _ := mustRunCLI(t, "explain", "worker", "--run", "73")
	testkit.ContainsAll(t, out, "outcome=rejected", "commitState=not_committed", "reason=blocked token=[redacted]", "next=fix input", "guardianStatus.state=stable", "observedRevision="+os.Getenv("PREV"))
	testkit.NotContainsAny(t, out, "private-value")
	out, _ = mustRunCLI(t, "explain", "worker", "--run", "73", "--json")
	var view releasequery.Explanation
	if json.Unmarshal([]byte(out), &view) != nil || view.Attempt.IntentGeneration != 7 || view.Attempt.Revision != os.Getenv("REV") || view.Attempt.CommitState != "not_committed" || strings.Contains(out, "private-value") {
		t.Fatalf("unexpected JSON %s", out)
	}
}

func TestExplainRequiresExactRunAndComponent(t *testing.T) {
	t.Setenv("PATH", t.TempDir())
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"worker"}, "required flag"},
		{[]string{"worker", "--run", "0"}, "numeric Actions run ID"},
		{[]string{"worker", "--run", "73/job/4"}, "numeric Actions run ID"},
		{[]string{"../worker", "--run", "73"}, "component identity"},
		{[]string{"worker", "--run", "73", "--save-token"}, "--save-token"},
		{[]string{"worker", "--run", "73"}, "GitHub CLI (gh)"},
	} {
		var out, stderr bytes.Buffer
		err := runWithStreams(append([]string{"explain"}, tc.args...), &out, &stderr)
		if err == nil || !strings.Contains(err.Error(), tc.want) || out.Len() != 0 {
			t.Errorf("%q: %v, stdout %q", tc.args, err, out.String())
		}
	}
}
