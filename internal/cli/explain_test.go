package cli

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"fugue/internal/releasequery"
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
		{[]string{"--run", "73", "--guardian-namespace", "ns"}, "requires node-worker-handoff"},
		{[]string{"worker", "--run", "73", "--guardian-namespace", "ns"}, "requires node-worker-handoff"},
		{[]string{"edge-fleet", "--generation", "5", "--guardian-namespace", "ns"}, "one exact --run attempt"},
		{[]string{"edge-fleet", "--run", "73", "--history", "--guardian-namespace", "ns"}, "cannot be combined with --history"},
		{[]string{"node-worker-handoff", "--run", "73", "--guardian-namespace="}, "requires node-worker-handoff"},
		{[]string{"edge-fleet", "--run", "73", "--attempt", "0"}, "--attempt must be positive"},
		{[]string{"edge-fleet", "--generation", "-1"}, "--generation must be positive"},
		{[]string{"worker", "--run", "73", "--node", "node"}, "require edge-fleet"},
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

func TestExplainRunWithoutComponentKeepsWorkflowFailuresSeparate(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("REV", strings.Repeat("a", 40))
	stub := `#!/bin/sh
set -eu
case "$2" in
view)
printf '{"headSha":"%s","attempt":3,"status":"completed","conclusion":"failure","jobs":[{"name":"independent","conclusion":"failure","steps":[{"name":"build token=private-value","conclusion":"failure"}]}]}' "$REV" ;;
download)
test "$5" = fugue-production-operations-72-3 || exit 1
printf '{"schema":"fugue.release-operations/v1","headSha":"%s","operations":["dns_transport","node-worker-handoff"]}' "$REV" >"$7/fugue-production-operations.json" ;;
*) exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(stub), 0700); err != nil {
		t.Fatal(err)
	}
	out, _ := mustRunCLI(t, "explain", "--repo", "example/release", "--run", "72")
	testkit.ContainsAll(t, out, "attempt=3", "conclusion=failure", "workflowFailure=independent", "step=build token=[redacted]", "plannedOperation=dns_transport", "unverified=node-worker-handoff evidence unavailable")
	testkit.NotContainsAny(t, out, "private-value", "commitState=committed")
}

func TestExplainFleetUsesFinishEvidenceAndRedactsFailure(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("REV", strings.Repeat("a", 40))
	t.Setenv("DIGEST", "sha256:"+strings.Repeat("b", 64))
	stub := `#!/bin/sh
set -eu
case "$2" in
view)
printf '{"headSha":"%s","attempt":2,"status":"completed","conclusion":"failure","jobs":[{"name":"edge_fleet","conclusion":"success"},{"name":"edge_fleet_finish","conclusion":"failure"}]}' "$REV" ;;
download)
test "$5" = edge-fleet-finish-98-2 || exit 1
mkdir -p "$7"
printf '{"schema":"fugue.edge-fleet-status/v1","commit":"%s","generation":1,"engineDigest":"%s","policyDigest":"%s","attempts":{},"nodes":{"uid":{"nodeUID":"uid","node":"edge-a","group":"west","reason":"observation_failed","next":"check_evidence","changedAt":"2026-01-02T00:00:00Z","detail":"endpoint token=private-value"},
"uid2":{"nodeUID":"uid2","node":"edge-b","group":"west","reason":"worker_retained","next":"wait_for_guardian_archive","changedAt":"2026-01-02T00:00:00Z","activation":5,
"guard":{"generation":5,"journal":"%s","since":"2026-01-01T22:00:00Z","remaining":0}}}}' "$REV" "$DIGEST" "$DIGEST" "$DIGEST" >"$7/observations.json" ;;
*) exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(stub), 0700); err != nil {
		t.Fatal(err)
	}
	out, _ := mustRunCLI(t, "explain", "--run", "98")
	testkit.ContainsAll(t, out, "node=edge-a", "reason=observation_failed", "next=check_evidence", "detail=endpoint token=[redacted]", "publicProbe=unverified",
		"node=edge-b", "drainCounters=unverified", "next=wait_for_guardian_archive")
	testkit.NotContainsAny(t, out, "private-value", "remainingConnections=", "forcedConnections=", "frontDrainCompleted=")
	out, _ = mustRunCLI(t, "explain", "--run", "98", "--json")
	var overview releasequery.Overview
	if json.Unmarshal([]byte(out), &overview) != nil || overview.Fleet == nil || len(overview.Fleet.Nodes) != 2 || strings.Contains(out, "private-value") {
		t.Fatalf("unexpected report %s", out)
	}
}

func TestExplainSupersededPlanHasNoNodeObservation(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("REV", strings.Repeat("a", 40))
	stub := `#!/bin/sh
set -eu
case "$2" in
view)
printf '{"headSha":"%s","attempt":2,"status":"completed","conclusion":"success","jobs":[{"name":"edge_fleet","conclusion":"success"}]}' "$REV" ;;
download)
test "$5" = edge-fleet-result-58-2 || exit 1
mkdir -p "$7"
printf '{"schema":"fugue.edge-fleet-superseded/v1","commit":"%s","changedInputs":["scripts/policy.py"],"writes":0,"next":"ignore this untrusted hint"}' "$REV" >"$7/superseded.json" ;;
*) exit 1 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(stub), 0700); err != nil {
		t.Fatal(err)
	}
	out, _ := mustRunCLI(t, "explain", "edge-fleet", "--run", "58")
	testkit.ContainsAll(t, out, "fleetSource=superseded", "supersededStep=plan", "stepWrites=0", "next=check_current_main", "changedInput=scripts/policy.py")
	testkit.NotContainsAny(t, out, "unverified=", "policyGeneration=", "engineRevision=", "node=", "untrusted hint")
	out, _ = mustRunCLI(t, "explain", "--run", "58", "--json")
	var overview releasequery.Overview
	if err := json.Unmarshal([]byte(out), &overview); err != nil {
		t.Fatal(err)
	}
	if overview.Fleet == nil || overview.Fleet.Superseded == nil || overview.Fleet.Superseded.Next != "check_current_main" {
		t.Fatalf("run overview lost the next action for a superseded plan: %s", out)
	}
	testkit.NotContainsAny(t, out, "generation", "engineRevision", "untrusted hint")
}
