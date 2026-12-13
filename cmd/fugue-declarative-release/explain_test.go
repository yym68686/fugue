package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"fugue/internal/declarativerelease"
	"fugue/internal/releaseguardian"
)

func TestOnlyMatchingRecoveryRequiredCanStartReadOnlyReconciliation(t *testing.T) {
	old, next := "sha256:"+strings.Repeat("a", 64), "sha256:"+strings.Repeat("b", 64)
	b := releaseguardian.ExecutionBundle{Release: declarativerelease.PlanRelease{
		ComponentID: "worker", Delivery: &declarativerelease.Delivery{Writer: "guardian", Group: "group"},
		Transition: &declarativerelease.Transition{Type: "edge-group-ab", EdgeGroupAB: &declarativerelease.EdgeGroupABTransition{}},
	}}
	b.Prepared.PlanDigest = old
	d := releaseguardian.DesiredRelease{APIVersion: releaseguardian.APIVersion, Kind: releaseguardian.DesiredReleaseKind, Component: "worker", Group: "group", Generation: 2, RecordDigest: next}
	now := time.Now().UTC().Format(time.RFC3339Nano)
	h := releaseguardian.LayerHealth{State: releaseguardian.HealthHealthy, ObservedAt: now}
	base := releaseguardian.ReleaseStatus{Component: d.Component, Group: d.Group, State: releaseguardian.StateRecoveryRequired,
		ObservedAt: now, CurrentRecordDigest: old, LastSuccessfulLKG: old, TargetRecordDigest: next, Health: releaseguardian.HealthSnapshot{Local: h, Dependency: h, Route: h}}
	for _, scenario := range []string{"exact", "restored", "pending", "drain", "other-plan", "other-component", "rollback", "stable", "unproven-stable", "invalid"} {
		t.Run(scenario, func(t *testing.T) {
			s := base
			wantOutcome, wantCommit := "", "unknown"
			switch scenario {
			case "restored":
				s.TargetRecordDigest = old
				s.State = releaseguardian.StateStable
			case "pending":
				s.State = releaseguardian.StateRolloutPending
			case "drain", "other-plan":
				s.State = releaseguardian.StateRolloutPending
				s.RolloutReceiptDigest = next
				s.WorkerDrainPlanDigest = old
				wantOutcome, wantCommit = "draining", "not_committed"
				if scenario == "other-plan" {
					s.WorkerDrainPlanDigest = next
					wantOutcome, wantCommit = "unknown", "unknown"
				}
			case "other-component":
				s.Component = "other"
			case "rollback":
				s.RollbackReceiptDigest = old
			case "stable", "unproven-stable":
				s.State = releaseguardian.StateStable
				s.CurrentRecordDigest = next
				if scenario == "stable" {
					s.LastSuccessfulLKG = next
					wantOutcome, wantCommit = "stable", "committed"
				} else {
					wantOutcome = "unknown"
				}
			}
			sealed, err := s.Seal()
			if err != nil {
				t.Fatal(err)
			}
			if scenario == "invalid" {
				sealed.Reason = "unsealed"
			}
			if canCheckCommittedEdge(b, d, sealed) != (scenario == "exact") {
				t.Fatal("wrong reconciliation gate")
			}
			a := releaseguardian.DescribeAttempt(b, d, sealed, nil)
			if a.Outcome == "unknown" && (a.Reason == "" || a.Next == "") {
				t.Fatalf("unexplained result: %+v", a)
			}
			if a.CommitState != wantCommit || wantOutcome != "" && a.Outcome != wantOutcome {
				t.Fatalf("unexpected outcome: %+v", a)
			}
		})
	}
}

func TestLegacyEvidenceRequiresOneExactPrecommitRejection(t *testing.T) {
	digest := "sha256:" + strings.Repeat("f", 64)
	line := "job declarative-release: Guardian release restored its LKG; candidate " + digest + " failed (" + digest + "): forward-apply-rejected-before-commit: " + releaseguardian.ErrNodeWorkerGroupMode.Error() + "\n"
	view := releaseguardian.Explanation{Attempt: releaseguardian.Attempt{Outcome: "unknown", CommitState: "unknown"}}
	for _, raw := range []string{"", line + line, strings.Replace(line, digest, "sha256:"+strings.Repeat("c", 64), 1), strings.Replace(line, "forward-apply-rejected-before-commit", "timeout", 1)} {
		if got := legacyFailure(view, digest, []byte(raw)); got.Attempt.CommitState != "unknown" {
			t.Fatal(got)
		}
	}
	if got := legacyFailure(view, digest, []byte(line)); got.Attempt.CommitState != "not_committed" || !strings.Contains(got.Attempt.Next, "node-scoped") {
		t.Fatal(got)
	}
}

func TestExplainRunSelectsExactAttemptAndNeverPromotesPreflight(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("REV", strings.Repeat("c", 40))
	t.Setenv("FUGUE_REGISTRY_PASSWORD", "fixture-private-value")
	stub := `#!/bin/sh
set -eu
case "$2" in
  view) printf '{"headSha":"%s","attempt":2}' "$REV" ;;
  download) test "$5" = fugue-preflight-73-2 || exit 1
    cp "$INPUT" "$7/fugue-worker-preflight-report.json" ;;
  *) exit 2 ;;
esac
`
	if err := os.WriteFile(filepath.Join(dir, "gh"), []byte(stub), 0700); err != nil {
		t.Fatal(err)
	}
	for _, scenario := range []string{"passed", "blocked", "other"} {
		t.Run(scenario, func(t *testing.T) {
			file := filepath.Join(t.TempDir(), "report")
			t.Setenv("INPUT", file)
			a := releaseguardian.PreflightAttempt(os.Getenv("REV"), declarativerelease.PlanRelease{ComponentID: "worker"}, nil)
			if scenario == "blocked" {
				a.Outcome = "preflight_blocked"
				a.Reason = "missing " + os.Getenv("FUGUE_REGISTRY_PASSWORD")
			}
			if scenario == "other" {
				a.Revision = strings.Repeat("b", 40)
			}
			if err := writeReport(file, releaseguardian.Explanation{Attempt: a}); err != nil {
				t.Fatal(err)
			}
			var out bytes.Buffer
			err := runExplain(context.Background(), []string{"explain", "worker", "--run", "73"}, &out)
			if scenario == "other" {
				if err == nil {
					t.Fatal("accepted wrong revision")
				}
				return
			}
			var got releaseguardian.Explanation
			if err != nil || json.Unmarshal(out.Bytes(), &got) != nil || strings.Contains(out.String(), os.Getenv("FUGUE_REGISTRY_PASSWORD")) {
				t.Fatalf("invalid explanation: %v", err)
			}
			if (got.Attempt.CommitState == "not_committed") != (scenario == "blocked") || got.Attempt.Outcome != a.Outcome {
				t.Fatal(got)
			}
		})
	}
}
