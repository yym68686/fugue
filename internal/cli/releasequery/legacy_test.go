//go:build !windows

package releasequery

import (
	"encoding/json"
	"fugue/internal/declarativerelease"
	"strings"
	"testing"
	"time"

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

func TestGuardianMonitorWithoutTransientReceipt(t *testing.T) {
	rev := strings.Repeat("a", 40)
	digest := "sha256:" + strings.Repeat("b", 64)
	k := releaseguardian.Key{Component: "api", Group: "global"}
	var b releaseguardian.ExecutionBundle
	b.Plan.HeadSHA = rev
	b.Prepared.ConfigSHA = rev
	b.Prepared.PlanDigest = digest
	b.Release.ComponentID = k.Component
	b.Release.IntentGeneration = 1
	b.Release.Delivery = &declarativerelease.Delivery{Group: k.Group}
	b.Artifact.TopDigest = digest
	record, err := b.ReleaseRecord(k, digest)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Now().UTC().Format(time.RFC3339Nano)
	healthy := releaseguardian.LayerHealth{State: releaseguardian.HealthHealthy, ObservedAt: at}
	status, err := (releaseguardian.ReleaseStatus{Component: k.Component, Group: k.Group, State: releaseguardian.StateStable, ObservedAt: at,
		TargetRecordDigest: record.RecordDigest, CurrentRecordDigest: record.RecordDigest, LastSuccessfulLKG: record.RecordDigest,
		Health: releaseguardian.HealthSnapshot{Local: healthy, Dependency: healthy, Route: healthy}}).Seal()
	if err != nil {
		t.Fatal(err)
	}
	attempt := Attempt{Component: k.Component, Group: k.Group, Revision: rev, Generation: 2, IntentGeneration: 1, RecordDigest: record.RecordDigest, PlanDigest: digest, ObservedAt: at, CommitState: "committed", Outcome: "stable"}
	for _, tc := range []struct {
		name   string
		change func(*Explanation)
		want   bool
	}{
		{"verified stable record", func(*Explanation) {}, true},
		{"prior revision", func(v *Explanation) { v.Monitor["configSha"] = strings.Repeat("b", 40) }, false},
		{"different record", func(v *Explanation) { v.Attempt.RecordDigest = digest }, false},
		{"changed health", func(v *Explanation) { v.Status["health"] = nil }, false},
		{"different plan", func(v *Explanation) { v.Attempt.PlanDigest = "other" }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw, err := json.Marshal(releaseguardian.Explanation{Monitor: &record, Status: &status})
			if err != nil {
				t.Fatal(err)
			}
			var v Explanation
			if err = json.Unmarshal(raw, &v); err != nil {
				t.Fatal(err)
			}
			v.Attempt = attempt
			tc.change(&v)
			if v.matchesGuardian(b) != tc.want {
				t.Fatalf("unexpected result for %s", tc.name)
			}
		})
	}
}
