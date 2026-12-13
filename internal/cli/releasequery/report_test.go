package releasequery

import (
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/declarativerelease"
)

func TestReportRequiresMatchingAttempt(t *testing.T) {
	rev := strings.Repeat("a", 40)
	valid := Attempt{Component: "worker", Revision: rev, Outcome: "stable", CommitState: "committed"}
	for _, tc := range []struct {
		name   string
		phase  string
		change func(*Explanation)
		want   string
	}{
		{"matching", "terminal", func(*Explanation) {}, "committed"},
		{"wrong component", "terminal", func(v *Explanation) { v.Attempt.Component = "different" }, ""},
		{"wrong revision", "terminal", func(v *Explanation) { v.Attempt.Revision = strings.Repeat("b", 40) }, ""},
		{"wrong plan", "terminal", func(v *Explanation) { first := valid; first.PlanDigest = "other"; v.InitialAttempt = &first }, ""},
		{"missing state", "terminal", func(v *Explanation) { v.Attempt.CommitState = "" }, ""},
		{"passing preflight", "preflight", func(v *Explanation) { v.Attempt.Outcome = "preflight_passed" }, "unknown"},
		{"blocked preflight", "preflight", func(v *Explanation) { v.Attempt.Outcome = "preflight_blocked"; v.Attempt.CommitState = "not_committed" }, "not_committed"},
		{"preflight cannot commit", "preflight", func(*Explanation) {}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := Explanation{Attempt: valid}
			tc.change(&v)
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			got, err := decodeReport(raw, "worker", rev, tc.phase)
			if tc.want == "" {
				if err == nil {
					t.Fatal("accepted mismatched evidence")
				}
				return
			}
			if err != nil || got.Attempt.CommitState != tc.want {
				t.Fatalf("%+v, %v", got, err)
			}
		})
	}
}

func TestDirectCommitState(t *testing.T) {
	for status, want := range map[string]string{"verified": "committed", "failed-no-write": "not_committed", "compensated": "unknown", "recovery-required": "unknown"} {
		if got := direct(declarativerelease.ExecutionResult{Status: status}); got.Attempt.CommitState != want {
			t.Fatalf("%s: %+v", status, got)
		}
	}
}
