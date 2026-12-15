package releasequery

import "testing"

func TestComponentEvidenceAfterCommit(t *testing.T) {
	for component, want := range map[string]string{"api": "consumer_selection", "controller": "execution_progress", "storage-audit-worker": "execution_progress", "runtime-agent-canary": "agent_heartbeat", "release-guardian": "reconciliation", "schema": "schema_adoption", "edge-client-dns-test": "consumer_selection"} {
		v := Explanation{Attempt: Attempt{Component: component, Revision: "rev", PlanDigest: "plan", Receipt: "receipt", Outcome: "verified", CommitState: "committed"}, ObservedRevision: "rev"}
		v.describeStages("build")
		if v.LastConfirmed != "rollout" || v.FirstUnmet != want || v.Attempt.Next == "" || v.Category != "insufficient_evidence" {
			t.Errorf("%s evidence: %+v", component, v)
		}
	}
}
