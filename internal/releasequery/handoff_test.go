//go:build !windows

package releasequery

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"fugue/internal/releaseguardian"
)

func TestMissingHandoffCannotProveNoWrite(t *testing.T) {
	rev := strings.Repeat("a", 40)
	report := map[string]any{
		"schema":        "fugue.node-worker-handoff-evidence/v2",
		"source_commit": rev, "declaration_digest": "sha256:" + strings.Repeat("b", 64),
		"evidence_protocol": releaseguardian.NodeWorkerProbeIndependent,
		"guardian":          releaseguardian.NodeWorkerStatus{Phase: "not_found"},
	}
	marshal := func() []byte {
		raw, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	v, err := readHandoff(marshal(), rev)
	if err != nil || v.FirstUnmet != "claim" || v.Attempt.CommitState != "unknown" {
		t.Fatalf("absent checkpoint: %+v, %v", v, err)
	}
	if _, err := readHandoff(marshal(), strings.Repeat("c", 40)); err == nil {
		t.Fatal("different revision accepted")
	}
	report["submitted_journal_digest"] = "sha256:" + strings.Repeat("e", 64)
	if _, err := readHandoff(marshal(), rev); err == nil {
		t.Fatal("missing submitted journal was ignored")
	}
	delete(report, "guardian")
	if _, err := readHandoff(marshal(), rev); err == nil {
		t.Fatal("Actions job alone cannot attest to Guardian result")
	}
}

func TestHandoffSeparatesSelectionDrainAndTraffic(t *testing.T) {
	observed := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	result := &releaseguardian.NodeWorkerResult{Outcome: "verified", DrainStart: &observed, Witness: &releaseguardian.NodeWorkerWitness{ObservedAt: observed}}
	status := releaseguardian.NodeWorkerStatus{Phase: "claimed", Result: result}
	// Projection only. Real sealed status transitions are exercised with the Guardian store.
	view := func() Explanation {
		t.Helper()
		v, err := handoffProgress(status, "rev")
		if err != nil {
			t.Fatal(err)
		}
		return v
	}
	v := view()
	if v.Stages[2].State != "confirmed" || v.Stages[3].State != "waiting" || v.Stages[4].State != "unverified" {
		t.Fatalf("wrong pending evidence: %+v", v)
	}
	status.FrontDrain = &releaseguardian.NodeWorkerFrontDrain{ObservedAt: observed.Add(time.Hour)}
	v = view()
	if v.Stages[3].State != "confirmed" || v.Stages[4].State != "unverified" {
		t.Fatal("a measured drain cannot establish customer traffic")
	}
	status.FrontDrain = nil
	status.Result = &releaseguardian.NodeWorkerResult{Outcome: "expired_without_cutover"}
	v = view()
	if v.Attempt.ObservedAt != "" || v.Attempt.CommitState != "not_committed" || v.Stages[2].State != "blocked" {
		t.Fatal("expiry misreported as a new activation")
	}
}
