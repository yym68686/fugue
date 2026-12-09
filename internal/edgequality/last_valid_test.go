package edgequality

import (
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestLastValidPolicyRetainsOldOrderWithoutHistoryAndWithoutRenewingTime(t *testing.T) {
	snapshot, binding := publishedOrderFixture(t)
	snapshot.Policy = DefaultLastValidPolicy()
	snapshot.HistoricalOrder = nil // Even the exact previous selection has no age cutoff in V8.
	original := *snapshot.PreviousSelection.QualityObservedAt
	snapshot.CapturedAt = original.Add(365 * 24 * time.Hour)
	for i := range snapshot.Candidates {
		snapshot.Candidates[i].ProofObservedAt = timePointer(snapshot.CapturedAt)
	}
	binding.ObservedAt = snapshot.CapturedAt
	for i := 0; i < 2; i++ {
		receipt, err := Capture(snapshot)
		testkit.Require(t, !(err != nil || receipt.Result.QualityState != "retained" || !receipt.Result.QualityObservedAt.Equal(original)), "age alone discarded or renewed last order", receipt.Result, err)
		selection, err := CompileSelection(receipt, binding, snapshot.CapturedAt)
		testkit.Require(t, !(err != nil || !reflect.DeepEqual(selection.OrderedEdgeIDs, []string{"edge-b", "edge-a"})), "last valid order was not publishable", selection, err)
		raw, _ := json.Marshal(receipt)
		var restarted Receipt
		testkit.Require(t, json.Unmarshal(raw, &restarted) == nil, "restart decode failed")
		if _, err := Replay(restarted); err != nil {
			t.Fatal("restart replay changed", err)
		}
		snapshot.PreviousSelection = selection
	}
	snapshot.Candidates[1].ServingBlockedReason = "dns_admission_suspended"
	receipt, err := Capture(snapshot)
	if err == nil {
		if selection, err := CompileSelection(receipt, binding, snapshot.CapturedAt); err == nil && selection.PrimaryEdgeID == "edge-b" {
			t.Fatal("old quality bypassed current suspension")
		}
	}
}

func TestLastValidComparisonRestoresWinnerAfterRecoveryWithoutFreshMeasurements(t *testing.T) {
	snapshot, binding := historicalFixture(t)
	snapshot.Policy = DefaultLastValidPolicy()
	for _, blocked := range []bool{true, false} {
		snapshot.Candidates[1].ServingBlockedReason = ""
		if blocked {
			snapshot.Candidates[1].ServingBlockedReason = "dns_admission_suspended"
		}
		receipt, err := Capture(snapshot)
		testkit.NoErr(t, err)
		selection, err := CompileSelection(receipt, binding, snapshot.CapturedAt)
		want := "edge-b"
		if blocked {
			want = "edge-a"
		}
		testkit.Require(t, !(err != nil || selection.PrimaryEdgeID != want || selection.History == nil || selection.QualityState != "retained"), "historical winner failed to rejoin or bypassed admission", selection, err)
	}
	// Missing/learning measurements do not beat complete original evidence.
	testkit.Require(t, snapshot.HistoricalEvidence != nil, "historical comparison erased")
	for _, wrong := range []string{"scope", "route", "path"} {
		copy := snapshot
		copy.Candidates = append([]Candidate(nil), snapshot.Candidates...)
		switch wrong {
		case "scope":
			copy.Scope = "other"
		case "route":
			copy.Candidates[1].RouteGeneration = "different"
		case "path":
			copy.PathPrefix = "/other/"
		}
		r, err := Capture(copy)
		testkit.Require(t, !(err == nil && r.Result.ProposedEdgeID == "edge-b" && r.Result.History != nil), "history crossed a current context boundary", wrong)
	}
}

func TestLastValidNewCompleteComparisonReplacesOldWinnerIncludingFailures(t *testing.T) {
	history, _ := historicalFixture(t)
	fresh := pairedAlgorithmFixture()
	fresh.Policy = DefaultLastValidPolicy()
	fresh.CurrentEdgeID = "edge-b"
	fresh.HistoricalEvidence = history.HistoricalEvidence
	shift := history.CapturedAt.Sub(fresh.CapturedAt)
	fresh.CapturedAt = history.CapturedAt
	fresh.Candidates = history.Candidates
	for i := range fresh.Observations {
		o := &fresh.Observations[i]
		o.ObservedAt = o.ObservedAt.Add(shift)
		if o.EdgeID == "edge-a" {
			o.EdgeID = "edge-b"
		} else {
			o.EdgeID = "edge-a"
		}
	}
	r := evaluateNetwork(fresh)
	testkit.Require(t, !(r.QualityState != "measured" || r.ProposedEdgeID != "edge-a" || r.History != nil || r.QualityObservedAt == nil || !r.QualityObservedAt.After(history.HistoricalEvidence.Selection.CapturedAt)), "old winner hid newer complete evidence or connection failures", r)
	p := DefaultLastValidPolicy()
	p.RetainOrderSeconds = 86400
	testkit.Require(t, model.ValidatePhysicalEdgeQualityPolicy(p) != nil, "V8 accepted an age-based expiry")
}

func TestLastValidOlderCompleteComparisonCannotReplaceNewerHistory(t *testing.T) {
	history, _ := historicalFixture(t)
	for _, version := range []string{LastValidPolicyVersion, PairedContinuityPolicyVersion} {
		t.Run(version, func(t *testing.T) {
			fresh := pairedAlgorithmFixture()
			fresh.Policy = DefaultLastValidPolicy()
			fresh.Policy.Version = version
			if version == PairedContinuityPolicyVersion {
				fresh.Policy.RetainOrderSeconds = 86400
			}
			fresh.CurrentEdgeID = "edge-b"
			fresh.HistoricalEvidence = history.HistoricalEvidence
			// The read is new, but its complete comparison predates the
			// retained result. Reading older samples must not roll quality back.
			at := history.HistoricalEvidence.Selection.CapturedAt.Add(10 * time.Second)
			shift := at.Sub(fresh.CapturedAt)
			fresh.CapturedAt = at
			fresh.Candidates = append([]Candidate(nil), history.Candidates...)
			for i := range fresh.Candidates {
				fresh.Candidates[i].ProofObservedAt = timePointer(at)
			}
			for i := range fresh.Observations {
				o := &fresh.Observations[i]
				o.ObservedAt = o.ObservedAt.Add(shift)
				if o.EdgeID == "edge-a" {
					o.EdgeID = "edge-b"
				} else {
					o.EdgeID = "edge-a"
				}
			}
			result := evaluateNetwork(fresh)
			if version == PairedContinuityPolicyVersion {
				testkit.Require(t, !(result.QualityState != "measured" || result.ProposedEdgeID != "edge-a"), "legacy replay semantics changed", result)
				return
			}
			testkit.Require(t, !(result.QualityState != "retained" || result.ProposedEdgeID != "edge-b" || result.History == nil ||
				!result.QualityObservedAt.Equal(history.HistoricalEvidence.Selection.CapturedAt)), "a new read of older samples displaced the latest valid comparison", result)
			// The exact previously published order also has an original clock;
			// it remains useful even when raw comparison history is unavailable.
			fresh.PreviousSelection = model.CloneDNSPhysicalSelection(history.HistoricalEvidence.Selection)
			fresh.HistoricalOrder = &PublishedOrderEvidence{SourceArtifactID: "verified-parent", InputDigest: history.HistoricalEvidence.InputDigest,
				EvidenceDigest: history.HistoricalEvidence.Receipt.Digest, Selection: fresh.PreviousSelection}
			fresh.HistoricalEvidence = nil
			result = evaluateNetwork(fresh)
			testkit.Require(t, !(result.QualityState != "retained" || result.ProposedEdgeID != "edge-b" || result.History == nil || result.History.EvidenceKind != "published_order" ||
				!result.QualityObservedAt.Equal(history.HistoricalEvidence.Selection.CapturedAt)), "older samples displaced a newer verified published order", result)
			fresh.HistoricalEvidence = history.HistoricalEvidence
			newest := at.Add(-time.Second)
			fresh.PreviousSelection.CapturedAt = at
			fresh.PreviousSelection.QualityObservedAt = &newest
			result = evaluateNetwork(fresh)
			testkit.Require(t, !(result.History == nil || result.History.EvidenceKind != "published_order" || !result.QualityObservedAt.Equal(newest)), "older raw comparison displaced a newer verified result without transcripts", result)
			fresh.Candidates[1].ServingBlockedReason = "dns_admission_suspended"
			result = evaluateNetwork(fresh)
			testkit.Require(t, !(result.History == nil || result.ProposedEdgeID != "edge-a" || result.History.EvidenceKind == "published_order"), "unusable newer order hid an eligible older fallback", result)
		})
	}
}
