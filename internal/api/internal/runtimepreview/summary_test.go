package runtimepreview

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestSummarizePreservesEvidenceAndConfigurationWhileBoundingExport(t *testing.T) {
	now := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	raw := json.RawMessage(`{"captured":"` + strings.Repeat("x", 4<<20) + `"}`)
	original := platformconfig.RuntimeSnapshot{
		CapturedAt: &now,
		Facts:      map[string]any{"offline_recovery": map[string]any{"captured_at": now, "admitted": false}, "release_readiness": "unavailable"},
	}
	for i := 0; i < 36; i++ {
		original.DNSSelections = append(original.DNSSelections, platformconfig.DNSSelectionObservation{
			NodeID: "dns-a", Hostname: "app.example.test", Type: "A", ObservedAt: now, PhysicalEvidence: raw,
			PhysicalSelection: &model.DNSPhysicalSelection{}, Candidates: []platformconfig.DNSSelectionCandidate{{EdgeGroupID: "group-a"}},
		})
	}
	wantDigest, err := platformconfig.RuntimeSnapshotDigest(original)
	testkit.NoErr(t, err)
	result, summary, err := Summarize(original)
	testkit.NoErr(t, err)
	testkit.Require(t, !(summary.Schema != runtimePreviewSummarySchema || summary.FullSnapshotDigest != wantDigest || summary.OmittedPhysicalEvidenceCount != 36 || summary.OmittedPhysicalEvidenceBytes != 36*int64(len(raw)) || summary.OmittedPhysicalEvidenceBytes < 128<<20), "incorrect omission accounting", summary)
	encoded, err := json.Marshal(result)
	testkit.Require(t, !(err != nil || len(encoded) > 32<<10), "raw evidence expanded summary response", len(encoded), err)
	testkit.Require(t, !(!reflect.DeepEqual(original.Facts, result.Facts) || !reflect.DeepEqual(original.CapturedAt, result.CapturedAt)), "summary changed capture time or authorization facts")
	for i, fact := range original.DNSSelections {
		restored := result.DNSSelections[i]
		testkit.Require(t, !(len(fact.PhysicalEvidence) != len(raw) || restored.PhysicalEvidence != nil), "response mutation reached shared evidence")
		restored.PhysicalEvidence = raw
		testkit.Require(t, reflect.DeepEqual(restored, fact), "summary changed a selection, candidate or observation time")
	}
	digest, err := platformconfig.RuntimeSnapshotDigest(original)
	testkit.Require(t, !(err != nil || digest != wantDigest), "summary rewrote immutable capture", err)
}

func TestSummarizeCannotHideInvalidEvidence(t *testing.T) {
	const invalid = `{"broken":`
	original := platformconfig.RuntimeSnapshot{DNSSelections: []platformconfig.DNSSelectionObservation{{PhysicalEvidence: json.RawMessage(invalid)}}}
	if _, _, err := Summarize(original); err == nil {
		t.Fatal("invalid replay evidence hidden")
	}
	if got := string(original.DNSSelections[0].PhysicalEvidence); got != invalid {
		t.Fatal("failed digest mutated evidence", got)
	}
}
