package runtimepreview

import (
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/model"
	"fugue/internal/platformconfig"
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
	if err != nil {
		t.Fatal(err)
	}
	result, summary, err := Summarize(original)
	if err != nil {
		t.Fatal(err)
	}
	if summary.Schema != runtimePreviewSummarySchema || summary.FullSnapshotDigest != wantDigest || summary.OmittedPhysicalEvidenceCount != 36 || summary.OmittedPhysicalEvidenceBytes != 36*int64(len(raw)) || summary.OmittedPhysicalEvidenceBytes < 128<<20 {
		t.Fatal("incorrect omission accounting", summary)
	}
	encoded, err := json.Marshal(result)
	if err != nil || len(encoded) > 32<<10 {
		t.Fatal("raw evidence expanded summary response", len(encoded), err)
	}
	if !reflect.DeepEqual(original.Facts, result.Facts) || !reflect.DeepEqual(original.CapturedAt, result.CapturedAt) {
		t.Fatal("summary changed capture time or authorization facts")
	}
	for i, fact := range original.DNSSelections {
		restored := result.DNSSelections[i]
		if len(fact.PhysicalEvidence) != len(raw) || restored.PhysicalEvidence != nil {
			t.Fatal("response mutation reached shared evidence")
		}
		restored.PhysicalEvidence = raw
		if !reflect.DeepEqual(restored, fact) {
			t.Fatal("summary changed a selection, candidate or observation time")
		}
	}
	digest, err := platformconfig.RuntimeSnapshotDigest(original)
	if err != nil || digest != wantDigest {
		t.Fatal("summary rewrote immutable capture", err)
	}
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
