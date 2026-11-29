// Package runtimepreview makes bounded diagnostic views of strict captures.
package runtimepreview

import (
	"slices"

	"fugue/internal/platformconfig"
)

const runtimePreviewSummarySchema = "fugue.runtime-preview-summary/v1"
const OmittedPhysicalEvidence = "runtime_snapshot.dns_selections[].physical_evidence"

type Summary struct {
	Schema                       string `json:"schema"`
	FullSnapshotDigest           string `json:"full_snapshot_digest"`
	OmittedPhysicalEvidenceCount int    `json:"omitted_physical_evidence_count"`
	OmittedPhysicalEvidenceBytes int64  `json:"omitted_physical_evidence_bytes"`
}

// Summarize projects a completed strict capture without altering its evidence.
// The producer and compiler continue consuming the complete runtime snapshot.
func Summarize(snapshot platformconfig.RuntimeSnapshot) (platformconfig.RuntimeSnapshot, Summary, error) {
	digest, err := platformconfig.RuntimeSnapshotDigest(snapshot)
	if err != nil {
		return platformconfig.RuntimeSnapshot{}, Summary{}, err
	}
	summary := Summary{Schema: runtimePreviewSummarySchema, FullSnapshotDigest: digest}
	// A capture may share observations with immutable caches. Only change the
	// response's own slice, leaving the original evidence bytes and facts intact.
	snapshot.DNSSelections = slices.Clone(snapshot.DNSSelections)
	for i := range snapshot.DNSSelections {
		fact := &snapshot.DNSSelections[i]
		if len(fact.PhysicalEvidence) > 0 {
			summary.OmittedPhysicalEvidenceCount++
			summary.OmittedPhysicalEvidenceBytes += int64(len(fact.PhysicalEvidence))
			fact.PhysicalEvidence = nil
		}
	}
	return snapshot, summary, nil
}
