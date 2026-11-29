package api

import (
	"slices"

	"fugue/internal/api/internal/runtimepreview"
)

func summarizeRuntimePreview(result *platformIntentProjectionResponse) error {
	snapshot, summary, err := runtimepreview.Summarize(result.RuntimeSnapshot)
	if err != nil {
		return err
	}
	result.RuntimeSnapshot = snapshot
	result.RuntimeSummary = &summary
	result.MigrationReady = false
	result.OmittedRuntimeFields = append(slices.Clone(result.OmittedRuntimeFields), runtimepreview.OmittedPhysicalEvidence)
	return nil
}
