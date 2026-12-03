package platformconfig

import (
	"fmt"
	"strings"

	"fugue/internal/model"
)

// ValidateReleaseSetReferences checks a release set against its immutable child
// artifacts. The caller is still responsible for verifying signatures and
// binding the selected release under the publication fence.
func ValidateReleaseSetReferences(artifact model.PlatformArtifact, readArtifact func(string) (model.PlatformArtifact, error)) model.PlatformArtifactValidationResult {
	if _, explicitRole := artifact.Content["publication_role"]; explicitRole {
		if _, err := ValidateReleaseComposition(artifact); err != nil {
			return model.PlatformArtifactValidationResult{Name: "release_set.composition", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: err.Error()}
		}
	}
	ids, idsOK := artifact.Content["artifact_ids"].([]any)
	kinds, kindsOK := artifact.Content["artifact_kinds"].([]any)
	if !idsOK || !kindsOK || len(ids) == 0 || len(ids) != len(kinds) {
		return model.PlatformArtifactValidationResult{Name: "release_set.references", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set artifact references must be parallel non-empty arrays"}
	}
	if dependencies, exists := artifact.Content["dependencies"].([]any); exists {
		allowed := map[string]struct{}{}
		for _, rawKind := range kinds {
			if kind, ok := rawKind.(string); ok {
				allowed[kind] = struct{}{}
			}
		}
		seenEdges := map[string]struct{}{}
		for _, rawDependency := range dependencies {
			dependency, ok := rawDependency.(map[string]any)
			if !ok {
				return model.PlatformArtifactValidationResult{Name: "release_set.dependencies", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set dependency graph is malformed"}
			}
			from, fromOK := dependency["from"].(string)
			to, toOK := dependency["to"].(string)
			relation, relationOK := dependency["relation"].(string)
			if !fromOK || !toOK || !relationOK || relation != "requires" {
				return model.PlatformArtifactValidationResult{Name: "release_set.dependencies", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set dependency relation must be requires"}
			}
			if _, ok := allowed[from]; !ok {
				return model.PlatformArtifactValidationResult{Name: "release_set.dependencies", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set dependency references an unknown source kind"}
			}
			if _, ok := allowed[to]; !ok {
				return model.PlatformArtifactValidationResult{Name: "release_set.dependencies", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set dependency references an unknown target kind"}
			}
			key := from + "\x00" + to + "\x00" + relation
			if _, exists := seenEdges[key]; exists {
				return model.PlatformArtifactValidationResult{Name: "release_set.dependencies", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set dependency graph contains duplicate edges"}
			}
			seenEdges[key] = struct{}{}
		}
	}
	seen := map[string]struct{}{}
	intentDigest := artifact.Metadata["intent_digest"]
	policyDigest := artifact.Metadata["policy_digest"]
	releaseSetGeneration := strings.TrimSpace(artifact.Generation)
	for index, rawID := range ids {
		id, ok := rawID.(string)
		if !ok || strings.TrimSpace(id) == "" {
			return model.PlatformArtifactValidationResult{Name: "release_set.references", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set contains an invalid artifact id"}
		}
		if _, exists := seen[id]; exists {
			return model.PlatformArtifactValidationResult{Name: "release_set.references", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set contains duplicate artifact ids", Evidence: map[string]string{"artifact_id": id}}
		}
		seen[id] = struct{}{}
		child, err := readArtifact(id)
		if err != nil {
			return model.PlatformArtifactValidationResult{Name: "release_set.references", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set references an unknown artifact", Evidence: map[string]string{"artifact_id": id}}
		}
		expectedKind, ok := kinds[index].(string)
		if !ok || strings.TrimSpace(expectedKind) != child.ArtifactKind || child.Status != model.PlatformArtifactStatusValidated {
			return model.PlatformArtifactValidationResult{Name: "release_set.references", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set child artifact kind or validation status does not match", Evidence: map[string]string{"artifact_id": id, "expected_kind": fmt.Sprint(expectedKind), "actual_kind": child.ArtifactKind, "status": child.Status}}
		}
		if intentDigest != "" && child.Metadata["intent_digest"] != "" && child.Metadata["intent_digest"] != intentDigest {
			return model.PlatformArtifactValidationResult{Name: "release_set.lineage", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set child intent digest does not match", Evidence: map[string]string{"artifact_id": id}}
		}
		if policyDigest != "" && child.Metadata["policy_digest"] != "" && child.Metadata["policy_digest"] != policyDigest {
			return model.PlatformArtifactValidationResult{Name: "release_set.lineage", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set child policy digest does not match", Evidence: map[string]string{"artifact_id": id}}
		}
		if err := ValidateTrafficCohortProjection(artifact, child); err != nil {
			return model.PlatformArtifactValidationResult{Name: "release_set.cohorts", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: err.Error()}
		}
		if child.Metadata["release_set_generation"] != releaseSetGeneration {
			return model.PlatformArtifactValidationResult{Name: "release_set.lineage", Pass: false, Severity: model.RobustnessSeverityBlockPublish, Message: "release set child release generation does not match", Evidence: map[string]string{"artifact_id": id, "expected_release_set_generation": releaseSetGeneration, "actual_release_set_generation": child.Metadata["release_set_generation"]}}
		}
	}
	return model.PlatformArtifactValidationResult{Name: "release_set.references", Pass: true, Severity: model.RobustnessSeverityBlockPublish, Message: "all release set child artifacts exist, are validated, and match lineage"}
}
