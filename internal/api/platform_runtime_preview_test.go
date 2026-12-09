package api

import (
	"net/http"
	"reflect"
	"strings"
	"testing"
	"time"

	"fugue/internal/api/internal/runtimepreview"
	"fugue/internal/platformconfig"
	"fugue/internal/testkit"
)

func TestRuntimeSummaryPreservesResponseMetadata(t *testing.T) {
	now := time.Date(2026, 9, 5, 12, 0, 0, 0, time.UTC)
	original := platformIntentProjectionResponse{
		PreviewMode: "runtime_summary", BusinessSnapshotRevision: "revision-a", BusinessSnapshotAt: now, CapturedAt: now,
		MigrationReady: true, Intent: platformconfig.PlatformIntent{Generation: "intent-a", Scope: "global"},
		Policy: platformconfig.PolicySnapshot{Generation: "policy-a", Scope: "global"}, Issues: []platformProjectionIssue{{Code: "preserved-issue"}},
		OmittedRuntimeFields: append(make([]string, 0, 10), "selected_edge_group", "decision_id", "exclusion_evidence"),
	}
	result := original
	mustNoErr(t, summarizeRuntimePreview(&result))
	testkit.Require(t, !(result.RuntimeSummary == nil || result.MigrationReady || result.PreviewMode != original.PreviewMode ||
		!reflect.DeepEqual(original.Intent, result.Intent) || !reflect.DeepEqual(original.Policy, result.Policy) ||
		!reflect.DeepEqual(original.Issues, result.Issues) || original.BusinessSnapshotRevision != result.BusinessSnapshotRevision ||
		original.BusinessSnapshotAt != result.BusinessSnapshotAt || original.CapturedAt != result.CapturedAt), "summary changed response configuration or revision")
	result.OmittedRuntimeFields[0] = "replacement"
	testkit.Require(t, !(len(original.OmittedRuntimeFields) != 3 || original.OmittedRuntimeFields[0] != "selected_edge_group" ||
		len(result.OmittedRuntimeFields) != 4 || result.OmittedRuntimeFields[3] != runtimepreview.OmittedPhysicalEvidence), "omission list not detached")
}

func TestRuntimeSummaryEmptyCaptureIsExplicitAndRequiresAdmin(t *testing.T) {
	_, s, _, admin, _, _ := setupAppDomainTestServerWithDomains(t, "example.test")
	authority := activateTestProducer(t, s, "summary-fixture", "shadow")
	path := "/v1/admin/platform-config/routes/project?producer_policy_artifact_id=" + authority.ArtifactID + "&view=runtime_summary"
	response := performJSONRequest(t, s, http.MethodGet, path, admin, nil)
	if response.Code != 200 {
		t.Fatal(response.Code, response.Body.String())
	}
	var result platformIntentProjectionResponse
	mustDecodeJSON(t, response, &result)
	if result.PreviewMode != "runtime_summary" || result.RuntimeSummary == nil || result.RuntimeSummary.OmittedPhysicalEvidenceCount != 0 || result.RuntimeSummary.OmittedPhysicalEvidenceBytes != 0 || result.MigrationReady {
		t.Fatal("empty summary lost explicit semantics", result.RuntimeSummary)
	}
	digest, err := platformconfig.RuntimeSnapshotDigest(result.RuntimeSnapshot)
	testkit.Require(t, !(err != nil || digest != result.RuntimeSummary.FullSnapshotDigest), "empty summary digest mismatch", err)
	if unauthorized := performJSONRequest(t, s, http.MethodGet, path, "invalid-key", nil); unauthorized.Code != 401 {
		t.Fatal("summary relaxed authorization", unauthorized.Code)
	}
	full := performJSONRequest(t, s, http.MethodGet, strings.Replace(path, "runtime_summary", "runtime", 1), admin, nil)
	testkit.Require(t, !(full.Code != 200 || strings.Contains(full.Body.String(), `"runtime_summary"`)), "full replay contract changed", full.Code)
}
