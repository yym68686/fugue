package operationview

import (
	"encoding/json"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestEvidenceRedactionRespectsAudienceWithoutChangingStoredPayload(t *testing.T) {
	const fixture = "fixture-value"
	items := []model.OperationEvidence{{
		Summary: "Authorization: Bearer " + fixture,
		Payload: map[string]any{
			"builder_diagnostics": map[string]any{"worker": "fixture-worker", "token": fixture},
			"env":                 map[string]string{"DATABASE_URL": fixture},
			"attempt":             9007199254740993,
		},
	}}

	tenant := RedactEvidence(items, true, false)[0]
	admin := RedactEvidence(items, true, true)[0]
	timeline := RedactTimeline([]model.OperationTimelineEntry{{Payload: items[0].Payload}}, true)[0]
	testkit.Require(t, !(tenant.Payload["builder_diagnostics"] != nil || timeline.Payload["builder_diagnostics"] != nil), "internal builder diagnostic metadata is visible to the tenant")
	builder, _ := admin.Payload["builder_diagnostics"].(map[string]any)
	testkit.Require(t, !(builder["worker"] != "fixture-worker" || builder["token"] != RedactedSecretValue), "administrator diagnostic projection did not preserve safe data and redact credentials")
	testkit.Require(t, tenant.Payload["attempt"] == json.Number("9007199254740993"), "redaction changed a diagnostic counter")
	for _, output := range []any{tenant, admin, timeline, RedactEvidence(items, false, true)[0]} {
		data, err := json.Marshal(output)
		testkit.Require(t, !(err != nil || strings.Contains(string(data), fixture)), "redaction returned an invalid projection or retained the fixture credential")
	}
	testkit.Require(t, items[0].Payload["env"].(map[string]string)["DATABASE_URL"] == fixture, "redaction changed stored evidence")
}

func TestMalformedDebugBundleUsesOnlySafeOperationProjection(t *testing.T) {
	project := func(op model.Operation) model.Operation {
		return model.Operation{ID: op.ID, ErrorMessage: RedactDiagnosticString(op.ErrorMessage)}
	}
	bundle := RedactDebugBundle(model.OperationDebugBundle{
		Operation: model.Operation{ID: "op", ErrorMessage: "PASSWORD=fixture-value"},
		Metadata:  map[string]any{"invalid": make(chan struct{})},
		Evidence:  []model.OperationEvidence{{Message: "fixture-value"}},
	}, project)
	testkit.Requiref(t, !(bundle.Operation.ID != "op" || bundle.Operation.ErrorMessage != "PASSWORD="+RedactedSecretValue ||
		bundle.Metadata != nil || len(bundle.Evidence) != 0), "malformed bundle bypassed fallback projection: %+v", bundle)
}
