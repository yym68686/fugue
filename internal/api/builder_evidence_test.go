package api

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"fugue/internal/model"
	"fugue/internal/testkit"
)

func TestBuilderEvidencePrivateDiagnosticsAreNotTenantVisible(t *testing.T) {
	state, server, key, app, op := setupOperationEvidenceAPITest(t)
	_, err := state.RecordOperationEvidence(model.OperationEvidence{TenantID: app.TenantID, AppID: app.ID, OperationID: op.ID, Type: model.OperationEvidenceTypeBuildAttempt, Source: "import_controller", Severity: "error", Confidence: "evidence_backed", Summary: "Build attempt failed", PayloadVersion: 1, Payload: map[string]any{
		"build_attempt":       map[string]any{"attempt": 1, "causes": []string{"ephemeral_storage_limit_exceeded"}},
		"builder_diagnostics": map[string]any{"node": "private-node", "log_tail": "token=secret-value", "address": "10.42.1.1"},
	}})
	mustNoErr(t, err)
	response := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/evidence?include_payload=true", key, nil, http.StatusOK)
	for _, private := range []string{"private-node", "10.42.1.1", "secret-value", "builder_diagnostics"} {
		testkit.Requiref(t, !strings.Contains(response.Body.String(), private), "tenant evidence leaked %s", private)
	}
	testkit.Require(t, strings.Contains(response.Body.String(), "ephemeral_storage_limit_exceeded"), "public reason removed")
	timeline := performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/timeline?include_payload=true", key, nil)
	testkit.Require(t, !strings.Contains(timeline.Body.String(), "builder_diagnostics"), "timeline leaked private evidence")
}
func TestQueuedDeploymentLinkIsExplicitAndScoped(t *testing.T) {
	state, server, key, app, parent := setupOperationEvidenceAPITest(t)
	child, err := state.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec})
	mustNoErr(t, err)
	parent.Type = model.OperationTypeImport
	parent.Status = model.OperationStatusCompleted
	server.attachQueuedDeployOperation(&parent)
	testkit.Require(t, parent.QueuedDeployOperationID == "", "unlinked deployment inferred")
	_, err = state.RecordOperationEvidence(model.OperationEvidence{TenantID: app.TenantID, AppID: app.ID, OperationID: parent.ID, Type: "deploy_queued", Source: "import_controller", Severity: "info", Confidence: "confirmed", Summary: "Deployment queued", Payload: map[string]any{"queued_deploy_operation_id": child.ID}})
	mustNoErr(t, err)
	server.attachQueuedDeployOperation(&parent)
	testkit.Require(t, parent.QueuedDeployOperationID == child.ID, "durable link missing")
	// Existing operation responses remain readable; optional enrichment does not
	// change the original operation or require a database migration.
	response := performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+parent.ID, key, nil)
	var payload map[string]any
	testkit.Require(t, !(json.Unmarshal(response.Body.Bytes(), &payload) != nil || response.Code != http.StatusOK), "operation response broken")
}
