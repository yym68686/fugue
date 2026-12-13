package api

import (
	"encoding/json"
	"fugue/internal/model"
	"fugue/internal/store/storetest"
	"fugue/internal/testkit"
	"net/http"
	"strings"
	"testing"
)

func TestBuilderEvidencePrivateDiagnosticsAreNotTenantVisible(t *testing.T) {
	state, server, key, app, op := setupOperationEvidenceAPITest(t)
	testkit.NoErr(t, testkit.Err(state.RecordOperationEvidence(model.OperationEvidence{TenantID: app.TenantID, AppID: app.ID, OperationID: op.ID, Type: model.OperationEvidenceTypeBuildAttempt, Source: "import_controller", Severity: "error", Confidence: "evidence_backed", Summary: "Build attempt failed", PayloadVersion: 1, Payload: map[string]any{"build_attempt": map[string]any{"attempt": 1, "causes": []string{"ephemeral_storage_limit_exceeded"}}, "builder_diagnostics": map[string]any{"node": "private-node", "log_tail": "token=secret-value", "address": "10.42.1.1"}}})))
	response := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/evidence?include_payload=true", key, nil, http.StatusOK)
	testkit.NotContainsAny(t, response.Body.String(), "private-node", "10.42.1.1", "secret-value", "builder_diagnostics")
	testkit.Require(t, strings.Contains(response.Body.String(), "ephemeral_storage_limit_exceeded"), "public reason removed")
	timeline := performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/timeline?include_payload=true", key, nil)
	testkit.Require(t, !strings.Contains(timeline.Body.String(), "builder_diagnostics"), "timeline leaked private evidence")
}
func TestQueuedDeploymentLinkIsExplicitAndScoped(t *testing.T) {
	state, server, key, app, unrelated := setupOperationEvidenceAPITest(t)
	// Preserve an unrelated deployment on the same app as history. A pending
	// deployment would own the app's next turn ahead of the import.
	testkit.NoErr(t, testkit.Err(storetest.Complete(state, unrelated.ID, "", "earlier deployment completed")))
	parent := testkit.Must(state.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeImport, DesiredSpec: &app.Spec, DesiredSource: &model.AppSource{Type: model.AppSourceTypeDockerImage, ImageRef: app.Spec.Image}}))(t)
	testkit.NoErr(t, testkit.Err(storetest.Complete(state, parent.ID, "", "queued deploy operation "+unrelated.ID)))
	assertLink := func(want string) {
		t.Helper()
		for _, path := range []string{"/v1/operations/" + parent.ID, "/v1/operations?type=import", "/v1/operations?type=import&include_desired=true"} {
			response := mustJSONRequest(t, server, http.MethodGet, path, key, nil, http.StatusOK)
			var payload struct {
				Operation  model.Operation   `json:"operation"`
				Operations []model.Operation `json:"operations"`
			}
			testkit.NoErr(t, json.Unmarshal(response.Body.Bytes(), &payload))
			op := payload.Operation
			if len(payload.Operations) == 1 {
				op = payload.Operations[0]
			}
			if op.ID != parent.ID || op.QueuedDeployOperationID != want {
				t.Fatalf("%s returned import %q linked to %q, want %q linked to %q", path, op.ID, op.QueuedDeployOperationID, parent.ID, want)
			}
		}
	}
	record := func(id string) {
		t.Helper()
		testkit.NoErr(t, testkit.Err(state.RecordOperationEvidence(model.OperationEvidence{TenantID: app.TenantID, AppID: app.ID, OperationID: parent.ID, Type: "deploy_queued", Source: model.OperationEvidenceSourceImportController, Severity: "info", Confidence: "confirmed", Summary: "Deployment queued", Payload: map[string]any{"queued_deploy_operation_id": id}})))
	}
	record(parent.ID)
	assertLink("")
	child := testkit.Must(state.CreateOperation(model.Operation{TenantID: app.TenantID, AppID: app.ID, Type: model.OperationTypeDeploy, DesiredSpec: &app.Spec}))(t)
	record(child.ID)
	record(child.ID)
	assertLink(child.ID)
	record(unrelated.ID)
	assertLink("")
}
