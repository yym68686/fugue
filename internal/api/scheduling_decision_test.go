package api

import (
	"encoding/json"
	"errors"
	"fugue/internal/auth"
	"fugue/internal/model"
	"fugue/internal/operationexecution"
	"fugue/internal/operationqueue/queuetest"
	"fugue/internal/testkit"
	"net/http"
	"strings"
	"testing"
	"time"
)

func schedulingAPIFixtureDecision() model.SchedulingDecision {
	return model.SchedulingDecision{ObservedAt: time.Now().UTC(), Stage: "app_placement", Outcome: "rejected", MemoryRequestRatio: .9, CPUOvercommitRatio: 2, Demand: model.SchedulingResources{MemoryBytes: 1600 << 20}, RequiredPodAddresses: 1,
		Nodes: []model.SchedulingNodeDecision{{CandidateID: "candidate-1", RuntimeMatches: true, ResourceInventoryObserved: true, Allocatable: model.SchedulingResources{MemoryBytes: 32 << 30}, Requested: model.SchedulingResources{MemoryBytes: 31 << 30}, EffectiveRequested: model.SchedulingResources{MemoryBytes: 31 << 30}, Budget: model.SchedulingResources{MemoryBytes: 30923764531}, Rejections: []model.SchedulingRejection{{Code: "memory_request_budget_exceeded", Message: "requested=33285996544B + demand=1677721600B > budget=30923764531B (allocatable=34359738368B, ratio=0.9)"}}}}}
}

func TestSchedulingDecisionTenantAPIExplainsRejectionWithoutPlatformDetails(t *testing.T) {
	t.Parallel()
	state, server, key, app, op := setupOperationEvidenceAPITest(t)
	server.auth = auth.New(state, "test-platform-bootstrap")
	op = queuetest.MustStart(t, state.OperationQueue(), op)
	d := schedulingAPIFixtureDecision()
	testkit.NoErr(t, testkit.Err(state.RecordOperationEvidence(model.OperationEvidence{TenantID: app.TenantID, ProjectID: app.ProjectID, AppID: app.ID, OperationID: op.ID, Type: model.OperationEvidenceTypeSchedulingDecision, Source: model.OperationEvidenceSourceController, ObservedAt: d.ObservedAt, Confidence: model.OperationEvidenceConfidenceConfirmed, Severity: model.OperationEvidenceSeverityError, Summary: d.Summary(), Reason: "scheduling_rejected", Payload: map[string]any{"scheduling_decision_id": "decision-fixture", "scheduling_decision_part": 1, "scheduling_decision_parts": 1, "scheduling_decision": d, "scheduling_diagnostics": map[string]any{"node_name": "private-physical-node", "pv_name": "private-pv-identity", "required_selector": map[string]string{"private-label": "private-label-value"}, "node_affinity": "private-affinity-value"}}})))
	testkit.NoErr(t, testkit.Err(state.FailManagedOperationGuarded(op, &operationexecution.SchedulingError{OperationID: op.ID, Failure: model.SchedulingFailure{Outcome: "rejected", DecisionID: "decision-fixture"}, Cause: errors.New("容量条件不满足 (memory_request_budget_exceeded)")})))
	for _, suffix := range []string{"", "/diagnosis", "/evidence?include_payload=true", "/timeline?include_payload=true", "/debug-bundle"} {
		rec := mustJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+suffix, key, nil, http.StatusOK)
		body := rec.Body.String()
		for _, private := range []string{"private-physical-node", "private-pv-identity", "private-label", "private-affinity-value", "scheduling_diagnostics"} {
			testkit.Checkf(t, !strings.Contains(body, private), "%s leaked %s: %s", suffix, private, body)
		}
		testkit.Checkf(t, strings.Contains(body, "memory_request_budget_exceeded"), "%s lost actionable reason: %s", suffix, body)
		if suffix == "/diagnosis" {
			var out struct {
				Diagnosis model.OperationDiagnosis `json:"diagnosis"`
			}
			mustNoErr(t, json.Unmarshal(rec.Body.Bytes(), &out))
			testkit.Requiref(t, !(out.Diagnosis.Confidence != "confirmed" || out.Diagnosis.ConfirmedCause == nil || out.Diagnosis.SchedulingDecision == nil || len(out.Diagnosis.MissingEvidence) != 0), "incorrect diagnosis: %+v", out.Diagnosis)
			testkit.Requiref(t, !(strings.Contains(body, "previous_container_logs") || strings.Contains(body, "inspect application logs")), "pre-Pod rejection misdiagnosed as application failure: %s", body)
		}
	}
	admin := performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+"/evidence?include_payload=true", "test-platform-bootstrap", nil)
	testkit.Requiref(t, !(admin.Code != http.StatusOK || !strings.Contains(admin.Body.String(), "private-physical-node")), "administrator lost original inputs: %d %s", admin.Code, admin.Body.String())
	other, _ := state.CreateTenant("Other Scheduling Tenant")
	_, otherKey, _ := state.CreateAPIKey(other.ID, "reader", []string{"app.read"})
	for _, suffix := range []string{"/diagnosis", "/evidence?include_payload=true", "/timeline?include_payload=true", "/debug-bundle"} {
		rec := performJSONRequest(t, server, http.MethodGet, "/v1/operations/"+op.ID+suffix, otherKey, nil)
		testkit.Checkf(t, rec.Code == http.StatusForbidden, "cross-tenant access %s: %d", suffix, rec.Code)
	}
}
