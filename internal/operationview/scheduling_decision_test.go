package operationview

import (
	"fugue/internal/model"
	"fugue/internal/testkit"
	"strings"
	"testing"
	"time"
)

func schedulingFixtureDecision() model.SchedulingDecision {
	return model.SchedulingDecision{ObservedAt: time.Now().UTC(), Stage: "app_placement", Outcome: "rejected", MemoryRequestRatio: .9, CPUOvercommitRatio: 2, Demand: model.SchedulingResources{MemoryBytes: 1600 << 20}, RequiredPodAddresses: 1,
		Nodes: []model.SchedulingNodeDecision{{CandidateID: "candidate-1", RuntimeMatches: true, ResourceInventoryObserved: true, Allocatable: model.SchedulingResources{MemoryBytes: 32 << 30}, Requested: model.SchedulingResources{MemoryBytes: 31 << 30}, EffectiveRequested: model.SchedulingResources{MemoryBytes: 31 << 30}, Budget: model.SchedulingResources{MemoryBytes: 30923764531}, Rejections: []model.SchedulingRejection{{Code: "memory_request_budget_exceeded", Message: "requested=33285996544B + demand=1677721600B > budget=30923764531B (allocatable=34359738368B, ratio=0.9)"}}}}}
}

func TestSchedulingDiagnosisNeverReconstructsMissingHistoricalInputs(t *testing.T) {
	t.Parallel()
	op := model.Operation{Status: model.OperationStatusFailed, SchedulingFailure: &model.SchedulingFailure{Outcome: "rejected", DecisionID: "missing"}}
	diagnosis := model.OperationDiagnosis{Category: "failed"}
	testkit.Requiref(t, !(!attachSchedulingDecisionDiagnosis(op, nil, &diagnosis) || diagnosis.Confidence != "insufficient_evidence" || diagnosis.ConfirmedCause != nil || len(diagnosis.MissingEvidence) != 1 || diagnosis.MissingEvidence[0] != "scheduling_decision"), "invented historical cause: %+v", diagnosis)
	testkit.Require(t, !strings.Contains(strings.Join(diagnosis.RecommendedNextActions, " "), "rerun"), "missing evidence triggered a blind retry recommendation")
}

func TestSchedulingDiagnosisRequiresExactCompleteObservation(t *testing.T) {
	t.Parallel()
	d := schedulingFixtureDecision()
	start, end := d.ObservedAt.Add(-time.Minute), d.ObservedAt.Add(time.Minute)
	op := model.Operation{ID: "op", TenantID: "tenant", AppID: "app", StartedAt: &start, CompletedAt: &end, Status: model.OperationStatusFailed, ErrorMessage: "新的提示",
		SchedulingFailure: &model.SchedulingFailure{DecisionID: "observation", Outcome: "rejected"}}
	now := time.Now().UTC()
	e := model.OperationEvidence{ID: "evidence-1", OperationID: op.ID, AppID: op.AppID, TenantID: op.TenantID, Source: model.OperationEvidenceSourceController, Type: model.OperationEvidenceTypeSchedulingDecision, CollectedAt: now, Payload: map[string]any{"scheduling_decision_id": "observation", "scheduling_decision_part": 1, "scheduling_decision_parts": 2, "scheduling_decision": d}}
	diagnosis := model.OperationDiagnosis{}
	attachSchedulingDecisionDiagnosis(op, []model.OperationEvidence{e}, &diagnosis)
	testkit.Requiref(t, !(diagnosis.Confidence != "insufficient_evidence" || diagnosis.ConfirmedCause != nil), "incomplete snapshot claimed a cause: %+v", diagnosis)
	e2 := e
	e2.ID, e2.CollectedAt = "evidence-2", now.Add(time.Second)
	d.Nodes = []model.SchedulingNodeDecision{{CandidateID: "candidate-2"}}
	e2.Payload = map[string]any{"scheduling_decision_id": "observation", "scheduling_decision_part": 2, "scheduling_decision_parts": 2, "scheduling_decision": d}
	merged, _, complete := latestSchedulingDecision([]model.OperationEvidence{e2, e})
	testkit.Requiref(t, !(!complete || len(merged.Nodes) != 2 || merged.Nodes[0].CandidateID != "candidate-1" || merged.Nodes[1].CandidateID != "candidate-2"), "bad chunk reconstruction: %+v %t", merged, complete)
	d.Outcome = "selected"
	e3 := e2
	e3.ID, e3.CollectedAt = "evidence-3", now.Add(2*time.Second)
	e3.Payload = map[string]any{"scheduling_decision_id": "new-observation", "scheduling_decision_part": 1, "scheduling_decision_parts": 1, "scheduling_decision": d}
	for _, text := range []string{"", "unrelated error", "新的提示"} {
		op.ErrorMessage = text
		diagnosis = model.OperationDiagnosis{}
		attachSchedulingDecisionDiagnosis(op, []model.OperationEvidence{e, e2, e3}, &diagnosis)
		if diagnosis.ConfirmedCause == nil || diagnosis.Confidence != "confirmed" {
			t.Fatalf("lost exact failure to unrelated observations: %+v", diagnosis)
		}
	}
	for _, alter := range []func(*model.OperationEvidence){
		func(x *model.OperationEvidence) { x.OperationID = "other" },
		func(x *model.OperationEvidence) { x.AppID = "other" },
		func(x *model.OperationEvidence) { x.Source = "untrusted" },
		func(x *model.OperationEvidence) { x.TenantID = "other" },
	} {
		wrong := e
		alter(&wrong)
		diagnosis = model.OperationDiagnosis{}
		attachSchedulingDecisionDiagnosis(op, []model.OperationEvidence{wrong, e2}, &diagnosis)
		if diagnosis.ConfirmedCause != nil {
			t.Fatal("borrowed another operation's evidence")
		}
	}
	diagnosis = model.OperationDiagnosis{}
	attachSchedulingDecisionDiagnosis(op, []model.OperationEvidence{e, e2, e2}, &diagnosis)
	if diagnosis.ConfirmedCause != nil {
		t.Fatal("duplicate parts")
	}
	op.StartedAt = &end
	diagnosis = model.OperationDiagnosis{}
	attachSchedulingDecisionDiagnosis(op, []model.OperationEvidence{e, e2}, &diagnosis)
	if diagnosis.ConfirmedCause != nil {
		t.Fatal("accepted previous attempt")
	}
	op.StartedAt = &start
	op.SchedulingFailure = nil
	op.ErrorMessage = "storage placement rejected: " + merged.Summary()
	diagnosis = model.OperationDiagnosis{}
	if attachSchedulingDecisionDiagnosis(op, []model.OperationEvidence{e, e2}, &diagnosis) || diagnosis.SchedulingDecision == nil || diagnosis.ConfirmedCause != nil {
		t.Fatalf("unbound historical decision must be context only %+v", diagnosis)
	}
}
