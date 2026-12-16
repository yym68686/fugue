package operationview

import (
	"encoding/json"
	"reflect"

	"fugue/internal/model"
)

type schedulingEvidencePart struct {
	ID       string                    `json:"scheduling_decision_id"`
	Part     int                       `json:"scheduling_decision_part"`
	Parts    int                       `json:"scheduling_decision_parts"`
	Decision *model.SchedulingDecision `json:"scheduling_decision"`
}

// Read only durable observations. A current node inspection cannot fill a
// missing historical input or retroactively prove a scheduling root cause.
func latestSchedulingDecision(items []model.OperationEvidence) (*model.SchedulingDecision, string, bool) {
	var latest model.OperationEvidence
	found := false
	for _, e := range items {
		if e.Type == model.OperationEvidenceTypeSchedulingDecision && (!found || e.CollectedAt.After(latest.CollectedAt) || e.CollectedAt.Equal(latest.CollectedAt) && e.ID > latest.ID) {
			latest, found = e, true
		}
	}
	decode := func(e model.OperationEvidence) schedulingEvidencePart {
		var part schedulingEvidencePart
		b, err := json.Marshal(e.Payload)
		if err == nil {
			_ = json.Unmarshal(b, &part)
		}
		return part
	}
	p := decode(latest)
	if !found || p.ID == "" || p.Decision == nil || p.Parts <= 0 || p.Parts > 1000 {
		return nil, latest.ID, false
	}
	parts := make(map[int]schedulingEvidencePart)
	for _, e := range items {
		if e.Type != model.OperationEvidenceTypeSchedulingDecision {
			continue
		}
		part := decode(e)
		if part.ID != p.ID {
			continue
		}
		if part.Parts != p.Parts || part.Part < 1 || part.Part > p.Parts || part.Decision == nil {
			return nil, latest.ID, false
		}
		a, b := *part.Decision, *p.Decision
		a.Nodes, b.Nodes = nil, nil
		if _, duplicate := parts[part.Part]; duplicate || !reflect.DeepEqual(a, b) {
			return nil, latest.ID, false
		}
		parts[part.Part] = part
	}
	out := *p.Decision
	out.Nodes = nil
	for i := 1; i <= p.Parts; i++ {
		part, ok := parts[i]
		if !ok {
			out.MissingEvidence = appendUniqueStrings(out.MissingEvidence, "scheduling_decision_parts")
			continue
		}
		out.Nodes = append(out.Nodes, part.Decision.Nodes...)
	}
	return &out, latest.ID, len(parts) == p.Parts && len(out.MissingEvidence) == 0
}

func attachSchedulingDecisionDiagnosis(op model.Operation, evidence []model.OperationEvidence, diagnosis *model.OperationDiagnosis) bool {
	// Historical operations have no link. Show their observation as
	// context, never infer the cause of a failed operation from its text.
	items := make([]model.OperationEvidence, 0, len(evidence))
	for _, e := range evidence {
		if e.Type != model.OperationEvidenceTypeSchedulingDecision || e.OperationID != op.ID ||
			e.AppID != op.AppID || e.TenantID != op.TenantID {
			continue
		}
		if op.SchedulingFailure != nil {
			if e.Source != model.OperationEvidenceSourceController || e.ID == "" ||
				e.Payload["scheduling_decision_id"] != op.SchedulingFailure.DecisionID {
				continue
			}
		}
		items = append(items, e)
	}
	decision, evidenceID, complete := latestSchedulingDecision(items)
	diagnosis.SchedulingDecision = decision
	failure := op.SchedulingFailure
	if op.Status != model.OperationStatusFailed || failure == nil || failure.DecisionID == "" ||
		(failure.Outcome != "rejected" && failure.Outcome != "observation_failed") {
		return false
	}
	diagnosis.Category = "scheduling-rejected"
	diagnosis.Confidence = model.OperationEvidenceConfidenceInsufficientEvidence
	diagnosis.ConfirmedCause, diagnosis.ProbableCause = nil, nil
	diagnosis.PrimaryEvidenceID = evidenceID
	diagnosis.MissingEvidence = []string{"scheduling_decision"}
	diagnosis.Hint = "Inspect this operation's scheduling evidence. Preserve existing volumes; do not rebuild or blindly retry without a confirmed placement-state change."
	diagnosis.RecommendedNextActions = []string{"inspect per-candidate resource requests, policy budgets, runtime constraints and storage affinity in operation evidence"}
	if failure.Outcome == "observation_failed" {
		diagnosis.Category = "scheduling-observation-failed"
	}
	if decision == nil {
		return true
	}
	diagnosis.MissingEvidence = append([]string(nil), decision.MissingEvidence...)
	if !complete {
		diagnosis.MissingEvidence = appendUniqueStrings(diagnosis.MissingEvidence, "scheduling_decision_parts")
	}
	if !complete || failure.Outcome != "rejected" || decision.Outcome != failure.Outcome ||
		op.StartedAt == nil || op.CompletedAt == nil || decision.ObservedAt.Before(*op.StartedAt) || decision.ObservedAt.After(*op.CompletedAt) {
		if len(diagnosis.MissingEvidence) == 0 {
			diagnosis.MissingEvidence = []string{"matching_scheduling_failure_decision"}
		}
		return true
	}
	diagnosis.Summary = decision.Summary()
	diagnosis.Confidence = model.OperationEvidenceConfidenceConfirmed
	diagnosis.MissingEvidence = nil
	diagnosis.ConfirmedCause = &model.OperationDiagnosisCause{Category: "scheduling_rejected", Source: "scheduling_decision", Reason: "scheduling_rejected", Message: decision.Summary()}
	diagnosis.Evidence = appendUniqueStrings(diagnosis.Evidence, "primary evidence "+evidenceID+" (scheduling_decision): "+decision.Summary())
	return true
}
